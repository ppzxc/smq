package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

public final class QueueListener implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(QueueListener.class.getName());
    private static final Duration PULL_WAIT = Duration.ofMillis(250);

    private final Queue queue;
    private final ListenerOptions options;
    private final ExecutorService workers;
    private final ScheduledThreadPoolExecutor extensions;
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final ScopedValue<Boolean> insideListener = ScopedValue.newInstance();
    private final ReentrantLock sharing = new ReentrantLock();
    private final AtomicInteger waiting = new AtomicInteger();
    private final java.util.Queue<Chunk> shared = new ArrayDeque<>();

    private QueueListener(final Queue queue, final ListenerOptions options, final ThreadFactory workerThreads) {
        this.queue = queue;
        this.options = options;
        this.extensions = new ScheduledThreadPoolExecutor(1);
        this.extensions.setRemoveOnCancelPolicy(true);
        this.workers =
                new ThreadPoolExecutor(
                        options.concurrency(),
                        options.concurrency(),
                        0L,
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>(),
                        workerThreads) {
                    @Override
                    protected void terminated() {
                        extensions.shutdown();
                    }
                };
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final MessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener =
                new QueueListener(queue, Objects.requireNonNull(options, "options"), Executors.defaultThreadFactory());
        listener.startWorkers(listener::pullShared, chunk -> listener.handleMessage(chunk, handler));
        return listener;
    }

    static QueueListener startChunks(final Queue queue, final ListenerOptions options, final ChunkHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener =
                new QueueListener(queue, Objects.requireNonNull(options, "options"), Executors.defaultThreadFactory());
        listener.startWorkers(() -> listener.pull(options.chunkSize()), chunk -> listener.handleChunk(chunk, handler));
        return listener;
    }

    static QueueListener startAsync(
            final Queue queue, final ListenerOptions options, final AsyncMessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(
                queue,
                Objects.requireNonNull(options, "options"),
                Thread.ofVirtual().factory());
        listener.extensions.prestartCoreThread();
        listener.startWorkers(listener::pullShared, chunk -> listener.processAsync(chunk, handler));
        return listener;
    }

    @FunctionalInterface
    private interface ChunkSource {
        @Nullable
        Chunk next() throws InterruptedException;
    }

    private void startWorkers(final ChunkSource source, final Consumer<Chunk> handler) {
        for (int i = 0; i < options.concurrency(); i++) {
            workers.execute(() -> ScopedValue.where(insideListener, true).run(() -> consume(source, handler)));
        }
        workers.shutdown();
    }

    private void consume(final ChunkSource source, final Consumer<Chunk> handler) {
        try {
            while (!stopping.get()) {
                final Chunk chunk;
                chunk = source.next();
                if (chunk == null) {
                    return;
                }
                if (chunk.isEmpty()) {
                    continue;
                }
                if (stopping.get()) {
                    settle(chunk.nackAll(Duration.ZERO));
                    return;
                }
                handler.accept(chunk);
            }
        } catch (final InterruptedException e) {
            notifyError(e);
            Thread.currentThread().interrupt();
        }
    }

    private void handleMessage(final Chunk chunk, final MessageHandler handler) {
        CompletableFuture.runAsync(() -> handler.handle(chunk.messages().getFirst()), Runnable::run)
                .handle((ignored, failure) -> settleMessage(chunk, failure))
                .join();
        clearInterruptFlag();
    }

    private @Nullable Void settleMessage(final Chunk chunk, final @Nullable Throwable failure) {
        if (failure == null) {
            settle(chunk.ackAll());
        } else {
            notifyError(unwrap(failure));
            settle(chunk.nackAll(options.retryDelay()));
        }
        return null;
    }

    private void handleChunk(final Chunk chunk, final ChunkHandler handler) {
        CompletableFuture.supplyAsync(
                        () -> Objects.requireNonNull(handler.handle(chunk), "handler settlement"), Runnable::run)
                .handle((settlement, failure) -> {
                    if (failure == null) {
                        settle(settlement);
                    } else {
                        notifyError(unwrap(failure));
                    }
                    return (Void) null;
                })
                .join();
        clearInterruptFlag();
    }

    private void processAsync(final Chunk chunk, final AsyncMessageHandler handler) {
        final Object leaseLock;
        final AtomicBoolean settled;
        final long period;
        final ScheduledFuture<?> extension;
        final CompletableFuture<?> stage;
        leaseLock = new Object();
        settled = new AtomicBoolean();
        period = Math.max(1L, options.leaseDuration().toMillis() / 2L);
        extension = extensions.scheduleAtFixedRate(
                () -> Thread.startVirtualThread(() -> {
                    synchronized (leaseLock) {
                        if (!settled.get()) {
                            extend(chunk);
                        }
                    }
                }),
                period,
                period,
                TimeUnit.MILLISECONDS);
        try {
            stage = CompletableFuture.supplyAsync(
                            () -> Objects.requireNonNull(
                                    handler.handle(chunk.messages().getFirst()), "handler completion stage"),
                            Runnable::run)
                    .thenCompose(Function.identity());
            clearInterruptFlag();
            stage.handle((ignored, failure) -> (Void) null).get();
            synchronized (leaseLock) {
                settled.set(true);
            }
            stage.handle((ignored, failure) -> settleMessage(chunk, failure)).get();
            clearInterruptFlag();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (leaseLock) {
                settled.set(true);
            }
            settle(chunk.nackAll(Duration.ZERO));
        } catch (final ExecutionException e) {
            notifyError(unwrap(e));
            clearInterruptFlag();
        } finally {
            extension.cancel(false);
        }
    }

    private @Nullable Chunk pullShared() throws InterruptedException {
        final Chunk chunk;
        if (Thread.interrupted()) {
            throw new InterruptedException("listener worker was interrupted");
        }
        chunk = takeShared();
        if (chunk != null && !chunk.isEmpty() && Thread.interrupted()) {
            settle(chunk.nackAll(Duration.ZERO));
            throw new InterruptedException("listener worker was interrupted before it started a message");
        }
        return chunk;
    }

    private @Nullable Chunk takeShared() throws InterruptedException {
        waiting.incrementAndGet();
        sharing.lock();
        try {
            waiting.decrementAndGet();
            if (shared.isEmpty()) {
                final Chunk chunk;
                chunk = pull(queue.options().singleActiveConsumer() ? 1 : 1 + waiting.get());
                if (chunk == null || chunk.isEmpty()) {
                    return chunk;
                }
                shared.addAll(chunk.perMessage());
            }
            return shared.remove();
        } finally {
            sharing.unlock();
        }
    }

    private @Nullable Chunk pull(final int size) throws InterruptedException {
        try {
            while (!stopping.get()) {
                try {
                    final Chunk chunk;
                    chunk = queue.pull(size, PULL_WAIT, options.leaseDuration());
                    if (chunk.isEmpty()) {
                        queue.settle(chunk.ackAll());
                    }
                    return chunk;
                } catch (final SmqStorageException e) {
                    notifyError(e);
                    clearInterruptFlag();
                    Thread.sleep(PULL_WAIT);
                }
            }
            return null;
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            notifyError(e);
            return null;
        }
    }

    private void settle(final Settlement settlement) {
        final Outcomes outcomes;
        try {
            outcomes = queue.settle(settlement);
            notifyObserver(observer -> observer.onOutcomes(outcomes));
            if (!outcomes.allOk()) {
                notifyError(new SmqException("listener settlement is stale: " + outcomes.stale()));
            }
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            notifyError(e);
        }
    }

    private void extend(final Chunk chunk) {
        final Extension result;
        try {
            result = queue.extend(chunk, options.leaseDuration());
            notifyObserver(observer -> observer.onOutcomes(result.outcomes()));
            if (!result.outcomes().allOk()) {
                notifyError(new SmqException("listener lease extension is stale: "
                        + result.outcomes().stale()));
            }
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            notifyError(e);
        }
    }

    private static void clearInterruptFlag() {
        if (Thread.interrupted()) {
            LOG.log(System.Logger.Level.DEBUG, "cleared the interrupt flag that a listener callback left set");
        }
    }

    private static Throwable unwrap(final Throwable failure) {
        return Objects.requireNonNullElse(failure.getCause(), failure);
    }

    private void notifyError(final Throwable error) {
        notifyObserver(observer -> observer.onError(error));
    }

    private void notifyObserver(final Consumer<ListenerObserver> notification) {
        CompletableFuture.runAsync(
                        () -> ScopedValue.where(insideListener, true)
                                .run(() -> notification.accept(options.observer())),
                        Runnable::run)
                .exceptionally(failure -> {
                    LOG.log(System.Logger.Level.WARNING, "listener observer failed", unwrap(failure));
                    return null;
                })
                .join();
    }

    public void stop() {
        stopping.set(true);
    }

    @Override
    public void close() {
        boolean interrupted;
        interrupted = false;
        stop();
        if (insideListener.isBound()) {
            return;
        }
        while (!workers.isTerminated()) {
            try {
                if (workers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (final InterruptedException e) {
                interrupted = true;
            }
        }
        while (!extensions.isTerminated()) {
            try {
                if (extensions.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (final InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
