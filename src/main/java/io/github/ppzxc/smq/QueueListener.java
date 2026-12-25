package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

public final class QueueListener implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(QueueListener.class.getName());
    private static final Duration PULL_WAIT = Duration.ofMillis(250);

    private final Queue queue;
    private final ListenerOptions options;
    private final ExecutorService workers;
    private final ScheduledExecutorService extensions;
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final ScopedValue<Boolean> insideListener = ScopedValue.newInstance();

    private QueueListener(final Queue queue, final ListenerOptions options) {
        this.queue = queue;
        this.options = options;
        this.extensions = Executors.newSingleThreadScheduledExecutor();
        this.workers =
                new ThreadPoolExecutor(
                        options.concurrency(),
                        options.concurrency(),
                        0L,
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>()) {
                    @Override
                    protected void terminated() {
                        extensions.shutdown();
                    }
                };
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final MessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        listener.startWorkers(1, chunk -> listener.handleMessage(chunk, handler));
        return listener;
    }

    static QueueListener startChunks(final Queue queue, final ListenerOptions options, final ChunkHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        listener.startWorkers(options.chunkSize(), chunk -> listener.handleChunk(chunk, handler));
        return listener;
    }

    static QueueListener startAsync(
            final Queue queue, final ListenerOptions options, final AsyncMessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        listener.startWorkers(1, chunk -> listener.processAsync(chunk, handler));
        return listener;
    }

    private void startWorkers(final int size, final Consumer<Chunk> handler) {
        for (int i = 0; i < options.concurrency(); i++) {
            workers.execute(() -> ScopedValue.where(insideListener, true).run(() -> consume(size, handler)));
        }
        workers.shutdown();
    }

    private void consume(final int size, final Consumer<Chunk> handler) {
        while (!stopping.get()) {
            final Chunk chunk;
            chunk = pull(size);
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
    }

    private void handleMessage(final Chunk chunk, final MessageHandler handler) {
        CompletableFuture.runAsync(() -> handler.handle(chunk.messages().getFirst()), Runnable::run)
                .handle((ignored, failure) -> {
                    if (failure == null) {
                        settle(chunk.ackAll());
                    } else {
                        notifyError(unwrap(failure));
                        settle(chunk.nackAll(options.retryDelay()));
                    }
                    return (Void) null;
                })
                .join();
        clearInterruptFlag();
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
        final CompletableFuture<@Nullable Void> settlement;
        leaseLock = new Object();
        settled = new AtomicBoolean();
        period = Math.max(1L, options.leaseDuration().toMillis() / 2L);
        extension = extensions.scheduleAtFixedRate(
                () -> {
                    synchronized (leaseLock) {
                        if (!settled.get()) {
                            extend(chunk);
                        }
                    }
                },
                period,
                period,
                TimeUnit.MILLISECONDS);
        try {
            settlement = CompletableFuture.supplyAsync(
                            () -> Objects.requireNonNull(
                                    handler.handle(chunk.messages().getFirst()), "handler completion stage"),
                            Runnable::run)
                    .thenCompose(Function.identity())
                    .handle((ignored, failure) -> {
                        synchronized (leaseLock) {
                            if (settled.compareAndSet(false, true)) {
                                if (failure == null) {
                                    settle(chunk.ackAll());
                                } else {
                                    notifyError(unwrap(failure));
                                    settle(chunk.nackAll(options.retryDelay()));
                                }
                            }
                        }
                        return (Void) null;
                    });
            clearInterruptFlag();
            settlement.get();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (leaseLock) {
                if (settled.compareAndSet(false, true)) {
                    settle(chunk.nackAll(Duration.ZERO));
                }
            }
        } catch (final ExecutionException e) {
            notifyError(unwrap(e));
            clearInterruptFlag();
        } finally {
            extension.cancel(false);
        }
    }

    private @Nullable Chunk pull(final int size) {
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
        } catch (final InterruptedException e) {
            notifyError(e);
            Thread.currentThread().interrupt();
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
