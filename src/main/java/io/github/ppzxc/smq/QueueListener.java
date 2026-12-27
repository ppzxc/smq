package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.Disposition;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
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

    static final System.Logger LOG = System.getLogger(QueueListener.class.getName());
    private static final Duration PULL_WAIT = Duration.ofMillis(250);
    private static final int SHARED_PULL_MAX = 100;
    private static final int RUNNING_AND_NEXT = 2;

    private final Queue queue;
    private final ListenerOptions options;
    private final ExecutorService workers;
    private final ScheduledThreadPoolExecutor extensions;
    private final ExecutorService callbackThreads = new ThreadPoolExecutor(
            0,
            Integer.MAX_VALUE,
            1L,
            TimeUnit.MINUTES,
            new SynchronousQueue<>(),
            (callback, stopped) -> Thread.ofPlatform().start(callback));
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final AtomicBoolean forced = new AtomicBoolean();
    private final ScopedValue<Boolean> insideListener = ScopedValue.newInstance();
    private final ReentrantLock sharing = new ReentrantLock();
    private final AtomicInteger waiting = new AtomicInteger();
    private final java.util.Queue<Chunk> shared = new ArrayDeque<>();

    private QueueListener(final Queue queue, final ListenerOptions options, final boolean async) {
        final ThreadFactory workerThreads;
        this.queue = queue;
        this.options = options;
        workerThreads = async ? Thread.ofVirtual().factory() : Executors.defaultThreadFactory();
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
                    protected void afterExecute(final Runnable worker, final @Nullable Throwable failure) {
                        if (failure != null) {
                            logEnd(failure);
                        }
                    }

                    @Override
                    protected void terminated() {
                        callbackThreads.shutdown();
                        extensions.shutdown();
                    }
                };
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final MessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"), false);
        listener.startWorkers(listener::pullShared, chunk -> listener.handleMessage(chunk, handler));
        return listener;
    }

    static QueueListener startChunks(final Queue queue, final ListenerOptions options, final ChunkHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"), false);
        listener.startWorkers(() -> listener.pull(options.chunkSize()), chunk -> listener.handleChunk(chunk, handler));
        return listener;
    }

    static QueueListener startAsync(
            final Queue queue, final ListenerOptions options, final AsyncMessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"), true);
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
            if (!stopping.get()) {
                endAbnormally(e);
            }
            Thread.currentThread().interrupt();
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            endAbnormally(e);
        }
    }

    private void endAbnormally(final Exception cause) {
        notifyError(List.of(), cause);
        logEnd(cause);
    }

    private void logEnd(final Throwable cause) {
        LOG.log(System.Logger.Level.ERROR, "listener worker ended, queue=" + queue.name(), cause);
    }

    private void handleMessage(final Chunk chunk, final MessageHandler handler) {
        final LeaseExtension extension;
        extension = new LeaseExtension(chunk);
        CompletableFuture.runAsync(() -> handler.handle(chunk.messages().getFirst()), Runnable::run)
                .handle((ignored, failure) -> {
                    extension.end();
                    return settleMessage(chunk, failure);
                })
                .join();
        clearInterruptFlag();
    }

    private @Nullable Void settleMessage(final Chunk chunk, final @Nullable Throwable failure) {
        final Throwable error;
        final Message message;
        if (failure == null) {
            settle(chunk.ackAll());
            return null;
        }
        error = unwrap(failure);
        message = chunk.messages().getFirst();
        notifyError(chunk.messageIds(), error);
        if (error instanceof RejectMessageException
                && settle(chunk.settle().reject(message.id()).build())) {
            return null;
        }
        settle(chunk.nackAll(forced.get() ? Duration.ZERO : retryDelay(message)));
        return null;
    }

    private Duration retryDelay(final Message message) {
        final boolean lastDelivery;
        lastDelivery = queue.options().maxDeliveries().equals(OptionalInt.of(message.deliveryCount()));
        return lastDelivery ? Duration.ZERO : options.retryDelayAfter(message.deliveryCount());
    }

    private void handleChunk(final Chunk chunk, final ChunkHandler handler) {
        CompletableFuture.supplyAsync(
                        () -> Objects.requireNonNull(handler.handle(chunk), "handler settlement"), Runnable::run)
                .handle((settlement, failure) -> {
                    if (failure == null) {
                        settle(settlement);
                    } else {
                        notifyError(chunk.messageIds(), unwrap(failure));
                    }
                    return (Void) null;
                })
                .join();
        clearInterruptFlag();
    }

    private final class LeaseExtension {

        private final Chunk chunk;
        private final Object lock = new Object();
        private final AtomicBoolean ended = new AtomicBoolean();
        private final Semaphore extending = new Semaphore(RUNNING_AND_NEXT);
        private final ScheduledFuture<?> schedule;

        private LeaseExtension(final Chunk chunk) {
            final long period;
            this.chunk = chunk;
            period = Math.max(1L, options.leaseDuration().toMillis() / 2L);
            this.schedule = extensions.scheduleAtFixedRate(this::start, period, period, TimeUnit.MILLISECONDS);
        }

        private void start() {
            if (extending.tryAcquire()) {
                Thread.startVirtualThread(this::run);
            }
        }

        private void run() {
            try {
                synchronized (lock) {
                    if (!ended.get() && !forced.get() && !extend(chunk)) {
                        end();
                    }
                }
            } finally {
                extending.release();
            }
        }

        private void end() {
            synchronized (lock) {
                ended.set(true);
            }
            schedule.cancel(false);
        }
    }

    private void processAsync(final Chunk chunk, final AsyncMessageHandler handler) {
        final LeaseExtension extension;
        final CompletableFuture<?> stage;
        extension = new LeaseExtension(chunk);
        try {
            stage = CompletableFuture.supplyAsync(
                            () -> ScopedValue.where(insideListener, true).call(() -> stageOf(chunk, handler)),
                            callbackThreads)
                    .thenCompose(Function.identity());
            stage.handle((ignored, failure) -> (Void) null).get();
            extension.end();
            stage.handle((ignored, failure) -> settleMessage(chunk, failure)).get();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            extension.end();
            settle(chunk.nackAll(Duration.ZERO));
        } catch (final ExecutionException e) {
            notifyError(chunk.messageIds(), unwrap(e));
        } finally {
            extension.end();
        }
    }

    private CompletionStage<?> stageOf(final Chunk chunk, final AsyncMessageHandler handler) {
        if (forced.get()) {
            throw new CancellationException("listener ended before the handler started");
        }
        return Objects.requireNonNull(handler.handle(chunk.messages().getFirst()), "handler completion stage");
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
                chunk = pull(queue.options().singleActiveConsumer() ? 1 : Math.min(SHARED_PULL_MAX, 1 + waiting.get()));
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
        while (!stopping.get()) {
            try {
                final Chunk chunk;
                chunk = queue.pull(size, PULL_WAIT, options.leaseDuration());
                return chunk.isEmpty() && isClosed(chunk) ? null : chunk;
            } catch (final SmqStorageException e) {
                notifyError(List.of(), e);
                clearInterruptFlag();
                Thread.sleep(PULL_WAIT);
            }
        }
        return null;
    }

    private boolean isClosed(final Chunk empty) {
        try {
            queue.settle(empty.ackAll());
            return false;
        } catch (final IllegalStateException e) {
            LOG.log(System.Logger.Level.DEBUG, "listener worker ends because Smq is closed", e);
            return true;
        }
    }

    private boolean settle(final Settlement settlement) {
        final Outcomes outcomes;
        try {
            outcomes = queue.settle(settlement);
            notifyObserver(observer -> observer.onOutcomes(outcomes));
            if (!outcomes.allOk()) {
                notifyError(outcomes.stale(), new SmqException("listener settlement is stale: " + outcomes.stale()));
            }
            return true;
        } catch (final NoDeadLetterQueueException e) {
            notifyError(settlement.items().stream().map(Disposition::id).toList(), e);
            return false;
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            notifyError(settlement.items().stream().map(Disposition::id).toList(), e);
            return true;
        }
    }

    private boolean extend(final Chunk chunk) {
        final Extension result;
        try {
            result = queue.extend(chunk, options.leaseDuration());
            notifyObserver(observer -> observer.onOutcomes(result.outcomes()));
            if (!result.outcomes().allOk()) {
                notifyError(
                        result.outcomes().stale(),
                        new SmqException("listener lease extension is stale: "
                                + result.outcomes().stale()));
            }
            return result.outcomes().allOk();
        } catch (final SmqException e) {
            notifyError(chunk.messageIds(), e);
            return true;
        } catch (final IllegalArgumentException | IllegalStateException e) {
            notifyError(chunk.messageIds(), e);
            return false;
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

    private void notifyError(final List<MessageId> messages, final Throwable error) {
        notifyObserver(observer -> observer.onError(queue.name(), messages, error));
    }

    private void notifyObserver(final Consumer<ListenerObserver> notification) {
        CompletableFuture.runAsync(
                        () -> ScopedValue.where(insideListener, true)
                                .run(() -> notification.accept(options.observer())),
                        Thread.currentThread().isVirtual() ? callbackThreads : Runnable::run)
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
        close(ChronoUnit.FOREVER.getDuration());
    }

    public boolean close(final Duration timeout) {
        final long deadline;
        Validation.wait(timeout);
        stop();
        if (insideListener.isBound()) {
            return false;
        }
        deadline = System.nanoTime() + Validation.saturatedWaitNanos(timeout);
        if (awaitEnd(workers, deadline) && awaitEnd(callbackThreads, deadline) && awaitEnd(extensions, deadline)) {
            return true;
        }
        forced.set(true);
        workers.shutdownNow();
        callbackThreads.shutdownNow();
        return false;
    }

    private static boolean awaitEnd(final ExecutorService threads, final long deadline) {
        boolean ended;
        boolean interrupted;
        ended = threads.isTerminated();
        interrupted = false;
        while (!ended && deadline - System.nanoTime() > 0L) {
            try {
                ended = threads.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            } catch (final InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        return ended;
    }
}
