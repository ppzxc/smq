package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

public final class QueueListener implements AutoCloseable {

    private final Queue queue;
    private final ListenerOptions options;
    private final ExecutorService workers;
    private final ScheduledExecutorService extensions;
    private final AtomicBoolean stopping = new AtomicBoolean();

    private QueueListener(final Queue queue, final ListenerOptions options) {
        this.queue = queue;
        this.options = options;
        this.workers = Executors.newFixedThreadPool(options.concurrency());
        this.extensions = Executors.newSingleThreadScheduledExecutor();
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final MessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        for (int i = 0; i < options.concurrency(); i++) {
            listener.workers.execute(() -> listener.consume(1, chunk -> listener.handleMessage(chunk, handler)));
        }
        return listener;
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final ChunkHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        for (int i = 0; i < options.concurrency(); i++) {
            listener.workers.execute(
                    () -> listener.consume(options.chunkSize(), chunk -> listener.handleChunk(chunk, handler)));
        }
        return listener;
    }

    static QueueListener start(final Queue queue, final ListenerOptions options, final AsyncMessageHandler handler) {
        final QueueListener listener;
        Objects.requireNonNull(handler, "handler");
        listener = new QueueListener(queue, Objects.requireNonNull(options, "options"));
        for (int i = 0; i < options.concurrency(); i++) {
            listener.workers.execute(() -> listener.consume(1, chunk -> listener.processAsync(chunk, handler)));
        }
        return listener;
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
    }

    private void processAsync(final Chunk chunk, final AsyncMessageHandler handler) {
        final Object leaseLock;
        final AtomicBoolean settled;
        final CompletionStage<Void> completion;
        final long period;
        final ScheduledFuture<?> extension;
        leaseLock = new Object();
        settled = new AtomicBoolean();
        completion = CompletableFuture.supplyAsync(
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
            completion.toCompletableFuture().get();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (leaseLock) {
                if (settled.compareAndSet(false, true)) {
                    settle(chunk.nackAll(Duration.ZERO));
                }
            }
        } catch (final ExecutionException e) {
            notifyError(unwrap(e));
        } finally {
            extension.cancel(false);
        }
    }

    private @Nullable Chunk pull(final int size) {
        try {
            return queue.pull(size, Duration.ofMillis(250), options.leaseDuration());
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
            options.observer().onOutcomes(outcomes);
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
            options.observer().onOutcomes(result.outcomes());
            if (!result.outcomes().allOk()) {
                notifyError(new SmqException("listener lease extension is stale: "
                        + result.outcomes().stale()));
            }
        } catch (final SmqException | IllegalArgumentException | IllegalStateException e) {
            notifyError(e);
        }
    }

    private static Throwable unwrap(final Throwable failure) {
        return Objects.requireNonNullElse(failure.getCause(), failure);
    }

    private void notifyError(final Throwable error) {
        options.observer().onError(error);
    }

    @Override
    public void close() {
        boolean interrupted;
        interrupted = false;
        if (!stopping.compareAndSet(false, true)) {
            return;
        }
        workers.shutdown();
        while (!workers.isTerminated()) {
            try {
                if (workers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (final InterruptedException e) {
                interrupted = true;
            }
        }
        extensions.shutdown();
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
