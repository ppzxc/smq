package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QueueListenerTest {

    @TempDir
    Path dir;

    @Test
    void synchronousListenerNacksFailureThenAcksSuccess() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch handled;
        final CountDownLatch failed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(1);
            failed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(final Throwable error) {
                    failed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listen(options, message -> {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("retry");
                }
                handled.countDown();
            });
            try (listener) {
                await(handled);
                await(failed);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 2),
                    List.of(queue.counts().ready(), calls.get()),
                    "handler failure must NACK before success ACK");
        }
    }

    @Test
    void chunkListenerAppliesPartialSettlement() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch settled;
        final QueueListener listener;
        smq = Smq.sqlite(dir.resolve("listener.db")).open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            settled = new CountDownLatch(1);
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = queue.listenChunks(new ListenerOptions(1, 2, Duration.ZERO), chunk -> {
                settled.countDown();
                return chunk.settle()
                        .ack(chunk.messages().getFirst().id())
                        .reject(chunk.messages().getLast().id())
                        .build();
            });
            try (listener) {
                await(settled);
                listener.close();
            }
            assertEquals(0, queue.counts().ready(), "partial ACK and reject must settle the chunk");
        }
    }

    @Test
    void chunkListenerReportsHandlerFailureAndRetriesAfterLeaseExpires() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch failed;
        final CountDownLatch completed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            failed = new CountDownLatch(1);
            completed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = options(Duration.ofMillis(50), new ListenerObserver() {
                @Override
                public void onError(final Throwable error) {
                    failed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenChunks(options, chunk -> {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("retry after lease expiry");
                }
                completed.countDown();
                return chunk.ackAll();
            });
            try (listener) {
                await(failed);
                await(completed);
                listener.close();
            }
            assertEquals(
                    List.of(2, 0L),
                    List.of(calls.get(), queue.counts().ready()),
                    "failed chunk must remain unacked until retry");
        }
    }

    @Test
    void asyncListenerWaitsForCompletionBeforeCloseReturns() throws Exception {
        final Smq smq;
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch closed;
        final QueueListener listener;
        final Thread closing;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            queue.publish(OutgoingMessage.of("async".getBytes(StandardCharsets.UTF_8)));
            listener = queue.listenAsync(ListenerOptions.defaults(), message -> {
                started.countDown();
                return completion;
            });
            await(started);
            closing = new Thread(() -> {
                listener.close();
                closed.countDown();
            });
            closing.start();
            awaitNot(closed, Duration.ofMillis(100));
            completion.complete(null);
            await(closed);
            listener.close();
            assertEquals(0, queue.counts().ready(), "close must wait for async settlement");
        }
    }

    @Test
    void asyncListenerNacksFailedStageThenAcksRetry() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch failed;
        final CountDownLatch completed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            failed = new CountDownLatch(1);
            completed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(final Throwable error) {
                    failed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                if (calls.incrementAndGet() == 1) {
                    return CompletableFuture.failedFuture(
                            new java.util.concurrent.CompletionException(new IllegalStateException("retry")));
                }
                completed.countDown();
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                await(failed);
                await(completed);
                listener.close();
            }
            assertEquals(
                    List.of(2, 0L),
                    List.of(calls.get(), queue.counts().ready()),
                    "failed stage must NACK before retry ACK");
        }
    }

    @Test
    void asyncListenerExtendsLeaseUntilCompletion() throws Exception {
        final Smq smq;
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch extended;
        final ListenerOptions options;
        final QueueListener listener;
        final long leased;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            extended = new CountDownLatch(1);
            options = options(Duration.ofMillis(100), new ListenerObserver() {
                @Override
                public void onOutcomes(final Outcomes outcomes) {
                    if (outcomes.allOk()) {
                        extended.countDown();
                    }
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
                await(started);
                await(extended);
                leased = queue.counts().leased();
                completion.complete(null);
                listener.close();
            }
            assertEquals(
                    List.of(1L, 0L),
                    List.of(leased, queue.counts().ready()),
                    "async work must keep its lease until completion");
        }
    }

    @Test
    void asyncListenerReportsStaleLeaseExtension() throws Exception {
        final Smq smq;
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch stale;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            delegate = smq.declare("q", QueueOptions.defaults());
            queue = (Queue) Proxy.newProxyInstance(
                    Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                        if (method.getName().equals("extend")) {
                            final Chunk chunk;
                            chunk = (Chunk) arguments[0];
                            return new Extension(
                                    null,
                                    new Outcomes(
                                            Map.of(chunk.messages().getFirst().id(), Outcome.STALE)));
                        }
                        try {
                            return method.invoke(delegate, arguments);
                        } catch (final InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            stale = new CountDownLatch(1);
            options = options(Duration.ofMillis(100), new ListenerObserver() {
                @Override
                public void onError(final Throwable error) {
                    stale.countDown();
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, options, (AsyncMessageHandler) message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
                await(started);
                await(stale);
                completion.complete(null);
                listener.close();
            }
            assertEquals(0, delegate.counts().ready(), "late async completion must settle its message");
        }
    }

    @Test
    void synchronousListenerReportsStaleSettlement() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch stale;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            stale = new CountDownLatch(1);
            handled = new CountDownLatch(1);
            options = options(Duration.ofMillis(50), new ListenerObserver() {
                @Override
                public void onOutcomes(final Outcomes outcomes) {
                    if (!outcomes.allOk()) {
                        stale.countDown();
                    }
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listen(options, message -> {
                final Chunk replacement;
                try {
                    Thread.sleep(100);
                    replacement = queue.pull(1, Duration.ZERO, Duration.ofSeconds(1));
                    queue.settle(replacement.ackAll());
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                handled.countDown();
            });
            try (listener) {
                await(handled);
                await(stale);
                listener.close();
            }
            assertEquals(0, queue.counts().ready(), "stale settlement must not duplicate the message");
        }
    }

    @Test
    void synchronousListenerReportsSettlementFailureAfterQueueCloses() throws Exception {
        final Smq smq;
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final CountDownLatch failed;
        final ListenerOptions options;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        queue = smq.declare("q", QueueOptions.defaults());
        started = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failed = new CountDownLatch(1);
        options = options(Duration.ofSeconds(30), new ListenerObserver() {
            @Override
            public void onError(final Throwable error) {
                failed.countDown();
            }
        });
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        listener = queue.listen(options, message -> {
            started.countDown();
            await(release);
        });

        await(started);
        smq.close();
        release.countDown();
        try (listener) {
            await(failed);
            listener.close();
        }
        assertEquals(0, failed.getCount(), "settlement failure must reach the observer");
    }

    @Test
    void listenerOptionsValidateLimitsAndDurations() {
        final List<Class<?>> failures;
        failures = List.of(
                failure(() -> new ListenerOptions(0, 1, Duration.ZERO)),
                failure(() -> new ListenerOptions(1, 0, Duration.ZERO)),
                failure(() -> new ListenerOptions(1, 1, Duration.ofNanos(-1))));
        assertEquals(
                List.of(IllegalArgumentException.class, IllegalArgumentException.class, IllegalArgumentException.class),
                failures,
                "listener limits and retry delay must be validated");
    }

    @Test
    void closeRestoresInterruptAfterDrainingWorkers() {
        final Smq smq;
        final Queue queue;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            listener = queue.listen(ListenerOptions.defaults(), message -> {});
            Thread.currentThread().interrupt();
            listener.close();
            assertTrue(Thread.currentThread().isInterrupted(), "close must restore interrupt status");
            Thread.interrupted();
        }
    }

    @Test
    void emptyQueueListenerClosesAfterAnEmptyPull() throws Exception {
        final Smq smq;
        final Queue queue;
        final QueueListener listener;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            listener = queue.listen(ListenerOptions.defaults(), message -> {});
            Thread.sleep(300);
            listener.close();
            assertEquals(0, queue.counts().ready(), "empty listener must leave queue empty");
        }
    }

    @Test
    void interruptedPullIsReportedAndStopsWorker() throws Exception {
        final CountDownLatch failed;
        final Queue queue;
        final ListenerOptions options;
        final QueueListener listener;
        failed = new CountDownLatch(1);
        queue = (Queue) Proxy.newProxyInstance(
                Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                    throw new InterruptedException("pull interrupted");
                });
        options = options(Duration.ofSeconds(30), new ListenerObserver() {
            @Override
            public void onError(final Throwable error) {
                failed.countDown();
            }
        });
        listener = QueueListener.start(queue, options, (MessageHandler) message -> {});
        try (listener) {
            await(failed);
            listener.close();
        }
        assertEquals(0, failed.getCount(), "interrupted pull must reach the observer");
    }

    @Test
    void closeRacingWithPullReturnsPulledMessageToQueue() throws Exception {
        final Smq smq;
        final Queue delegate;
        final CountDownLatch pulled;
        final CountDownLatch release;
        final CountDownLatch closed;
        final Queue queue;
        final QueueListener listener;
        final Thread closing;
        final Chunk returned;
        smq = Smq.inMemory().open();
        try (smq) {
            delegate = smq.declare("q", QueueOptions.defaults());
            pulled = new CountDownLatch(1);
            release = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            queue = (Queue) Proxy.newProxyInstance(
                    Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                        final Chunk chunk;
                        if (!method.getName().equals("pull")) {
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (final InvocationTargetException e) {
                                throw e.getCause();
                            }
                        }
                        chunk = (Chunk) method.invoke(delegate, arguments);
                        pulled.countDown();
                        await(release);
                        return chunk;
                    });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, ListenerOptions.defaults(), (MessageHandler) message -> {});
            try (listener) {
                await(pulled);
                closing = new Thread(() -> {
                    listener.close();
                    closed.countDown();
                });
                closing.start();
                Thread.sleep(50);
                release.countDown();
                await(closed);
                returned = delegate.pull(1, Duration.ZERO);
                listener.close();
            }
            assertEquals(
                    List.of(1, true),
                    List.of(
                            returned.messages().size(),
                            delegate.settle(returned.ackAll()).allOk()),
                    "close must return a message pulled during shutdown");
        }
    }

    private static ListenerOptions options(final Duration lease, final ListenerObserver observer) {
        return new ListenerOptions(1, 1, Duration.ZERO, lease, observer);
    }

    private static Class<?> failure(final Runnable action) {
        try {
            action.run();
            throw new AssertionError("expected IllegalArgumentException");
        } catch (final IllegalArgumentException e) {
            return IllegalArgumentException.class;
        }
    }

    private static void await(final CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("latch did not open before timeout");
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void awaitNot(final CountDownLatch latch, final Duration duration) {
        try {
            if (latch.await(duration.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("latch opened before expected");
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
