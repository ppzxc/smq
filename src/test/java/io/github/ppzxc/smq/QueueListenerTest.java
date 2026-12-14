package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QueueListenerTest {

    @TempDir
    Path dir;

    @Test
    void synchronousListenerNacksFailureThenAcksSuccess() throws Exception {
        assertAll(
                () -> verifySynchronousRetry(Smq.inMemory().open()),
                () -> verifySynchronousRetry(
                        Smq.sqlite(dir.resolve("sync-retry.db")).open()));
    }

    @Test
    void synchronousListenerMovesMaxDeliveriesToDeadLetterQueue() throws Exception {
        assertAll(
                () -> verifyMaxDeliveries(Smq.inMemory().open()),
                () -> verifyMaxDeliveries(
                        Smq.sqlite(dir.resolve("sync-dead-letter.db")).open()));
    }

    @Test
    void synchronousListenerHonorsConcurrencyLimit() throws Exception {
        assertAll(
                () -> verifyConcurrencyLimit(Smq.inMemory().open()),
                () -> verifyConcurrencyLimit(
                        Smq.sqlite(dir.resolve("sync-concurrency.db")).open()));
    }

    @Test
    void chunkListenerAppliesPartialSettlement() throws Exception {
        assertAll(
                () -> verifyChunkPartialSettlement(Smq.inMemory().open()),
                () -> verifyChunkPartialSettlement(
                        Smq.sqlite(dir.resolve("listener.db")).open()));
    }

    @Test
    void chunkListenerReportsHandlerFailureAndRetriesAfterLeaseExpires() throws Exception {
        assertAll(
                () -> verifyChunkRetry(Smq.inMemory().open()),
                () -> verifyChunkRetry(Smq.sqlite(dir.resolve("chunk-retry.db")).open()));
    }

    @Test
    void chunkListenerReportsStaleSettlementInBothStores() throws Exception {
        assertAll(
                () -> verifyChunkStaleSettlement(Smq.inMemory().open()),
                () -> verifyChunkStaleSettlement(
                        Smq.sqlite(dir.resolve("chunk-stale.db")).open()));
    }

    @Test
    void chunkListenerWaitsForActiveSettlementDuringCloseInBothStores() throws Exception {
        assertAll(
                () -> verifyChunkClose(Smq.inMemory().open()),
                () -> verifyChunkClose(Smq.sqlite(dir.resolve("chunk-close.db")).open()));
    }

    @Test
    void asyncListenerWaitsForCompletionBeforeCloseReturns() throws Exception {
        assertAll(
                () -> verifyAsyncClose(Smq.inMemory().open()),
                () -> verifyAsyncClose(Smq.sqlite(dir.resolve("async-close.db")).open()));
    }

    @Test
    void asyncListenerNacksFailedStageThenAcksRetry() throws Exception {
        assertAll(
                () -> verifyAsyncRetry(Smq.inMemory().open()),
                () -> verifyAsyncRetry(Smq.sqlite(dir.resolve("async-retry.db")).open()));
    }

    @Test
    void asyncListenerKeepsSlotUntilCompletionInBothStores() throws Exception {
        assertAll(
                () -> verifyAsyncConcurrency(Smq.inMemory().open()),
                () -> verifyAsyncConcurrency(
                        Smq.sqlite(dir.resolve("async-concurrency.db")).open()));
    }

    @Test
    void asyncListenerExtendsLeaseUntilCompletion() throws Exception {
        assertAll(
                () -> verifyAsyncExtension(Smq.inMemory().open()),
                () -> verifyAsyncExtension(
                        Smq.sqlite(dir.resolve("async-extension.db")).open()));
    }

    @Test
    void asyncCompletionWaitsForAnInFlightLeaseExtension() throws Exception {
        final Smq smq;
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch extensionStarted;
        final CountDownLatch releaseExtension;
        final CountDownLatch settlementStarted;
        final CountDownLatch completionReturned;
        final AtomicInteger errors;
        final ListenerOptions options;
        final QueueListener listener;
        final Thread completing;
        final boolean settledBeforeExtensionReturned;
        smq = Smq.inMemory().open();
        try (smq) {
            delegate = smq.declare("q", QueueOptions.defaults());
            extensionStarted = new CountDownLatch(1);
            releaseExtension = new CountDownLatch(1);
            settlementStarted = new CountDownLatch(1);
            queue = (Queue) Proxy.newProxyInstance(
                    Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                        if (method.getName().equals("extend")) {
                            extensionStarted.countDown();
                            await(releaseExtension);
                        } else if (method.getName().equals("settle")) {
                            settlementStarted.countDown();
                        }
                        try {
                            return method.invoke(delegate, arguments);
                        } catch (final InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            completionReturned = new CountDownLatch(1);
            errors = new AtomicInteger();
            options = options(Duration.ofMillis(100), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
                    errors.incrementAndGet();
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, options, (AsyncMessageHandler) message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
                await(started);
                await(extensionStarted);
                completing = new Thread(() -> {
                    completion.complete(null);
                    completionReturned.countDown();
                });
                completing.start();
                settledBeforeExtensionReturned = awaitWithin(settlementStarted, Duration.ofMillis(250));
                releaseExtension.countDown();
                await(completionReturned);
                listener.close();
            } finally {
                releaseExtension.countDown();
            }
            assertEquals(
                    List.of(false, 0, 0L),
                    List.of(
                            settledBeforeExtensionReturned,
                            errors.get(),
                            delegate.counts().ready()),
                    "completion must not settle before an in-flight lease extension finishes");
        }
    }

    @Test
    void asyncListenerReportsStaleLeaseExtensionAndLateSettlementInBothStores() throws Exception {
        assertAll(
                () -> verifyStaleAsyncCompletion(Smq.inMemory().open()),
                () -> verifyStaleAsyncCompletion(
                        Smq.sqlite(dir.resolve("async-stale.db")).open()));
    }

    private static void verifyStaleAsyncCompletion(final Smq smq) throws Exception {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch staleExtension;
        final CountDownLatch staleSettlement;
        final ListenerOptions options;
        final QueueListener listener;
        final Chunk replacement;
        final Outcomes outcomes;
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
            staleExtension = new CountDownLatch(1);
            staleSettlement = new CountDownLatch(1);
            options = options(Duration.ofMillis(100), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
                    final String message;
                    message = String.valueOf(error.getMessage());
                    if (message.startsWith("listener lease extension is stale")) {
                        staleExtension.countDown();
                    }
                    if (message.startsWith("listener settlement is stale")) {
                        staleSettlement.countDown();
                    }
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, options, (AsyncMessageHandler) message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
                await(started);
                await(staleExtension);
                replacement = delegate.pull(1, Duration.ofSeconds(2), Duration.ofSeconds(1));
                outcomes = delegate.settle(replacement.ackAll());
                completion.complete(null);
                await(staleSettlement);
                listener.close();
            }
            assertEquals(
                    List.of(true, 0L, 0L, 0L, 0L),
                    List.of(
                            outcomes.allOk(),
                            delegate.counts().ready(),
                            delegate.counts().leased(),
                            delegate.counts().delayed(),
                            staleSettlement.getCount()),
                    "late completion must report stale after another delivery settles the message");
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
                public void onOutcomes(final @NonNull Outcomes outcomes) {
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
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final CountDownLatch failed;
        final ListenerOptions options;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            started = new CountDownLatch(1);
            release = new CountDownLatch(1);
            failed = new CountDownLatch(1);
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
                    failed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options, message -> {
                started.countDown();
                await(release);
            })) {

                await(started);
                smq.close();
                release.countDown();
                await(failed);
                listener.close();
                assertEquals(0, failed.getCount(), "settlement failure must reach the observer");
            }
        }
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
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            try (QueueListener listener = queue.listen(ListenerOptions.defaults(), message -> {})) {
                Thread.currentThread().interrupt();
                listener.close();
                assertTrue(Thread.currentThread().isInterrupted(), "close must restore interrupt status");
                Thread.interrupted();
            }
        }
    }

    @Test
    void emptyQueueListenerClosesAfterAnEmptyPull() throws Exception {
        final Smq smq;
        final Queue queue;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            try (QueueListener listener = queue.listen(ListenerOptions.defaults(), message -> {})) {
                Thread.sleep(300);
                listener.close();
                assertEquals(0, queue.counts().ready(), "empty listener must leave queue empty");
            }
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
            public void onError(final @NonNull Throwable error) {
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

    private static void verifyAsyncConcurrency(final Smq smq) throws Exception {
        final Queue queue;
        final CompletableFuture<Void> firstCompletion;
        final CompletableFuture<Void> secondCompletion;
        final CountDownLatch firstStarted;
        final CountDownLatch secondStarted;
        final AtomicInteger calls;
        final QueueListener listener;
        final QueueCounts beforeCompletion;
        final QueueCounts afterFirst;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            firstCompletion = new CompletableFuture<>();
            secondCompletion = new CompletableFuture<>();
            firstStarted = new CountDownLatch(1);
            secondStarted = new CountDownLatch(1);
            calls = new AtomicInteger();
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = queue.listenAsync(options(Duration.ofSeconds(30), ListenerObserver.ignoring()), message -> {
                if (calls.incrementAndGet() == 1) {
                    firstStarted.countDown();
                    return firstCompletion;
                }
                secondStarted.countDown();
                return secondCompletion;
            });
            try (listener) {
                await(firstStarted);
                awaitNot(secondStarted, Duration.ofMillis(100));
                beforeCompletion = queue.counts();
                firstCompletion.complete(null);
                await(secondStarted);
                afterFirst = queue.counts();
                secondCompletion.complete(null);
                listener.close();
            }
            assertEquals(
                    List.of(1L, 1L, 1L, 0L, 2, 0L),
                    List.of(
                            beforeCompletion.leased(),
                            beforeCompletion.ready(),
                            afterFirst.leased(),
                            afterFirst.ready(),
                            calls.get(),
                            queue.counts().ready()),
                    "async work must hold its slot and remain unacked until completion");
        }
    }

    private static void verifyAsyncRetry(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch failed;
        final CountDownLatch completed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            failed = new CountDownLatch(1);
            completed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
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

    private static void verifyAsyncClose(final Smq smq) throws Exception {
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch closed;
        final QueueListener listener;
        final Thread closing;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(ListenerOptions.defaults(), message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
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
            }
            assertEquals(0L, queue.counts().ready(), "close must wait for async settlement");
        }
    }

    private static void verifyAsyncExtension(final Smq smq) throws Exception {
        final Queue queue;
        final CompletableFuture<Void> completion;
        final CountDownLatch started;
        final CountDownLatch extended;
        final ListenerOptions options;
        final QueueListener listener;
        final long leased;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            extended = new CountDownLatch(1);
            options = options(Duration.ofMillis(100), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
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

    private static void verifySynchronousRetry(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch handled;
        final CountDownLatch failed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(1);
            failed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = new ListenerOptions(1, 1, Duration.ofMillis(200), Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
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
                await(failed);
                awaitNot(handled, Duration.ofMillis(50));
                await(handled);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 2),
                    List.of(queue.counts().ready(), calls.get()),
                    "handler failure must use delayed NACK before success ACK");
        }
    }

    private static void verifyMaxDeliveries(final Smq smq) throws Exception {
        final Queue queue;
        final Queue deadLetterQueue;
        final CountDownLatch failedTwice;
        final AtomicInteger calls;
        final QueueListener listener;
        try (smq) {
            deadLetterQueue = smq.declare("q.dlq", QueueOptions.defaults());
            queue = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "q.dlq"));
            failedTwice = new CountDownLatch(2);
            calls = new AtomicInteger();
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listen(
                    options(Duration.ofSeconds(30), new ListenerObserver() {
                        @Override
                        public void onError(final @NonNull Throwable error) {
                            failedTwice.countDown();
                        }
                    }),
                    message -> {
                        calls.incrementAndGet();
                        throw new IllegalStateException("retry");
                    });
            try (listener) {
                await(failedTwice);
                awaitReady(deadLetterQueue, 1L);
                listener.close();
            }
            assertEquals(
                    List.of(2, 0L, 1L),
                    List.of(
                            calls.get(),
                            queue.counts().ready(),
                            deadLetterQueue.counts().ready()),
                    "queue delivery limit must route failed messages to its dead letter queue");
        }
    }

    private static void verifyChunkRetry(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch failed;
        final CountDownLatch completed;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            failed = new CountDownLatch(1);
            completed = new CountDownLatch(1);
            calls = new AtomicInteger();
            options = options(Duration.ofMillis(50), new ListenerObserver() {
                @Override
                public void onError(final @NonNull Throwable error) {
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

    private static void verifyChunkStaleSettlement(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch stale;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            stale = new CountDownLatch(1);
            handled = new CountDownLatch(1);
            options = options(Duration.ofMillis(50), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    if (!outcomes.allOk()) {
                        stale.countDown();
                    }
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenChunks(options, chunk -> {
                final Chunk replacement;
                try {
                    Thread.sleep(100L);
                    replacement = queue.pull(1, Duration.ZERO, Duration.ofSeconds(1));
                    queue.settle(replacement.ackAll());
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                handled.countDown();
                return chunk.ackAll();
            });
            try (listener) {
                await(handled);
                await(stale);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 0L, 0L),
                    List.of(
                            queue.counts().ready(),
                            queue.counts().leased(),
                            queue.counts().delayed()),
                    "stale chunk settlement must not duplicate the replacement delivery");
        }
    }

    private static void verifyChunkClose(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final CountDownLatch closed;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            started = new CountDownLatch(1);
            release = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenChunks(ListenerOptions.defaults(), chunk -> {
                started.countDown();
                await(release);
                return chunk.ackAll();
            });
            try (listener) {
                try {
                    await(started);
                    new Thread(() -> {
                                listener.close();
                                closed.countDown();
                            })
                            .start();
                    awaitNot(closed, Duration.ofMillis(100));
                } finally {
                    release.countDown();
                }
                await(closed);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 0L),
                    List.of(queue.counts().ready(), queue.counts().leased()),
                    "close must wait for active chunk settlement");
        }
    }

    private static void verifyConcurrencyLimit(final Smq smq) throws Exception {
        final Queue queue;
        final CountDownLatch completed;
        final CountDownLatch entered;
        final CountDownLatch release;
        final AtomicInteger active;
        final AtomicInteger maximum;
        final QueueListener listener;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            completed = new CountDownLatch(3);
            entered = new CountDownLatch(2);
            release = new CountDownLatch(1);
            active = new AtomicInteger();
            maximum = new AtomicInteger();
            queue.publish(List.of(
                    OutgoingMessage.of(new byte[] {1}),
                    OutgoingMessage.of(new byte[] {2}),
                    OutgoingMessage.of(new byte[] {3})));
            listener = queue.listen(
                    new ListenerOptions(2, 1, Duration.ZERO, Duration.ofSeconds(30), ListenerObserver.ignoring()),
                    message -> {
                        final int nowActive;
                        nowActive = active.incrementAndGet();
                        maximum.accumulateAndGet(nowActive, Math::max);
                        entered.countDown();
                        await(release);
                        active.decrementAndGet();
                        completed.countDown();
                    });
            try (listener) {
                await(entered);
                release.countDown();
                await(completed);
                listener.close();
            }
            assertEquals(
                    List.of(2, 0L),
                    List.of(maximum.get(), queue.counts().ready()),
                    "listener must not exceed configured handler concurrency");
        }
    }

    private static void verifyChunkPartialSettlement(final Smq smq) throws Exception {
        final Queue queue;
        final Queue deadLetterQueue;
        final CountDownLatch settled;
        final QueueListener listener;
        try (smq) {
            deadLetterQueue = smq.declare("q.dlq", QueueOptions.defaults());
            queue = smq.declare("q", QueueOptions.defaults().deadLetterQueue("q.dlq"));
            settled = new CountDownLatch(1);
            queue.publish(List.of(
                    OutgoingMessage.of(new byte[] {1}),
                    OutgoingMessage.of(new byte[] {2}),
                    OutgoingMessage.of(new byte[] {3})));
            listener = queue.listenChunks(new ListenerOptions(1, 3, Duration.ZERO), chunk -> {
                settled.countDown();
                return chunk.settle()
                        .ack(chunk.messages().getFirst().id())
                        .nack(chunk.messages().get(1).id(), Duration.ofSeconds(30))
                        .reject(chunk.messages().getLast().id())
                        .build();
            });
            try (listener) {
                await(settled);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 0L, 1L, 1L),
                    List.of(
                            queue.counts().ready(),
                            queue.counts().leased(),
                            queue.counts().delayed(),
                            deadLetterQueue.counts().ready()),
                    "mixed settlement must ACK, delay NACK, and dead-letter through existing semantics");
        }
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

    private static void awaitReady(final Queue queue, final long ready) throws InterruptedException {
        final long deadline;
        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (queue.counts().ready() != ready && System.nanoTime() < deadline) {
            Thread.sleep(10L);
        }
        if (queue.counts().ready() != ready) {
            throw new AssertionError("queue did not reach expected ready count: " + ready);
        }
    }

    private static boolean awaitWithin(final CountDownLatch latch, final Duration duration) {
        try {
            return latch.await(duration.toMillis(), TimeUnit.MILLISECONDS);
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
