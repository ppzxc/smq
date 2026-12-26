package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerTest {

    @TempDir
    Path dir;

    @Test
    void synchronousListenerNacksFailureThenAcksSuccess() {
        assertAll(
                () -> verifySynchronousRetry(Smq.inMemory().open()),
                () -> verifySynchronousRetry(
                        Smq.sqlite(dir.resolve("sync-retry.db")).open()));
    }

    @Test
    void synchronousListenerMovesMaxDeliveriesToDeadLetterQueue() {
        assertAll(
                () -> verifyMaxDeliveries(Smq.inMemory().open()),
                () -> verifyMaxDeliveries(
                        Smq.sqlite(dir.resolve("sync-dead-letter.db")).open()));
    }

    @Test
    void synchronousListenerHonorsConcurrencyLimit() {
        assertAll(
                () -> verifyConcurrencyLimit(Smq.inMemory().open()),
                () -> verifyConcurrencyLimit(
                        Smq.sqlite(dir.resolve("sync-concurrency.db")).open()));
    }

    @Test
    void chunkListenerAppliesPartialSettlement() {
        assertAll(
                () -> verifyChunkPartialSettlement(Smq.inMemory().open()),
                () -> verifyChunkPartialSettlement(
                        Smq.sqlite(dir.resolve("listener.db")).open()));
    }

    @Test
    void chunkListenerReportsHandlerFailureAndRetriesAfterLeaseExpires() {
        assertAll(
                () -> verifyChunkRetry(Smq.inMemory().open()),
                () -> verifyChunkRetry(Smq.sqlite(dir.resolve("chunk-retry.db")).open()));
    }

    @Test
    void chunkListenerReportsStaleSettlementInBothStores() {
        assertAll(
                () -> verifyChunkStaleSettlement(Smq.inMemory().open()),
                () -> verifyChunkStaleSettlement(
                        Smq.sqlite(dir.resolve("chunk-stale.db")).open()));
    }

    @Test
    void chunkListenerWaitsForActiveSettlementDuringCloseInBothStores() {
        assertAll(
                () -> verifyChunkClose(Smq.inMemory().open()),
                () -> verifyChunkClose(Smq.sqlite(dir.resolve("chunk-close.db")).open()));
    }

    @Test
    void asyncListenerWaitsForCompletionBeforeCloseReturns() {
        assertAll(
                () -> verifyAsyncClose(Smq.inMemory().open()),
                () -> verifyAsyncClose(Smq.sqlite(dir.resolve("async-close.db")).open()));
    }

    @Test
    void asyncListenerNacksFailedStageThenAcksRetry() {
        assertAll(
                () -> verifyAsyncRetry(Smq.inMemory().open()),
                () -> verifyAsyncRetry(Smq.sqlite(dir.resolve("async-retry.db")).open()));
    }

    @Test
    void asyncListenerKeepsSlotUntilCompletionInBothStores() {
        assertAll(
                () -> verifyAsyncConcurrency(Smq.inMemory().open()),
                () -> verifyAsyncConcurrency(
                        Smq.sqlite(dir.resolve("async-concurrency.db")).open()));
    }

    @Test
    void asyncListenerExtendsLeaseUntilCompletion() {
        assertAll(
                () -> verifyAsyncExtension(Smq.inMemory().open()),
                () -> verifyAsyncExtension(
                        Smq.sqlite(dir.resolve("async-extension.db")).open()));
    }

    @Test
    void asyncListenerExtendsALeaseWhileAnotherExtensionIsInFlight() {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch extending;
        final CountDownLatch release;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean bothExtending;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            extending = new CountDownLatch(2);
            release = new CountDownLatch(1);
            queue = observing(delegate, "extend", () -> {
                extending.countDown();
                await(release);
            });
            options = new ListenerOptions(2, 1, Duration.ZERO, Duration.ofMillis(200), ListenerObserver.ignoring());
            delegate.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = QueueListener.startAsync(queue, options, message -> completion);
            try (listener) {
                bothExtending = awaitWithin(extending, Duration.ofSeconds(4));
                release.countDown();
                completion.complete(null);
                listener.close();
            }
            assertTrue(bothExtending, "one slow lease extension must not delay the extension of another message");
        }
    }

    @Test
    void asyncCompletionWaitsForAnInFlightLeaseExtension() {
        final Smq smq;
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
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
                        if ("extend".equals(method.getName())) {
                            extensionStarted.countDown();
                            await(releaseExtension);
                        } else if ("settle".equals(method.getName())) {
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
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.incrementAndGet();
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(queue, options, message -> {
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
    void asyncSettlementDoesNotHoldTheThreadThatCompletesTheStage() {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch started;
        final CountDownLatch settling;
        final CountDownLatch releaseSettlement;
        final CountDownLatch completionReturned;
        final QueueListener listener;
        final boolean returnedDuringSettlement;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            settling = new CountDownLatch(1);
            releaseSettlement = new CountDownLatch(1);
            completionReturned = new CountDownLatch(1);
            queue = observing(delegate, "settle", () -> {
                settling.countDown();
                await(releaseSettlement);
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(queue, ListenerOptions.defaults(), message -> {
                started.countDown();
                return completion;
            });
            try (listener) {
                await(started);
                new Thread(() -> {
                            completion.complete(null);
                            completionReturned.countDown();
                        })
                        .start();
                await(settling);
                returnedDuringSettlement = awaitWithin(completionReturned, Duration.ofSeconds(4));
                releaseSettlement.countDown();
                listener.close();
            }
            assertEquals(
                    List.of(true, 0L, 0L),
                    List.of(
                            returnedDuringSettlement,
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "the thread that completes the stage must not wait for the settlement");
        }
    }

    @Test
    void asyncWorkersAreVirtualButCallbacksRunOnPlatformThreads() {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<Boolean> workerIsVirtual;
        final CompletableFuture<Boolean> handlerIsVirtual;
        final CompletableFuture<Boolean> observerIsVirtual;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            workerIsVirtual = new CompletableFuture<>();
            handlerIsVirtual = new CompletableFuture<>();
            observerIsVirtual = new CompletableFuture<>();
            queue = observing(
                    delegate,
                    "pull",
                    () -> workerIsVirtual.complete(Thread.currentThread().isVirtual()));
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    observerIsVirtual.complete(Thread.currentThread().isVirtual());
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(queue, options, message -> {
                handlerIsVirtual.complete(Thread.currentThread().isVirtual());
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                assertEquals(
                        List.of(true, false, false),
                        List.of(workerIsVirtual.join(), handlerIsVirtual.join(), observerIsVirtual.join()),
                        "waiting must hold no OS thread, and callbacks must not pin the carriers that commits need");
                listener.close();
            }
        }
    }

    @Test
    void extensionMissedDuringASlowOneRunsWithoutWaitingForTheNextPeriod() throws InterruptedException {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch first;
        final CountDownLatch second;
        final CountDownLatch releaseFirst;
        final QueueListener listener;
        final boolean caughtUp;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            first = new CountDownLatch(1);
            second = new CountDownLatch(2);
            releaseFirst = new CountDownLatch(1);
            queue = observing(delegate, "extend", () -> {
                first.countDown();
                second.countDown();
                await(releaseFirst);
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(
                    queue, options(Duration.ofSeconds(4L), ListenerObserver.ignoring()), message -> completion);
            try (listener) {
                await(first);
                Thread.sleep(Duration.ofMillis(2200L));
                releaseFirst.countDown();
                caughtUp = awaitWithin(second, Duration.ofSeconds(1L));
                completion.complete(null);
                listener.close();
            } finally {
                releaseFirst.countDown();
                completion.complete(null);
            }
            assertTrue(caughtUp, "extensions a whole lease apart leave no margin before the lease expires");
        }
    }

    @Test
    void slowLeaseExtensionsDoNotPileUpBeforeSettlement() throws InterruptedException {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch extending;
        final CountDownLatch releaseExtension;
        final AtomicInteger extensions;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            extending = new CountDownLatch(1);
            releaseExtension = new CountDownLatch(1);
            extensions = new AtomicInteger();
            queue = observing(delegate, "extend", () -> {
                extensions.incrementAndGet();
                extending.countDown();
                await(releaseExtension);
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(
                    queue, options(Duration.ofMillis(200), ListenerObserver.ignoring()), message -> completion);
            try (listener) {
                await(extending);
                Thread.sleep(Duration.ofSeconds(1L));
                completion.complete(null);
                releaseExtension.countDown();
                listener.close();
            } finally {
                releaseExtension.countDown();
            }
            assertTrue(
                    extensions.get() <= 3,
                    () -> extensions.get() + " extensions ran although one was in progress all the time");
        }
    }

    @Test
    void unexpectedSettlementFailureIsReportedAndDoesNotStopAsyncWorker() {
        final Queue delegate;
        final Queue queue;
        final AtomicInteger settlements;
        final List<Class<?>> errors;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean handledAll;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            settlements = new AtomicInteger();
            errors = new CopyOnWriteArrayList<>();
            handled = new CountDownLatch(2);
            queue = observing(delegate, "settle", () -> {
                if (settlements.incrementAndGet() == 1) {
                    throw new UnsupportedOperationException("settle");
                }
            });
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                }
            });
            delegate.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = QueueListener.startAsync(queue, options, message -> {
                handled.countDown();
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                handledAll = awaitWithin(handled, Duration.ofSeconds(5));
                listener.close();
            }
            assertEquals(
                    List.of(true, List.of(UnsupportedOperationException.class), 0L, 1L),
                    List.of(
                            handledAll,
                            errors,
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "worker must report the failure, leave the message leased, and handle the next message");
        }
    }

    @Test
    void asyncListenerReportsStaleLeaseExtensionAndLateSettlementInBothStores() {
        assertAll(
                () -> verifyStaleAsyncCompletion(Smq.inMemory().open()),
                () -> verifyStaleAsyncCompletion(
                        Smq.sqlite(dir.resolve("async-stale.db")).open()));
    }

    private static void verifyStaleAsyncCompletion(final Smq smq) throws InterruptedException {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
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
                        if ("extend".equals(method.getName())) {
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
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    final String message;
                    message = String.valueOf(error.getMessage());
                    if (messages.size() == 1 && message.startsWith("listener lease extension is stale")) {
                        staleExtension.countDown();
                    }
                    if (messages.size() == 1 && message.startsWith("listener settlement is stale")) {
                        staleSettlement.countDown();
                    }
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(queue, options, message -> {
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
    void synchronousListenerReportsStaleSettlement() {
        final Smq smq;
        final MutableClock clock;
        final Queue queue;
        final CountDownLatch stale;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        clock = new MutableClock(Instant.EPOCH);
        smq = Smq.inMemory().clock(clock).open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            stale = new CountDownLatch(1);
            handled = new CountDownLatch(1);
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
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
                    clock.advance(Duration.ofSeconds(30));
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
    void synchronousListenerReportsSettlementFailureAfterQueueCloses() {
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final CountDownLatch failed;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            started = new CountDownLatch(1);
            release = new CountDownLatch(1);
            failed = new CountDownLatch(1);
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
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
    void emptyQueueListenerClosesAfterAnEmptyPull() throws InterruptedException {
        final Smq smq;
        final Queue queue;
        smq = Smq.inMemory().open();
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            try (QueueListener listener = queue.listen(ListenerOptions.defaults(), message -> {})) {
                Thread.sleep(Duration.ofMillis(300));
                listener.close();
                assertEquals(0, queue.counts().ready(), "empty listener must leave queue empty");
            }
        }
    }

    @Test
    void interruptedPullIsReportedAndStopsWorker() {
        final CountDownLatch failed;
        final Queue queue;
        final ListenerOptions options;
        final QueueListener listener;
        failed = new CountDownLatch(1);
        queue = (Queue) Proxy.newProxyInstance(
                Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                    if ("options".equals(method.getName())) {
                        return QueueOptions.defaults();
                    }
                    if ("name".equals(method.getName())) {
                        return "q";
                    }
                    throw new InterruptedException("pull interrupted");
                });
        options = options(Duration.ofSeconds(30), new ListenerObserver() {
            @Override
            public void onError(
                    final @NonNull String name,
                    final @NonNull List<MessageId> messages,
                    final @NonNull Throwable error) {
                failed.countDown();
            }
        });
        listener = QueueListener.start(queue, options, message -> {});
        try (listener) {
            await(failed);
            listener.close();
        }
        assertEquals(0, failed.getCount(), "interrupted pull must reach the observer");
    }

    @Test
    void closeRacingWithPullReturnsPulledMessageToQueue() throws InterruptedException {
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
                        if (!"pull".equals(method.getName())) {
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
            listener = QueueListener.start(queue, ListenerOptions.defaults(), message -> {});
            try (listener) {
                await(pulled);
                closing = new Thread(() -> {
                    listener.close();
                    closed.countDown();
                });
                closing.start();
                Thread.sleep(Duration.ofMillis(50));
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

    @Test
    void pullStorageErrorIsReportedAndRetriedAfterPause() {
        final Queue delegate;
        final Queue queue;
        final List<Long> pulledAt;
        final List<Class<?>> errors;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            pulledAt = new CopyOnWriteArrayList<>();
            errors = new CopyOnWriteArrayList<>();
            handled = new CountDownLatch(1);
            queue = observingPulls(delegate, () -> {
                pulledAt.add(System.nanoTime());
                if (pulledAt.size() <= 2) {
                    throw new SmqStorageException("pull failed", new IOException("disk full"));
                }
            });
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, options, message -> handled.countDown());
            try (listener) {
                await(handled);
                listener.close();
            }
            assertEquals(
                    List.of(List.of(SmqStorageException.class, SmqStorageException.class), true, 0L, 0L),
                    List.of(
                            errors,
                            pulledAt.get(2) - pulledAt.get(0)
                                    >= Duration.ofMillis(400).toNanos(),
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "listener must pause and keep consuming after storage errors");
        }
    }

    @Test
    void throwingErrorObserverDoesNotPreventRetry() {
        final Queue queue;
        final AtomicInteger calls;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            calls = new AtomicInteger();
            handled = new CountDownLatch(1);
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    throw new UnsupportedOperationException("observer");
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
                listener.close();
            }
            assertEquals(
                    List.of(2, 0L, 0L),
                    List.of(calls.get(), queue.counts().ready(), queue.counts().leased()),
                    "failed message must be NACKed and retried when onError throws");
        }
    }

    @Test
    void throwingOutcomesObserverDoesNotStopWorker() {
        final Queue queue;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(2);
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    throw new UnsupportedOperationException("observer");
                }
            });
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = queue.listen(options, message -> handled.countDown());
            try (listener) {
                await(handled);
                listener.close();
            }
            assertEquals(
                    List.of(0L, 0L),
                    List.of(queue.counts().ready(), queue.counts().leased()),
                    "worker must settle every message when onOutcomes throws");
        }
    }

    @Test
    void throwingOutcomesObserverDoesNotStopLeaseExtension() {
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch extended;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean extendedTwice;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            extended = new CountDownLatch(2);
            calls = new AtomicInteger();
            options = options(Duration.ofSeconds(2), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    extended.countDown();
                    throw new UnsupportedOperationException("observer");
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                calls.incrementAndGet();
                return completion;
            });
            try (listener) {
                extendedTwice = awaitWithin(extended, Duration.ofSeconds(5));
                completion.complete(null);
                listener.close();
            }
            assertEquals(
                    List.of(true, 1, 0L, 0L),
                    List.of(
                            extendedTwice,
                            calls.get(),
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "lease extension must continue when onOutcomes throws");
        }
    }

    @Test
    void closedSmqEndsListener() throws InterruptedException {
        final Queue queue;
        final CompletableFuture<Thread> worker;
        final AtomicInteger pulls;
        final List<Class<?>> notifications;
        final ListenerOptions options;
        final QueueListener listener;
        final int pullsBeforeClose;
        final boolean ended;
        final int pullsAfterClose;
        try (Smq smq = Smq.inMemory().open()) {
            worker = new CompletableFuture<>();
            pulls = new AtomicInteger();
            notifications = new CopyOnWriteArrayList<>();
            queue = observingPulls(smq.declare("q", QueueOptions.defaults()), () -> {
                pulls.incrementAndGet();
                worker.complete(Thread.currentThread());
            });
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    notifications.add(outcomes.getClass());
                }

                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    notifications.add(error.getClass());
                }
            });
            listener = QueueListener.start(queue, options, message -> {});
            try (listener) {
                worker.join();
                smq.close();
                pullsBeforeClose = pulls.get();
                ended = worker.join().join(Duration.ofSeconds(5));
                pullsAfterClose = pulls.get() - pullsBeforeClose;
                listener.close();
            }
            assertEquals(
                    List.of(true, true, List.of()),
                    List.of(ended, pullsAfterClose < 5, notifications),
                    "worker must end without a notification, pulls after close: " + pullsAfterClose);
        }
    }

    @Test
    void asyncListenerExtendsLeaseWhileHandlerBlocks() {
        final Queue queue;
        final CountDownLatch extended;
        final CompletableFuture<Boolean> extendedWhileBlocked;
        final AtomicInteger calls;
        final ListenerOptions options;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            extended = new CountDownLatch(2);
            extendedWhileBlocked = new CompletableFuture<>();
            calls = new AtomicInteger();
            options = options(Duration.ofSeconds(2), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    if (outcomes.allOk()) {
                        extended.countDown();
                    }
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                calls.incrementAndGet();
                extendedWhileBlocked.complete(awaitWithin(extended, Duration.ofSeconds(5)));
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                extendedWhileBlocked.join();
                listener.close();
            }
            assertEquals(
                    List.of(true, 1, 0L, 0L),
                    List.of(
                            extendedWhileBlocked.join(),
                            calls.get(),
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "lease must be extended while the async handler blocks");
        }
    }

    @Test
    void closeFromCallbacksReturnsAndListenerEndsAfterInFlightWork() throws InterruptedException {
        final Queue queue;
        final CompletableFuture<QueueListener> self;
        final CompletableFuture<@Nullable Void> completion;
        final CompletableFuture<Thread> worker;
        final CompletableFuture<Thread> extender;
        final CountDownLatch handlerClosed;
        final CountDownLatch observerClosed;
        final ListenerOptions options;
        final QueueListener listener;
        final List<Boolean> ended;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            self = new CompletableFuture<>();
            completion = new CompletableFuture<>();
            worker = new CompletableFuture<>();
            extender = new CompletableFuture<>();
            handlerClosed = new CountDownLatch(1);
            observerClosed = new CountDownLatch(1);
            options = options(Duration.ofMillis(200), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    extender.complete(Thread.currentThread());
                    self.join().close();
                    observerClosed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                worker.complete(Thread.currentThread());
                self.join().close();
                handlerClosed.countDown();
                return completion;
            });
            try (listener) {
                self.complete(listener);
                await(handlerClosed);
                await(observerClosed);
                completion.complete(null);
                ended = List.of(
                        worker.join().join(Duration.ofSeconds(5)),
                        extender.join().join(Duration.ofSeconds(5)));
                listener.close();
            }
            assertEquals(List.of(true, true), ended, "worker and extension threads must end without another close");
        }
    }

    @Test
    void stopFromAsyncStageEndsListenerAfterSettlement() {
        final Queue queue;
        final CompletableFuture<QueueListener> self;
        final CompletableFuture<@Nullable Void> work;
        final CompletableFuture<@Nullable Void> stage;
        final CountDownLatch started;
        final QueueListener listener;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            self = new CompletableFuture<>();
            work = new CompletableFuture<>();
            stage = work.thenRun(() -> self.join().stop());
            started = new CountDownLatch(1);
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = queue.listenAsync(ListenerOptions.defaults(), message -> {
                started.countDown();
                return stage;
            });
            try (listener) {
                self.complete(listener);
                await(started);
                work.complete(null);
                listener.close();
            }
            assertEquals(
                    List.of(1L, 0L),
                    List.of(queue.counts().ready(), queue.counts().leased()),
                    "stop from the stage must settle the running message and take no more");
        }
    }

    @Test
    void outsideCloseAfterHandlerCloseWaitsForInFlightWork() {
        final Queue queue;
        final CompletableFuture<QueueListener> self;
        final CountDownLatch handlerClosed;
        final CountDownLatch release;
        final CountDownLatch closed;
        final QueueListener listener;
        final boolean handlerReturned;
        final boolean closedEarly;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            self = new CompletableFuture<>();
            handlerClosed = new CountDownLatch(1);
            release = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listen(ListenerOptions.defaults(), message -> {
                self.join().close();
                handlerClosed.countDown();
                await(release);
            });
            try (listener) {
                self.complete(listener);
                handlerReturned = awaitWithin(handlerClosed, Duration.ofSeconds(5));
                new Thread(() -> {
                            listener.close();
                            closed.countDown();
                        })
                        .start();
                closedEarly = awaitWithin(closed, Duration.ofMillis(100));
                release.countDown();
                await(closed);
                listener.close();
            }
            assertEquals(
                    List.of(true, false, 0L, 0L),
                    List.of(
                            handlerReturned,
                            closedEarly,
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "outside close must wait for work that is still in flight after a close from the handler");
        }
    }

    @Test
    void interruptFlagLeftBySynchronousHandlerDoesNotStopWorker() {
        assertAll(
                () -> verifyInterruptFlagLeftByHandler(
                        Smq.inMemory().open(),
                        (queue, handle) -> queue.listen(ListenerOptions.defaults(), message -> handle.run())),
                () -> verifyInterruptFlagLeftByHandler(
                        Smq.sqlite(dir.resolve("sync-interrupt.db")).open(),
                        (queue, handle) -> queue.listen(ListenerOptions.defaults(), message -> handle.run())));
    }

    @Test
    void interruptFlagLeftByChunkHandlerDoesNotStopWorker() {
        verifyInterruptFlagLeftByHandler(
                Smq.inMemory().open(),
                (queue, handle) -> queue.listenChunks(ListenerOptions.defaults(), chunk -> {
                    handle.run();
                    return chunk.ackAll();
                }));
    }

    @Test
    void interruptFlagLeftByAsyncHandlerDoesNotSettleBeforeCompletion() {
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch firstStarted;
        final CountDownLatch secondStarted;
        final List<Integer> deliveryCounts;
        final QueueListener listener;
        final QueueCounts beforeCompletion;
        final boolean handledNext;
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            firstStarted = new CountDownLatch(1);
            secondStarted = new CountDownLatch(1);
            deliveryCounts = new CopyOnWriteArrayList<>();
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            listener = queue.listenAsync(ListenerOptions.defaults(), message -> {
                deliveryCounts.add(message.deliveryCount());
                Thread.currentThread().interrupt();
                if (deliveryCounts.size() == 1) {
                    firstStarted.countDown();
                    return completion;
                }
                secondStarted.countDown();
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                try {
                    await(firstStarted);
                    awaitNot(secondStarted, Duration.ofMillis(100));
                    beforeCompletion = queue.counts();
                    completion.complete(null);
                    handledNext = awaitWithin(secondStarted, Duration.ofSeconds(5));
                } finally {
                    completion.complete(null);
                }
                listener.close();
            }
            assertEquals(
                    List.of(1L, 1L, true, List.of(1, 1), 0L, 0L),
                    List.of(
                            beforeCompletion.leased(),
                            beforeCompletion.ready(),
                            handledNext,
                            deliveryCounts,
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "async work must stay leased until completion, be ACKed once, and free the worker");
        }
    }

    @Test
    void interruptFlagLeftBySettlementObserverDoesNotStopAsyncWorker() {
        final Queue queue;
        final CountDownLatch handled;
        final List<Class<?>> errors;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean handledAll;
        try (Smq smq = Smq.sqlite(dir.resolve("async-observer-interrupt.db")).open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(3);
            errors = new CopyOnWriteArrayList<>();
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onOutcomes(final @NonNull Outcomes outcomes) {
                    Thread.currentThread().interrupt();
                }

                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                }
            });
            queue.publish(Collections.nCopies(3, OutgoingMessage.of(new byte[] {1})));
            listener = queue.listenAsync(options, message -> {
                handled.countDown();
                return CompletableFuture.completedFuture(null);
            });
            try (listener) {
                handledAll = awaitWithin(handled, Duration.ofSeconds(5));
                listener.close();
            }
            assertEquals(
                    List.of(true, List.of(), 0L, 0L),
                    List.of(
                            handledAll,
                            errors,
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "worker must handle every message when the settlement observer leaves the interrupt flag set");
        }
    }

    @Test
    void interruptWhileWaitingForStageIsReportedAndStopsWorker() throws InterruptedException {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
        final CountDownLatch started;
        final CompletableFuture<Thread> worker;
        final AtomicInteger calls;
        final List<Class<?>> errors;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean ended;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            completion = new CompletableFuture<>();
            started = new CountDownLatch(1);
            worker = new CompletableFuture<>();
            queue = observing(delegate, "pull", () -> worker.complete(Thread.currentThread()));
            calls = new AtomicInteger();
            errors = new CopyOnWriteArrayList<>();
            options = new ListenerOptions(1, 1, Duration.ofMinutes(1), Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.startAsync(queue, options, message -> {
                calls.incrementAndGet();
                started.countDown();
                return completion;
            });
            try (listener) {
                try {
                    await(started);
                    while (worker.join().getState() != Thread.State.WAITING) {
                        Thread.sleep(Duration.ofMillis(10L));
                    }
                    worker.join().interrupt();
                    ended = worker.join().join(Duration.ofSeconds(5));
                } finally {
                    completion.complete(null);
                }
                listener.close();
            }
            assertEquals(
                    List.of(true, 1, List.of(InterruptedException.class), 1L, 0L),
                    List.of(
                            ended,
                            calls.get(),
                            errors,
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "an interrupt while waiting must NACK the message without a delay, be reported, and end the worker");
        }
    }

    @Test
    void interruptFlagLeftByObserverDoesNotStopRetryAfterStorageError() {
        final Queue delegate;
        final Queue queue;
        final AtomicInteger pulls;
        final List<Class<?>> errors;
        final CountDownLatch handled;
        final ListenerOptions options;
        final QueueListener listener;
        final boolean handledAfterError;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            pulls = new AtomicInteger();
            errors = new CopyOnWriteArrayList<>();
            handled = new CountDownLatch(1);
            queue = observingPulls(delegate, () -> {
                if (pulls.incrementAndGet() == 1) {
                    throw new SmqStorageException("pull failed", new IOException("disk full"));
                }
            });
            options = options(Duration.ofSeconds(30), new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                    Thread.currentThread().interrupt();
                }
            });
            delegate.publish(OutgoingMessage.of(new byte[] {1}));
            listener = QueueListener.start(queue, options, message -> handled.countDown());
            try (listener) {
                handledAfterError = awaitWithin(handled, Duration.ofSeconds(5));
                listener.close();
            }
            assertEquals(
                    List.of(List.of(SmqStorageException.class), true, 0L, 0L),
                    List.of(
                            errors,
                            handledAfterError,
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "listener must keep consuming when the observer leaves the interrupt flag set");
        }
    }

    private static Queue observingPulls(final Queue delegate, final Runnable beforePull) {
        return observing(delegate, "pull", beforePull);
    }

    static Queue observing(final Queue delegate, final String operation, final Runnable before) {
        return (Queue) Proxy.newProxyInstance(
                Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                    if (operation.equals(method.getName())) {
                        before.run();
                    }
                    try {
                        return method.invoke(delegate, arguments);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static ListenerOptions options(final Duration lease, final ListenerObserver observer) {
        return new ListenerOptions(1, 1, Duration.ZERO, lease, observer);
    }

    private static void verifyInterruptFlagLeftByHandler(
            final Smq smq, final BiFunction<Queue, Runnable, QueueListener> start) {
        final Queue queue;
        final CountDownLatch handled;
        final AtomicInteger calls;
        final QueueListener listener;
        final boolean handledAll;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(5);
            calls = new AtomicInteger();
            queue.publish(Collections.nCopies(5, OutgoingMessage.of(new byte[] {1})));
            listener = start.apply(queue, () -> {
                calls.incrementAndGet();
                handled.countDown();
                Thread.currentThread().interrupt();
            });
            try (listener) {
                handledAll = awaitWithin(handled, Duration.ofSeconds(5));
                listener.close();
            }
            assertEquals(
                    List.of(true, 5, 0L, 0L),
                    List.of(
                            handledAll,
                            calls.get(),
                            queue.counts().ready(),
                            queue.counts().leased()),
                    "worker must handle every message when the handler leaves the interrupt flag set");
        }
    }

    private static void verifyAsyncConcurrency(final Smq smq) {
        final Queue queue;
        final CompletableFuture<@Nullable Void> firstCompletion;
        final CompletableFuture<@Nullable Void> secondCompletion;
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

    private static void verifyAsyncRetry(final Smq smq) {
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
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    failed.countDown();
                }
            });
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            listener = queue.listenAsync(options, message -> {
                if (calls.incrementAndGet() == 1) {
                    return CompletableFuture.failedFuture(new CompletionException(new IllegalStateException("retry")));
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

    private static void verifyAsyncClose(final Smq smq) {
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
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

    private static void verifyAsyncExtension(final Smq smq) {
        final Queue queue;
        final CompletableFuture<@Nullable Void> completion;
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

    private static void verifySynchronousRetry(final Smq smq) {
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
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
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

    private static void verifyMaxDeliveries(final Smq smq) throws InterruptedException {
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
                        public void onError(
                                final @NonNull String name,
                                final @NonNull List<MessageId> messages,
                                final @NonNull Throwable error) {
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

    private static void verifyChunkRetry(final Smq smq) {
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
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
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

    private static void verifyChunkStaleSettlement(final Smq smq) {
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
                    Thread.sleep(Duration.ofMillis(100L));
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

    private static void verifyChunkClose(final Smq smq) {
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

    private static void verifyConcurrencyLimit(final Smq smq) {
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

    private static void verifyChunkPartialSettlement(final Smq smq) {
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

    static void await(final CountDownLatch latch) {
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
            Thread.sleep(Duration.ofMillis(10L));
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
