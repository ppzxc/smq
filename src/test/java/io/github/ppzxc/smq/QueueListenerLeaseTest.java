package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerLeaseTest {

    private static final Duration LEASE = Duration.ofMillis(200L);
    private static final Duration SEVERAL_LEASES = Duration.ofSeconds(1L);

    @TempDir
    Path dir;

    @Test
    void messageHandledForSeveralLeasesIsDeliveredOnce() {
        assertAll(
                () -> {
                    final MutableClock clock;
                    clock = new MutableClock(Instant.EPOCH);
                    verifyDeliveredOnce(Smq.inMemory().clock(clock).open(), clock);
                },
                () -> {
                    final MutableClock clock;
                    clock = new MutableClock(Instant.EPOCH);
                    verifyDeliveredOnce(
                            Smq.sqlite(dir.resolve("long.db")).clock(clock).open(), clock);
                });
    }

    @Test
    void observerRunsOnAPlatformThreadDuringALeaseExtension() {
        final Queue queue;
        final CompletableFuture<Boolean> observerIsVirtual;
        final ListenerObserver observer;
        observerIsVirtual = new CompletableFuture<Boolean>().completeOnTimeout(true, 5L, TimeUnit.SECONDS);
        observer = new ListenerObserver() {
            @Override
            public void onOutcomes(final @NonNull Outcomes outcomes) {
                observerIsVirtual.complete(Thread.currentThread().isVirtual());
            }
        };
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(1, observer), message -> observerIsVirtual.join())) {
                assertEquals(
                        false,
                        observerIsVirtual.join(),
                        "an observer must not hold a carrier thread that a commit may need");
                listener.close();
            }
        }
    }

    @Test
    void extensionStopsAfterTheLeaseIsLost() {
        assertEquals(
                1L,
                errorsWhileHandling(smq -> smq.delete("q")),
                "a deleted queue must be reported once, not at every extension");
    }

    @Test
    void extensionStopsAfterSmqCloses() {
        assertEquals(1L, errorsWhileHandling(Smq::close), "a closed Smq must be reported once, not at every extension");
    }

    @Test
    void extensionStopsBeforeSettlement() {
        final Queue queue;
        final CountDownLatch failed;
        final CompletableFuture<Boolean> extendedAfterAck;
        final ListenerObserver observer;
        failed = new CountDownLatch(1);
        extendedAfterAck = new CompletableFuture<>();
        observer = new ListenerObserver() {
            @Override
            public void onOutcomes(final @NonNull Outcomes outcomes) {
                if (outcomes.allOk()) {
                    extendedAfterAck.complete(awaitWithin(failed, SEVERAL_LEASES));
                } else {
                    failed.countDown();
                }
            }
        };
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(1, observer), message -> {})) {
                assertEquals(false, extendedAfterAck.join(), "a settled message must not be extended");
                listener.close();
            }
        }
    }

    private static long errorsWhileHandling(final Consumer<Smq> loseLease) {
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch lost;
        final CountDownLatch secondError;
        final CompletableFuture<Long> errors;
        final ListenerObserver observer;
        started = new CountDownLatch(1);
        lost = new CountDownLatch(1);
        secondError = new CountDownLatch(2);
        errors = new CompletableFuture<>();
        observer = new ListenerObserver() {
            @Override
            public void onError(
                    final @NonNull String name,
                    final @NonNull List<MessageId> messages,
                    final @NonNull Throwable error) {
                if (!messages.isEmpty()) {
                    secondError.countDown();
                }
            }
        };
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(1, observer), message -> {
                started.countDown();
                awaitWithin(lost, SEVERAL_LEASES);
                awaitWithin(secondError, SEVERAL_LEASES);
                errors.complete(2L - secondError.getCount());
            })) {
                QueueListenerTest.await(started);
                loseLease.accept(smq);
                lost.countDown();
                errors.join();
                listener.close();
            }
        }
        return errors.join();
    }

    private static void verifyDeliveredOnce(final Smq smq, final MutableClock clock) {
        final Queue queue;
        final AtomicInteger calls;
        final CountDownLatch extended;
        final CompletableFuture<Boolean> outlivedLeases;
        final ListenerObserver observer;
        calls = new AtomicInteger();
        extended = new CountDownLatch(5);
        outlivedLeases = new CompletableFuture<>();
        observer = new ListenerObserver() {
            @Override
            public void onOutcomes(final @NonNull Outcomes outcomes) {
                clock.advance(LEASE.multipliedBy(9L).dividedBy(10L));
                extended.countDown();
            }
        };
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(2, observer), message -> {
                calls.incrementAndGet();
                outlivedLeases.complete(awaitWithin(extended, Duration.ofSeconds(5L)));
            })) {
                outlivedLeases.join();
                listener.close();
            }
            assertEquals(
                    List.of(true, 1, new QueueCounts(0L, 0L, 0L)),
                    List.of(outlivedLeases.join(), calls.get(), queue.counts()),
                    "a message must stay with its handler for as long as the handler runs");
        }
    }

    private static boolean awaitWithin(final CountDownLatch latch, final Duration timeout) {
        try {
            return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static ListenerOptions options(final int concurrency, final ListenerObserver observer) {
        return new ListenerOptions(concurrency, 1, Duration.ofMinutes(1L), LEASE, observer);
    }
}
