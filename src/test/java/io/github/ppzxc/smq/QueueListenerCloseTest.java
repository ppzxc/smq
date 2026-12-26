package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.QueueListenerTest.await;
import static io.github.ppzxc.smq.QueueListenerTest.observing;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerCloseTest {

    private static final Duration SHORT = Duration.ofMillis(50L);
    private static final Duration LEASE = Duration.ofSeconds(30L);

    @Test
    void closeWithTimeoutReturnsTrueAfterTheRunningMessageIsSettled() {
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final CompletableFuture<Boolean> closed;
        started = new CountDownLatch(1);
        release = new CountDownLatch(1);
        closed = new CompletableFuture<>();
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(ListenerObserver.ignoring()), message -> {
                started.countDown();
                await(release);
            })) {
                await(started);
                new Thread(() -> {
                            Thread.currentThread().interrupt();
                            closed.complete(listener.close(Duration.ofSeconds(20L))
                                    && Thread.currentThread().isInterrupted());
                        })
                        .start();
                release.countDown();
                assertEquals(
                        List.of(true, new QueueCounts(0L, 0L, 0L)),
                        List.of(closed.join(), queue.counts()),
                        "close must wait although its caller is interrupted, and then restore the interrupt");
                listener.close();
            }
        }
    }

    @Test
    void closeTimeoutInterruptsAHandlerAndReturnsItsMessageAtOnce() {
        final Queue queue;
        final CountDownLatch started;
        final boolean ended;
        started = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(ListenerObserver.ignoring()), message -> {
                started.countDown();
                blockUntilInterrupted();
            })) {
                await(started);
                ended = listener.close(SHORT);
                listener.close();
            }
            assertEquals(
                    List.of(false, new QueueCounts(1L, 0L, 0L)),
                    List.of(ended, queue.counts()),
                    "an interrupted handler must give its message back without a retry delay");
        }
    }

    @Test
    void closeTimeoutInterruptsAnAsyncHandlerAndReturnsItsMessageAtOnce() {
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch interrupted;
        final CompletableFuture<Outcomes> settled;
        final ListenerOptions options;
        final boolean ended;
        started = new CountDownLatch(1);
        interrupted = new CountDownLatch(1);
        settled = new CompletableFuture<>();
        options = options(new ListenerObserver() {
            @Override
            public void onOutcomes(final @NonNull Outcomes outcomes) {
                settled.complete(outcomes);
            }
        });
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listenAsync(options, message -> {
                started.countDown();
                try {
                    blockUntilInterrupted();
                } finally {
                    interrupted.countDown();
                }
                return CompletableFuture.completedFuture(null);
            })) {
                await(started);
                ended = listener.close(SHORT);
                await(interrupted);
                listener.close();
            }
            assertEquals(
                    List.of(false, true, new QueueCounts(1L, 0L, 0L)),
                    List.of(ended, settled.join().allOk(), queue.counts()),
                    "the observer must still learn that the message went back to the queue");
        }
    }

    @Test
    void closeTimeoutReturnsAMessageWhoseStageNeverEnds() {
        final Queue queue;
        final CountDownLatch started;
        final boolean ended;
        started = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listenAsync(options(ListenerObserver.ignoring()), message -> {
                started.countDown();
                return new CompletableFuture<>();
            })) {
                await(started);
                ended = listener.close(SHORT);
                listener.close();
            }
            assertEquals(
                    List.of(false, new QueueCounts(1L, 0L, 0L)),
                    List.of(ended, queue.counts()),
                    "a stage that never ends must not keep its message");
        }
    }

    @Test
    void messageOfAStuckHandlerIsDeliveredAgainAfterItsLease() throws InterruptedException {
        final MutableClock clock;
        final Queue queue;
        final CountDownLatch started;
        final CountDownLatch release;
        final boolean ended;
        final Chunk early;
        final Chunk late;
        clock = new MutableClock(Instant.EPOCH);
        started = new CountDownLatch(1);
        release = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().clock(clock).open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(ListenerObserver.ignoring()), message -> {
                started.countDown();
                ignoreInterruptsUntil(release);
            })) {
                await(started);
                ended = listener.close(SHORT);
                early = queue.pull(1, Duration.ZERO);
                clock.advance(LEASE);
                late = queue.pull(1, Duration.ZERO);
                release.countDown();
                listener.close();
            } finally {
                release.countDown();
            }
            assertEquals(
                    List.of(false, 0, 1),
                    List.of(ended, early.messages().size(), late.messages().size()),
                    "a stuck handler must keep its message only until the lease ends");
        }
    }

    @Test
    void closeTimeoutOfAnIdleListenerIsNotAFailure() {
        final Queue queue;
        final CountDownLatch pulling;
        final boolean ended;
        final boolean endedLater;
        pulling = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().open();
                ListenerLogs logs = ListenerLogs.capture()) {
            queue = observing(smq.declare("q", QueueOptions.defaults()), "pull", pulling::countDown);
            try (QueueListener listener = QueueListener.start(queue, ListenerOptions.defaults(), message -> {})) {
                await(pulling);
                ended = listener.close(Duration.ZERO);
                endedLater = listener.close(Duration.ofSeconds(20L));
            }
            assertEquals(
                    List.of(false, true, List.of(), List.of()),
                    List.of(ended, endedLater, logs.warnings(), logs.errors()),
                    "a worker that close interrupts must end without a log");
        }
    }

    @Test
    void closeWithTimeoutInsideAHandlerOnlyStops() {
        final Queue queue;
        final CompletableFuture<QueueListener> self;
        final CompletableFuture<Boolean> ended;
        self = new CompletableFuture<>();
        ended = new CompletableFuture<>();
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            try (QueueListener listener = queue.listen(options(ListenerObserver.ignoring()), message -> {
                ended.complete(self.join().close(Duration.ofHours(1L)));
            })) {
                self.complete(listener);
                ended.join();
                listener.close();
            }
            assertEquals(
                    List.of(false, new QueueCounts(1L, 0L, 0L)),
                    List.of(ended.join(), queue.counts()),
                    "the running message must be settled and the next one must stay in the queue");
        }
    }

    @Test
    void invalidCloseTimeoutIsRejected() {
        try (Smq smq = Smq.inMemory().open();
                QueueListener listener =
                        smq.declare("q", QueueOptions.defaults()).listen(ListenerOptions.defaults(), message -> {})) {
            assertAll(
                    () -> assertThrows(
                            IllegalArgumentException.class,
                            () -> listener.close(Duration.ofNanos(-1L)),
                            "a negative timeout must be rejected"),
                    () -> assertThrows(
                            IllegalArgumentException.class,
                            () -> listener.close(nullOf(Duration.class)),
                            "a null timeout must be rejected"));
        }
    }

    private static ListenerOptions options(final ListenerObserver observer) {
        return new ListenerOptions(1, 1, Duration.ofMinutes(1L), LEASE, observer);
    }

    private static void blockUntilInterrupted() {
        try {
            new CountDownLatch(1).await();
        } catch (final InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void ignoreInterruptsUntil(final CountDownLatch release) {
        while (release.getCount() > 0L) {
            try {
                release.await();
            } catch (final InterruptedException e) {
                Thread.onSpinWait();
            }
        }
    }
}
