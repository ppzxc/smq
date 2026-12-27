package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerRetryDelayTest {

    @TempDir
    Path dir;

    @Test
    void poisonMessageDoesNotStopOtherMessagesWithDefaultOptions() {
        assertAll(
                () -> verifyPoisonMessage(Smq.inMemory().open()),
                () -> verifyPoisonMessage(Smq.sqlite(dir.resolve("poison.db")).open()));
    }

    @Test
    void retryDelayDoublesWithEachDeliveryUpToItsMaximum() {
        final ListenerOptions options;
        options = ListenerOptions.defaults();
        assertAll(
                () -> verifyRetryDelay(options, 1, Duration.ofSeconds(1L)),
                () -> verifyRetryDelay(options, 2, Duration.ofSeconds(2L)),
                () -> verifyRetryDelay(options, 3, Duration.ofSeconds(4L)),
                () -> verifyRetryDelay(options, 9, Duration.ofSeconds(256L)),
                () -> verifyRetryDelay(options, 10, Duration.ofMinutes(5L)),
                () -> verifyRetryDelay(options, 70, Duration.ofMinutes(5L)));
    }

    @Test
    void longRetryDelayDoesNotOverflow() throws InterruptedException {
        verifyRetryDelay(
                new ListenerOptions(
                        1,
                        1,
                        Duration.ofDays(1L),
                        Validation.MAX_DELAY_OR_LEASE,
                        Duration.ofSeconds(30L),
                        ListenerObserver.ignoring()),
                70,
                Validation.MAX_DELAY_OR_LEASE);
    }

    @Test
    void retryDelayWithoutMaximumStaysFixed() throws InterruptedException {
        verifyRetryDelay(new ListenerOptions(1, 1, Duration.ofSeconds(3L)), 5, Duration.ofSeconds(3L));
    }

    @Test
    void zeroRetryDelayStaysZero() throws InterruptedException {
        assertEquals(
                1,
                readyAfterFailedDelivery(
                        new ListenerOptions(
                                1,
                                1,
                                Duration.ZERO,
                                Duration.ofMinutes(5L),
                                Duration.ofSeconds(30L),
                                ListenerObserver.ignoring()),
                        70,
                        Duration.ZERO),
                "zero retry delay must make the failed message ready at once");
    }

    @Test
    void lastDeliveryIsNotDelayedBecauseNoRetryFollows() throws InterruptedException {
        assertEquals(
                List.of(0, 1, 1),
                List.of(
                        deadLettersAfterFailedDelivery(
                                1, QueueOptions.defaults().singleActiveConsumer(true)),
                        deadLettersAfterFailedDelivery(
                                2, QueueOptions.defaults().singleActiveConsumer(true)),
                        deadLettersAfterFailedDelivery(2, QueueOptions.defaults())),
                "a message that used its last delivery must reach the dead letter queue at the next pull");
    }

    private static int deadLettersAfterFailedDelivery(final int delivery, final QueueOptions options)
            throws InterruptedException {
        final MutableClock clock;
        final Queue deadLetters;
        final Queue queue;
        clock = new MutableClock(Instant.EPOCH);
        try (Smq smq = Smq.inMemory().clock(clock).open()) {
            deadLetters = smq.declare("dead", QueueOptions.defaults());
            queue = smq.declare("q", options.maxDeliveries(2, "dead"));
            failDelivery(queue, ListenerOptions.defaults(), delivery);
            queue.pull(1, Duration.ZERO);
            return deadLetters.pull(1, Duration.ZERO).messages().size();
        }
    }

    private static void verifyPoisonMessage(final Smq smq) throws InterruptedException {
        final Queue queue;
        final CountDownLatch handled;
        final QueueListener listener;
        final boolean handledOthers;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            handled = new CountDownLatch(3);
            queue.publish(OutgoingMessage.of(new byte[] {0}));
            queue.publish(Collections.nCopies(3, OutgoingMessage.of(new byte[] {1})));
            listener = queue.listen(ListenerOptions.defaults(), message -> {
                if (message.payload().toByteArray()[0] == 0) {
                    throw new IllegalStateException("poison");
                }
                handled.countDown();
            });
            try (listener) {
                handledOthers = handled.await(5L, TimeUnit.SECONDS);
                listener.close();
            }
            assertTrue(handledOthers, "messages behind a poison message must be handled");
        }
    }

    private static void verifyRetryDelay(final ListenerOptions options, final int delivery, final Duration expected)
            throws InterruptedException {
        assertEquals(
                List.of(0, 1),
                List.of(
                        readyAfterFailedDelivery(options, delivery, expected.minusMillis(1L)),
                        readyAfterFailedDelivery(options, delivery, expected)),
                () -> "delivery " + delivery + " must be retried after " + expected);
    }

    private static int readyAfterFailedDelivery(
            final ListenerOptions options, final int delivery, final Duration elapsed) throws InterruptedException {
        final MutableClock clock;
        final Queue queue;
        clock = new MutableClock(Instant.EPOCH);
        try (Smq smq = Smq.inMemory().clock(clock).open()) {
            queue = smq.declare("q", QueueOptions.defaults());
            failDelivery(queue, options, delivery);
            clock.advance(elapsed);
            return queue.pull(1, Duration.ZERO).messages().size();
        }
    }

    private static void failDelivery(final Queue queue, final ListenerOptions options, final int delivery)
            throws InterruptedException {
        final CompletableFuture<QueueListener> self;
        final CountDownLatch stopped;
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        for (int i = 1; i < delivery; i++) {
            queue.settle(queue.pull(1, Duration.ZERO).nackAll(Duration.ZERO));
        }
        self = new CompletableFuture<>();
        stopped = new CountDownLatch(1);
        try (QueueListener listener = queue.listen(options, message -> {
            self.join().stop();
            stopped.countDown();
            throw new IllegalStateException("retry");
        })) {
            self.complete(listener);
            stopped.await();
        }
    }
}
