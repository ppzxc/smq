package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.QueueListenerTest.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.BiFunction;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerRejectTest {

    @TempDir
    Path dir;

    @Test
    void rejectedMessageGoesToTheDeadLetterQueueAtOnce() {
        final BiFunction<Queue, ListenerOptions, QueueListener> start;
        start = (queue, options) -> queue.listen(options, message -> {
            throw rejection();
        });
        assertAll(
                () -> verifyRejected(Smq.inMemory().open(), start),
                () -> verifyRejected(Smq.sqlite(dir.resolve("reject.db")).open(), start),
                () -> verifyRejected(
                        Smq.inMemory().open(),
                        (queue, options) -> queue.listen(options, message -> {
                            throw new RejectMessageException("no cause");
                        })),
                () -> verifyRejected(
                        Smq.inMemory().open(),
                        (queue, options) -> queue.listen(options, message -> {
                            throw new CompletionException(rejection());
                        })));
    }

    @Test
    void rejectedAsyncMessageGoesToTheDeadLetterQueueAtOnce() {
        final BiFunction<Queue, ListenerOptions, QueueListener> failingStage;
        failingStage =
                (queue, options) -> queue.listenAsync(options, message -> CompletableFuture.failedFuture(rejection()));
        assertAll(
                () -> verifyRejected(Smq.inMemory().open(), failingStage),
                () -> verifyRejected(Smq.sqlite(dir.resolve("reject-async.db")).open(), failingStage),
                () -> verifyRejected(
                        Smq.inMemory().open(),
                        (queue, options) -> queue.listenAsync(
                                options,
                                message -> CompletableFuture.failedFuture(new CompletionException(rejection())))),
                () -> verifyRejected(
                        Smq.inMemory().open(),
                        (queue, options) -> queue.listenAsync(options, message -> {
                            throw rejection();
                        })));
    }

    @Test
    void rejectedMessageIsRetriedLaterWithoutADeadLetterQueue() {
        final BiFunction<Queue, ListenerOptions, QueueListener> start;
        start = (queue, options) -> queue.listen(options, message -> {
            throw rejection();
        });
        assertAll(
                () -> verifyRetriedLater(Smq.inMemory().open(), start),
                () -> verifyRetriedLater(Smq.sqlite(dir.resolve("retry.db")).open(), start),
                () -> verifyRetriedLater(
                        Smq.inMemory().open(),
                        (queue, options) ->
                                queue.listenAsync(options, message -> CompletableFuture.failedFuture(rejection()))));
    }

    private static RejectMessageException rejection() {
        return new RejectMessageException("bad message", new IllegalArgumentException("parse"));
    }

    private static void verifyRejected(final Smq smq, final BiFunction<Queue, ListenerOptions, QueueListener> start) {
        final Queue deadLetterQueue;
        final Queue queue;
        try (smq) {
            deadLetterQueue = smq.declare("q.dlq", QueueOptions.defaults());
            queue = smq.declare("q", QueueOptions.defaults().deadLetterQueue("q.dlq"));
            assertEquals(
                    List.of(
                            List.of(RejectMessageException.class),
                            new QueueCounts(0L, 0L, 0L),
                            new QueueCounts(1L, 0L, 0L)),
                    List.of(errorsOfOneMessage(queue, 1, start), queue.counts(), deadLetterQueue.counts()),
                    "a rejected message must be reported and move to the dead letter queue without a retry");
        }
    }

    private static void verifyRetriedLater(
            final Smq smq, final BiFunction<Queue, ListenerOptions, QueueListener> start) {
        final Queue queue;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults());
            assertEquals(
                    List.of(
                            List.of(RejectMessageException.class, NoDeadLetterQueueException.class),
                            new QueueCounts(0L, 0L, 1L)),
                    List.of(errorsOfOneMessage(queue, 2, start), queue.counts()),
                    "a rejected message without a dead letter queue must wait for the retry delay, not for its lease");
        }
    }

    private static List<Class<?>> errorsOfOneMessage(
            final Queue queue, final int expected, final BiFunction<Queue, ListenerOptions, QueueListener> start) {
        final List<Class<?>> errors;
        final CountDownLatch reported;
        final ListenerOptions options;
        errors = new CopyOnWriteArrayList<>();
        reported = new CountDownLatch(expected);
        options = new ListenerOptions(1, 1, Duration.ofMinutes(1L), Duration.ofSeconds(30L), new ListenerObserver() {
            @Override
            public void onError(
                    final @NonNull String name,
                    final @NonNull List<MessageId> messages,
                    final @NonNull Throwable error) {
                errors.add(error.getClass());
                reported.countDown();
            }
        });
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        try (QueueListener listener = start.apply(queue, options)) {
            await(reported);
            listener.close();
        }
        return errors;
    }
}
