package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.QueueListenerTest.await;
import static io.github.ppzxc.smq.QueueListenerTest.observing;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;
import java.util.logging.LogRecord;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerFailureTest {

    private record Failure(String queue, List<MessageId> messages, Class<?> error) {}

    private static final class Failures implements ListenerObserver {

        private final List<Failure> seen = new CopyOnWriteArrayList<>();
        private final CountDownLatch first = new CountDownLatch(1);

        @Override
        public void onError(
                final @NonNull String queue, final @NonNull List<MessageId> messages, final @NonNull Throwable error) {
            seen.add(new Failure(queue, messages, error.getClass()));
            first.countDown();
        }
    }

    @Test
    void failedMessageIsLoggedByDefault() {
        assertAll(
                () -> verifyFailedMessageIsLogged(ListenerOptions.defaults()),
                () -> verifyFailedMessageIsLogged(new ListenerOptions(1, 1, Duration.ofMinutes(1L))));
    }

    @Test
    void observerReceivesQueueAndMessagesOfAFailure() {
        final Failures failures;
        final Queue queue;
        final List<MessageId> ids;
        failures = new Failures();
        try (Smq smq = Smq.inMemory().open()) {
            queue = smq.declare("orders", QueueOptions.defaults());
            ids = queue.publish(List.of(OutgoingMessage.of(new byte[] {1}), OutgoingMessage.of(new byte[] {2})));
            try (QueueListener listener = queue.listenChunks(options(2, failures), chunk -> {
                throw new UnsupportedOperationException("handler");
            })) {
                await(failures.first);
                listener.close();
            }
            assertEquals(
                    List.of(new Failure("orders", ids, UnsupportedOperationException.class)),
                    failures.seen,
                    "the observer must learn which messages of which queue failed");
        }
    }

    @Test
    void settlementThatFailsBecauseSmqClosedIsReportedWithItsMessage() {
        final Failures failures;
        final Queue queue;
        final MessageId id;
        final CountDownLatch started;
        final CountDownLatch release;
        failures = new Failures();
        started = new CountDownLatch(1);
        release = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().open();
                ListenerLogs logs = ListenerLogs.capture()) {
            queue = smq.declare("orders", QueueOptions.defaults());
            id = queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options(1, failures), message -> {
                started.countDown();
                await(release);
            })) {
                await(started);
                smq.close();
                release.countDown();
                await(failures.first);
                listener.close();
            }
            assertEquals(
                    List.of(List.of(new Failure("orders", List.of(id), IllegalStateException.class)), List.of()),
                    List.of(failures.seen, logs.errors()),
                    "a message that could not be settled must be reported, but a closed Smq is a normal end");
        }
    }

    @Test
    void closedSmqEndsTheListenerWithoutALog() {
        final Queue queue;
        final CountDownLatch pulled;
        pulled = new CountDownLatch(1);
        try (Smq smq = Smq.inMemory().open();
                ListenerLogs logs = ListenerLogs.capture()) {
            queue = observing(smq.declare("orders", QueueOptions.defaults()), "pull", pulled::countDown);
            try (QueueListener listener = QueueListener.start(queue, ListenerOptions.defaults(), message -> {})) {
                await(pulled);
                smq.close();
                listener.close();
            }
            assertEquals(
                    List.of(List.of(), List.of()),
                    List.of(logs.warnings(), logs.errors()),
                    "closing Smq is a normal way to end a listener");
        }
    }

    @Test
    void workerThatEndsUnexpectedlyIsLoggedWhateverTheObserverIs() {
        assertAll(
                () -> verifyWorkerEnd(QueueNotFoundException.class, smq -> smq.delete("orders")),
                () -> verifyWorkerEnd(IllegalStateException.class, smq -> {
                    throw new IllegalStateException("pull");
                }),
                () -> verifyWorkerEnd(UnsupportedOperationException.class, smq -> {
                    throw new UnsupportedOperationException("pull");
                }),
                () -> verifyWorkerEnd(StackOverflowError.class, smq -> {
                    throw new StackOverflowError("pull");
                }),
                () -> verifyWorkerEnd(
                        InterruptedException.class,
                        smq -> Thread.currentThread().interrupt()));
    }

    @Test
    void pullFailureThatEndsTheWorkerIsReportedWithoutMessages() {
        final Failures failures;
        final Queue queue;
        failures = new Failures();
        try (Smq smq = Smq.inMemory().open()) {
            queue = observing(smq.declare("orders", QueueOptions.defaults()), "pull", () -> smq.delete("orders"));
            try (QueueListener listener = QueueListener.start(queue, options(1, failures), message -> {})) {
                await(failures.first);
                listener.close();
            }
            assertEquals(
                    List.of(new Failure("orders", List.of(), QueueNotFoundException.class)),
                    failures.seen,
                    "a failed pull concerns no message");
        }
    }

    private static void verifyFailedMessageIsLogged(final ListenerOptions options) {
        final Queue queue;
        final MessageId id;
        final CompletableFuture<QueueListener> self;
        final CountDownLatch stopped;
        final IllegalArgumentException failure;
        final LogRecord warning;
        self = new CompletableFuture<>();
        stopped = new CountDownLatch(1);
        failure = new IllegalArgumentException("handler");
        try (Smq smq = Smq.inMemory().open();
                ListenerLogs logs = ListenerLogs.capture()) {
            queue = smq.declare("orders", QueueOptions.defaults());
            id = queue.publish(OutgoingMessage.of(new byte[] {1}));
            try (QueueListener listener = queue.listen(options, message -> {
                self.join().stop();
                stopped.countDown();
                throw failure;
            })) {
                self.complete(listener);
                await(stopped);
                listener.close();
            }
            warning = logs.warnings().getFirst();
            assertEquals(
                    List.of(1, true, true, failure, List.of()),
                    List.of(
                            logs.warnings().size(),
                            warning.getMessage().contains("queue=orders"),
                            warning.getMessage().contains("messages=[" + id.value() + "]"),
                            warning.getThrown(),
                            logs.errors()),
                    "a failed message must be logged once with its queue, its id, and the failure");
        }
    }

    private static void verifyWorkerEnd(final Class<?> expected, final Consumer<Smq> beforePull) {
        final Queue queue;
        final LogRecord error;
        try (Smq smq = Smq.inMemory().open();
                ListenerLogs logs = ListenerLogs.capture()) {
            queue = observing(smq.declare("orders", QueueOptions.defaults()), "pull", () -> beforePull.accept(smq));
            try (QueueListener listener =
                    QueueListener.start(queue, options(1, ListenerObserver.ignoring()), message -> {})) {
                logs.awaitError();
                listener.close();
            }
            error = logs.errors().getFirst();
            assertEquals(
                    List.of(1, true, expected),
                    List.of(
                            logs.errors().size(),
                            error.getMessage().contains("queue=orders"),
                            error.getThrown().getClass()),
                    "a worker that ends without being asked to must leave one error log");
        }
    }

    private static ListenerOptions options(final int chunkSize, final ListenerObserver observer) {
        return new ListenerOptions(1, chunkSize, Duration.ofMinutes(1L), Duration.ofSeconds(30L), observer);
    }
}
