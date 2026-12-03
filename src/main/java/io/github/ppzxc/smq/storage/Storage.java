package io.github.ppzxc.smq.storage;

import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

public interface Storage extends AutoCloseable {

    @SuppressWarnings("NullableProblems")
    void declare(String queue, QueueOptions options);

    @SuppressWarnings("NullableProblems")
    boolean exists(String queue);

    @SuppressWarnings("NullableProblems")
    boolean delete(String queue);

    @SuppressWarnings("NullableProblems")
    Optional<QueueOptions> options(String queue);

    @SuppressWarnings("NullableProblems")
    QueueCounts counts(String queue);

    @SuppressWarnings("NullableProblems")
    List<MessageId> publish(String queue, List<NewMessage> batch, InstantSource clock);

    @SuppressWarnings("NullableProblems")
    PullResult pull(String queue, int max, Duration lease, InstantSource clock);

    @SuppressWarnings("NullableProblems")
    default PullResult pull(
            final String queue, final int max, final Duration lease, final InstantSource clock, Duration wait)
            throws InterruptedException {
        return pull(queue, max, lease, clock);
    }

    default PullResult pull(
            final String queue,
            final int max,
            final Duration lease,
            final InstantSource clock,
            final Duration wait,
            final Consumer<Optional<String>> deadLetter)
            throws InterruptedException {
        final PullResult result;
        result = pull(queue, max, lease, clock, wait);
        if (result.deadLettersMoved()) {
            deadLetter.accept(Optional.empty());
        }
        return result;
    }

    default boolean supportsQueueWakeups() {
        return false;
    }

    @SuppressWarnings("NullableProblems")
    default Optional<Instant> nextReadyAt(String queue, InstantSource clock, Duration wait)
            throws InterruptedException {
        return Optional.empty();
    }

    @SuppressWarnings("NullableProblems")
    List<Result> settle(LeaseToken token, List<Disposition> items, InstantSource clock);

    default List<Result> settle(
            final LeaseToken token,
            final List<Disposition> items,
            final InstantSource clock,
            final Consumer<Optional<String>> deadLetter) {
        final List<Result> results;
        results = settle(token, items, clock);
        if (items.stream().anyMatch(item -> item.kind() == Disposition.Kind.REJECT)) {
            deadLetter.accept(Optional.empty());
        }
        return results;
    }

    @SuppressWarnings("NullableProblems")
    Extended extend(LeaseToken token, List<MessageId> ids, Duration d, InstantSource clock);

    @SuppressWarnings("NullableProblems")
    void snapshot(Path target);

    default Optional<ChangeHint> changeHint() {
        return Optional.empty();
    }

    @Override
    void close();
}
