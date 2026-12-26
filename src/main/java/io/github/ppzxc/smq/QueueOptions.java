package io.github.ppzxc.smq;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

public record QueueOptions(
        OptionalInt maxDeliveries,
        Optional<String> deadLetterQueue,
        boolean singleActiveConsumer,
        OptionalInt maxMessages) {

    public QueueOptions {
        Objects.requireNonNull(maxDeliveries, "maxDeliveries");
        Objects.requireNonNull(deadLetterQueue, "deadLetterQueue");
        Objects.requireNonNull(maxMessages, "maxMessages");
        if (maxDeliveries.isPresent() && maxDeliveries.getAsInt() < 1) {
            throw new IllegalArgumentException("maxDeliveries must be >= 1: " + maxDeliveries.getAsInt());
        }
        deadLetterQueue.ifPresent(Validation::queueName);
        if (maxDeliveries.isPresent() && deadLetterQueue.isEmpty()) {
            throw new IllegalArgumentException("maxDeliveries requires a dead letter queue");
        }
        if (maxMessages.isPresent() && maxMessages.getAsInt() < 1) {
            throw new IllegalArgumentException("maxMessages must be >= 1: " + maxMessages.getAsInt());
        }
    }

    public QueueOptions(
            final OptionalInt maxDeliveries,
            final Optional<String> deadLetterQueue,
            final boolean singleActiveConsumer) {
        this(maxDeliveries, deadLetterQueue, singleActiveConsumer, OptionalInt.empty());
    }

    public static QueueOptions defaults() {
        return new QueueOptions(OptionalInt.empty(), Optional.empty(), false);
    }

    public QueueOptions maxDeliveries(final int limit, final String dlq) {
        return new QueueOptions(
                OptionalInt.of(limit), Optional.of(Validation.queueName(dlq)), singleActiveConsumer, maxMessages);
    }

    public QueueOptions deadLetterQueue(final String dlq) {
        return new QueueOptions(
                maxDeliveries, Optional.of(Validation.queueName(dlq)), singleActiveConsumer, maxMessages);
    }

    public QueueOptions singleActiveConsumer(final boolean enabled) {
        return new QueueOptions(maxDeliveries, deadLetterQueue, enabled, maxMessages);
    }

    public QueueOptions maxMessages(final int limit) {
        return new QueueOptions(maxDeliveries, deadLetterQueue, singleActiveConsumer, OptionalInt.of(limit));
    }
}
