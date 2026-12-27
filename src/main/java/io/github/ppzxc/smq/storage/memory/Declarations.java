package io.github.ppzxc.smq.storage.memory;

import io.github.ppzxc.smq.NoDeadLetterQueueException;
import io.github.ppzxc.smq.QueueDeclarationConflictException;
import io.github.ppzxc.smq.QueueFullException;
import io.github.ppzxc.smq.QueueInUseException;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.DeadLetters;
import io.github.ppzxc.smq.storage.Disposition;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

final class Declarations {

    private final Map<String, QueueOptions> optionsByQueue = new LinkedHashMap<>();

    boolean declare(final String queue, final QueueOptions options) {
        final QueueOptions existing;
        existing = optionsByQueue.get(queue);
        if (existing != null) {
            if (!existing.equals(options)) {
                throw new QueueDeclarationConflictException(queue, existing, options);
            }
            return false;
        }
        options.deadLetterQueue().ifPresent(this::require);
        optionsByQueue.put(queue, options);
        return true;
    }

    void alter(final String queue, final QueueOptions options) {
        if (require(queue).singleActiveConsumer() != options.singleActiveConsumer()) {
            throw new IllegalArgumentException("singleActiveConsumer cannot be changed: " + queue);
        }
        for (Optional<String> next = options.deadLetterQueue();
                next.isPresent();
                next = require(next.get()).deadLetterQueue()) {
            if (next.get().equals(queue)) {
                throw new IllegalArgumentException("dead letter queues must not form a cycle: " + queue);
            }
        }
        optionsByQueue.put(queue, options);
    }

    boolean delete(final String queue) {
        if (!optionsByQueue.containsKey(queue)) {
            return false;
        }
        for (final Map.Entry<String, QueueOptions> e : optionsByQueue.entrySet()) {
            if (e.getValue().deadLetterQueue().filter(queue::equals).isPresent()) {
                throw new QueueInUseException(queue, e.getKey());
            }
        }
        optionsByQueue.remove(queue);
        return true;
    }

    List<String> names() {
        return optionsByQueue.keySet().stream().sorted().toList();
    }

    Optional<QueueOptions> find(final String queue) {
        return Optional.ofNullable(optionsByQueue.get(queue));
    }

    String destination(final Disposition.Kind kind, final String queue, final Map<String, String> headers) {
        final String original;
        if (kind == Disposition.Kind.REJECT) {
            return require(queue).deadLetterQueue().orElseThrow(() -> new NoDeadLetterQueueException(queue));
        }
        original = DeadLetters.originalQueue(headers);
        require(original);
        return original;
    }

    void requireRoom(final String queue, final long messages) {
        final OptionalInt limit;
        limit = require(queue).maxMessages();
        if (limit.isPresent() && messages > limit.getAsInt()) {
            throw new QueueFullException(queue, limit.getAsInt());
        }
    }

    QueueOptions require(final String queue) {
        return find(queue).orElseThrow(() -> new QueueNotFoundException(queue));
    }
}
