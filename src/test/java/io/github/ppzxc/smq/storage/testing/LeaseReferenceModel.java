package io.github.ppzxc.smq.storage.testing;

import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.QueueCounts;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

public final class LeaseReferenceModel {

    private final List<MessageId> ready = new ArrayList<>();

    private final Map<MessageId, Lease> leased = new LinkedHashMap<>();

    private long generation;

    public void publish(final List<MessageId> ids) {
        this.ready.addAll(ids);
    }

    public ExpectedPull pull(final Instant now, final Duration lease) {
        final MessageId id;
        final long leaseGeneration;
        for (final MessageId expiredId : this.leased.entrySet().stream()
                .filter(e -> !e.getValue().deadline().isAfter(now))
                .map(Entry::getKey)
                .toList()) {
            this.leased.remove(expiredId);
            this.ready.add(expiredId);
        }
        this.ready.sort(MessageId::compareTo);
        if (this.ready.isEmpty()) {
            return new ExpectedPull(List.of(), -1L);
        }
        id = this.ready.removeFirst();
        this.generation++;
        leaseGeneration = this.generation;
        this.leased.put(id, new Lease(leaseGeneration, now.plus(lease)));
        return new ExpectedPull(List.of(id), leaseGeneration);
    }

    public Outcome settle(final MessageId id, final long leaseGeneration) {
        final Lease lease;
        lease = this.leased.get(id);
        if (lease != null && lease.generation() == leaseGeneration) {
            this.leased.remove(id);
            return Outcome.OK;
        } else {
            return Outcome.STALE;
        }
    }

    public QueueCounts counts() {
        return new QueueCounts(this.ready.size(), this.leased.size(), 0L);
    }

    public static final class ExpectedPull {

        private final List<MessageId> messages;
        private final long generation;

        public ExpectedPull(final List<MessageId> messages, final long generation) {
            this.messages = List.copyOf(messages);
            this.generation = generation;
        }

        public List<MessageId> messages() {
            return List.copyOf(this.messages);
        }

        public long generation() {
            return this.generation;
        }
    }

    public record Lease(long generation, Instant deadline) {}
}
