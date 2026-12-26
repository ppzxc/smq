package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.QueueCounts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.jspecify.annotations.Nullable;

final class QueueCounters {

    private final ConcurrentMap<String, Slot> byName = new ConcurrentHashMap<>();

    private final Map<Long, Slot> byId = new HashMap<>();

    private static final class Slot {
        volatile QueueCounts value;

        Slot(final QueueCounts value) {
            this.value = value;
        }
    }

    void register(final String name, final long queueId, final QueueCounts initial) {
        final Slot slot;
        slot = new Slot(initial);
        byName.put(name, slot);
        byId.put(queueId, slot);
    }

    private void unregister(final String name, final long queueId) {
        byName.remove(name);
        byId.remove(queueId);
    }

    @Nullable
    QueueCounts get(final String name) {
        final Slot slot;
        slot = byName.get(name);
        return slot == null ? null : slot.value;
    }

    long stored(final long queueId) {
        final Slot slot;
        final QueueCounts counts;
        slot = byId.get(queueId);
        if (slot == null) {
            return 0;
        }
        counts = slot.value;
        return counts.ready() + counts.leased() + counts.delayed();
    }

    Tx begin() {
        return new Tx();
    }

    final class Tx {
        private final Map<Long, long[]> deltas = new LinkedHashMap<>();
        private final List<Runnable> registrations = new ArrayList<>();

        void ready(final long queueId, final long n) {
            delta(queueId)[0] += n;
        }

        void leased(final long queueId, final long n) {
            delta(queueId)[1] += n;
        }

        void delayed(final long queueId, final long n) {
            delta(queueId)[2] += n;
        }

        void declared(final String name, final long queueId) {
            registrations.add(() -> register(name, queueId, new QueueCounts(0, 0, 0)));
        }

        void deleted(final String name, final long queueId) {
            registrations.add(() -> unregister(name, queueId));
        }

        private long[] delta(final long queueId) {
            return deltas.computeIfAbsent(queueId, k -> new long[3]);
        }

        void apply() {
            for (final Runnable r : registrations) {
                r.run();
            }
            for (final Map.Entry<Long, long[]> e : deltas.entrySet()) {
                final Slot slot;
                final long[] d;
                final QueueCounts v;
                slot = byId.get(e.getKey());
                if (slot == null) {

                    System.getLogger(QueueCounters.class.getName())
                            .log(System.Logger.Level.ERROR, "no counter registered for queue id " + e.getKey());
                    continue;
                }
                d = e.getValue();
                v = slot.value;
                slot.value = new QueueCounts(v.ready() + d[0], v.leased() + d[1], v.delayed() + d[2]);
            }
        }
    }
}
