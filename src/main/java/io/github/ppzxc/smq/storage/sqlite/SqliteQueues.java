package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueDeclarationConflictException;
import io.github.ppzxc.smq.QueueInUseException;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import org.jspecify.annotations.Nullable;

final class SqliteQueues {

    static final String OF_LIVE_QUEUE =
            "EXISTS (SELECT 1 FROM queue q WHERE q.id = message.queue_id AND q.name >= '$')";

    static final String SELECT_ACTIVE_LEASE = "SELECT 1 FROM message INDEXED BY message_lease_deadline"
            + " WHERE queue_id = ? AND lease_deadline > ? LIMIT 1";

    private SqliteQueues() {}

    static void declare(final Connection c, final String queue, final QueueOptions options, final QueueCounters.Tx tx)
            throws SQLException {
        final QueueOptions existing;
        if (findQueue(c, queue) != null) {
            existing = readOptions(c, queue);
            if (!existing.equals(options)) {
                throw new QueueDeclarationConflictException(queue, existing, options);
            }
            return;
        }
        insertQueue(c, queue, options);
        tx.declared(queue, requireQueue(c, queue));
    }

    private static void insertQueue(final Connection c, final String queue, final QueueOptions options)
            throws SQLException {
        final Long dlqId;
        dlqId = deadLetterQueueId(c, options);
        try (PreparedStatement ps = c.prepareStatement("""
            INSERT INTO queue(name, max_deliveries, dead_letter_queue_id, single_active_consumer)
            VALUES (?, ?, ?, ?)""")) {
            ps.setString(1, queue);
            setLimits(ps, 2, options, dlqId);
            ps.setInt(4, options.singleActiveConsumer() ? 1 : 0);
            ps.executeUpdate();
        }
    }

    private static @Nullable Long deadLetterQueueId(final Connection c, final QueueOptions options)
            throws SQLException {
        return options.deadLetterQueue().isPresent()
                ? requireQueue(c, options.deadLetterQueue().get())
                : null;
    }

    private static void setLimits(
            final PreparedStatement ps, final int index, final QueueOptions options, final @Nullable Long dlqId)
            throws SQLException {
        if (options.maxDeliveries().isPresent()) {
            ps.setInt(index, options.maxDeliveries().getAsInt());
        } else {
            ps.setNull(index, Types.INTEGER);
        }
        if (dlqId != null) {
            ps.setLong(index + 1, dlqId);
        } else {
            ps.setNull(index + 1, Types.INTEGER);
        }
    }

    static void alter(final Connection c, final String queue, final QueueOptions options) throws SQLException {
        final long queueId;
        final Long dlqId;
        queueId = requireQueue(c, queue);
        if (readOptions(c, queue).singleActiveConsumer() != options.singleActiveConsumer()) {
            throw new IllegalArgumentException("singleActiveConsumer cannot be changed: " + queue);
        }
        dlqId = deadLetterQueueId(c, options);
        if (dlqId != null && deadLettersReach(c, dlqId, queueId)) {
            throw new IllegalArgumentException("dead letter queues must not form a cycle: " + queue);
        }
        try (PreparedStatement ps =
                c.prepareStatement("UPDATE queue SET max_deliveries = ?, dead_letter_queue_id = ? WHERE id = ?")) {
            setLimits(ps, 1, options, dlqId);
            ps.setLong(3, queueId);
            ps.executeUpdate();
        }
    }

    private static boolean deadLettersReach(final Connection c, final long from, final long target)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("""
                WITH RECURSIVE chain(id) AS (
                  VALUES (?)
                  UNION
                  SELECT q.dead_letter_queue_id FROM chain JOIN queue q ON q.id = chain.id
                  WHERE q.dead_letter_queue_id IS NOT NULL
                )
                SELECT 1 FROM chain WHERE id = ?""")) {
            ps.setLong(1, from);
            ps.setLong(2, target);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    static OptionalLong markDeleted(final Connection c, final String queue, final QueueCounters.Tx tx)
            throws SQLException {
        final Long queueId;
        queueId = findQueue(c, queue);
        if (queueId == null) {
            return OptionalLong.empty();
        }
        try (PreparedStatement ps =
                c.prepareStatement("SELECT name FROM queue WHERE dead_letter_queue_id = ? ORDER BY id LIMIT 1")) {
            ps.setLong(1, queueId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    throw new QueueInUseException(queue, rs.getString(1));
                }
            }
        }
        try (PreparedStatement ps =
                c.prepareStatement("UPDATE queue SET name = '#' || id, dead_letter_queue_id = NULL WHERE id = ?")) {
            ps.setLong(1, queueId);
            ps.executeUpdate();
        }
        tx.deleted(queue, queueId);
        return OptionalLong.of(queueId);
    }

    static boolean exists(final Connection c, final String queue) throws SQLException {
        return findQueue(c, queue) != null;
    }

    static List<String> names(final Connection c) throws SQLException {
        final List<String> names;
        names = new ArrayList<>();
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT name FROM queue WHERE name >= '$' ORDER BY name")) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        return List.copyOf(names);
    }

    static Optional<QueueOptions> options(final Connection c, final String queue) throws SQLException {
        return findQueue(c, queue) == null ? Optional.empty() : Optional.of(readOptions(c, queue));
    }

    static QueueOptions readOptions(final Connection c, final String queue) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("""
                SELECT q.max_deliveries, d.name, q.single_active_consumer
                FROM queue q LEFT JOIN queue d ON d.id = q.dead_letter_queue_id
                WHERE q.name = ?""")) {
            ps.setString(1, queue);
            try (ResultSet rs = ps.executeQuery()) {
                final int max;
                final OptionalInt maxDeliveries;
                if (!rs.next()) {
                    throw new QueueNotFoundException(queue);
                }
                max = rs.getInt(1);
                maxDeliveries = rs.wasNull() ? OptionalInt.empty() : OptionalInt.of(max);
                return new QueueOptions(maxDeliveries, Optional.ofNullable(rs.getString(2)), rs.getInt(3) != 0);
            }
        }
    }

    static boolean hasActiveLease(final Connection c, final long queueId, final Instant now) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(SELECT_ACTIVE_LEASE)) {
            ps.setLong(1, queueId);
            ps.setLong(2, SqliteStorage.toNanos(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    static @Nullable Long findQueue(final Connection c, final String queue) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT id FROM queue WHERE name = ?")) {
            ps.setString(1, queue);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : null;
            }
        }
    }

    static long requireQueue(final Connection c, final String queue) throws SQLException {
        final Long id;
        id = findQueue(c, queue);
        if (id == null) {
            throw new QueueNotFoundException(queue);
        }
        return id;
    }

    static void loadCounters(final Connection c, final QueueCounters counters) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("""
                        SELECT q.id, q.name,
                               COALESCE(m.ready, 0),
                               COALESCE(m.leased, 0),
                               COALESCE(m.delayed, 0)
                        FROM queue q
                        LEFT JOIN (
                            SELECT queue_id,
                                   SUM(lease_token IS NULL AND available_at IS NULL) AS ready,
                                   SUM(lease_token IS NOT NULL) AS leased,
                                   SUM(lease_token IS NULL AND available_at IS NOT NULL) AS delayed
                            FROM message
                            GROUP BY queue_id
                        ) m ON m.queue_id = q.id
                        WHERE q.name >= '$'""")) {
            while (rs.next()) {
                counters.register(
                        rs.getString(2), rs.getLong(1), new QueueCounts(rs.getLong(3), rs.getLong(4), rs.getLong(5)));
            }
        }
    }
}
