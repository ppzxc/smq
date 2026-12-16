package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.DeadLetters;
import io.github.ppzxc.smq.storage.PullResult;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class SqlitePull {

    private SqlitePull() {}

    static TransactionExecutor.ReadProbe anyReadyProbe(final String queue, final InstantSource clock) {
        return connection -> {
            final Instant now;
            long queueId;
            boolean queueExists;
            boolean singleActiveConsumer;
            now = clock.instant();
            queueId = 0;
            queueExists = false;
            singleActiveConsumer = false;
            try (PreparedStatement ps =
                    connection.prepareStatement("SELECT id, single_active_consumer FROM queue WHERE name = ?")) {
                ps.setString(1, queue);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        queueId = rs.getLong(1);
                        queueExists = true;
                        singleActiveConsumer = rs.getInt(2) != 0;
                    }
                }
            }
            if (queueExists && singleActiveConsumer && SqliteQueues.hasActiveLease(connection, queueId, now)) {
                return false;
            }
            try (PreparedStatement ps = connection.prepareStatement(SqliteStorage.ANY_READY)) {
                final long nowNanos;
                nowNanos = SqliteStorage.toNanos(now);
                ps.setString(1, queue);
                ps.setString(2, queue);
                ps.setLong(3, nowNanos);
                ps.setString(4, queue);
                ps.setLong(5, nowNanos);
                ps.setString(6, queue);
                try (ResultSet rs = ps.executeQuery()) {
                    return !rs.next() || rs.getInt(1) == 1 || rs.getInt(2) == 0;
                }
            }
        };
    }

    static Optional<Instant> nextReadyAt(
            final TransactionExecutor executor, final String queue, final InstantSource clock, final Duration wait)
            throws InterruptedException {
        try {
            return executor.readInterruptibly(
                    c -> {
                        final long now;
                        now = SqliteStorage.toNanos(clock.instant());
                        try (PreparedStatement ps = c.prepareStatement("""
                        WITH candidates AS (
                          SELECT
                            q.single_active_consumer AS serial,
                            CASE WHEN q.single_active_consumer AND q.max_deliveries IS NOT NULL THEN
                              (SELECT MIN(available_at) FROM message INDEXED BY message_delayed_exhausted
                               WHERE queue_id = q.id AND available_at > ?1 AND delivery_count > 0
                                 AND delivery_count >= q.max_deliveries)
                            END AS exhausted_delay,
                            (SELECT MIN(lease_deadline) FROM message
                             WHERE queue_id = q.id AND lease_deadline > ?1) AS first_lease,
                            (SELECT MAX(lease_deadline) FROM message
                             WHERE queue_id = q.id AND lease_deadline > ?1) AS last_lease,
                            CASE WHEN q.single_active_consumer THEN
                              (SELECT available_at FROM message INDEXED BY message_delayed_id
                               WHERE queue_id = q.id AND available_at IS NOT NULL ORDER BY id LIMIT 1)
                            ELSE
                              (SELECT MIN(available_at) FROM message
                               WHERE queue_id = q.id AND available_at > ?1)
                            END AS delay
                          FROM queue q WHERE q.name = ?2
                        )
                        SELECT CASE
                          WHEN serial AND last_lease IS NOT NULL THEN last_lease
                          ELSE (SELECT MIN(at) FROM (
                            SELECT first_lease AS at UNION ALL SELECT delay UNION ALL SELECT exhausted_delay
                          ))
                        END FROM candidates""")) {
                            ps.setLong(1, now);
                            ps.setString(2, queue);
                            try (ResultSet rs = ps.executeQuery()) {
                                final long value;
                                if (!rs.next()) {
                                    return Optional.empty();
                                }
                                value = rs.getLong(1);
                                return rs.wasNull() ? Optional.empty() : Optional.of(SqliteStorage.fromNanos(value));
                            }
                        }
                    },
                    Deadline.after(wait, Duration.ZERO));
        } catch (Deadline.Expired e) {
            return Optional.empty();
        }
    }

    static long nextLeaseToken(final Connection c) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs =
                        s.executeQuery("UPDATE meta SET value = value + 1 WHERE key = 'lease_seq' RETURNING value")) {
            if (!rs.next()) {
                throw new SQLException("lease sequence row missing");
            }
            return rs.getLong(1);
        }
    }

    static List<Message> leaseMessages(
            final Connection c,
            final long token,
            final Instant deadline,
            final long queueId,
            final int limit,
            final long barrier,
            final int max)
            throws SQLException {
        final List<Message> messages;
        messages = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("""
    UPDATE message SET lease_token = ?, lease_deadline = ?, delivery_count = delivery_count + 1
    WHERE id IN (""" + SqliteStorage.SELECT_PULLABLE + """
    )
    RETURNING id, payload, headers, delivery_count, published_at""")) {
            ps.setLong(1, token);
            ps.setLong(2, SqliteStorage.toNanos(deadline));
            ps.setLong(3, queueId);
            ps.setInt(4, limit);
            ps.setLong(5, barrier);
            ps.setInt(6, max);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    messages.add(new Message(
                            new MessageId(rs.getLong(1)),
                            Payload.copyOf(rs.getBytes(2)),
                            MessageHeaders.decode(rs.getBytes(3)),
                            rs.getInt(4),
                            SqliteStorage.fromNanos(rs.getLong(5))));
                }
            }
        }
        return messages;
    }

    record PullCounts(long ready, long total) {}

    static PullCounts countPullable(
            final Connection c, final long queueId, final int limit, final long barrier, final int max)
            throws SQLException {
        long ready;
        long total;
        ready = 0;
        total = 0;
        try (PreparedStatement peek = c.prepareStatement(SqliteStorage.SELECT_PULLABLE_STATE)) {
            peek.setLong(1, queueId);
            peek.setInt(2, limit);
            peek.setLong(3, barrier);
            peek.setInt(4, max);
            try (ResultSet rs = peek.executeQuery()) {
                while (rs.next()) {
                    total++;
                    if (rs.getInt(1) == 0) {
                        ready++;
                    }
                }
            }
        }
        return new PullCounts(ready, total);
    }

    static void promote(final Connection c, final QueueCounters.Tx tx, final long queueId, final long nowNanos)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(SqliteStorage.PROMOTE_EXPIRED_LEASES)) {
            ps.setLong(1, queueId);
            ps.setLong(2, nowNanos);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = c.prepareStatement(SqliteStorage.PROMOTE_DUE_DELAYS)) {
            final long promoted;
            ps.setLong(1, queueId);
            ps.setLong(2, nowNanos);
            promoted = ps.executeLargeUpdate();
            tx.delayed(queueId, -promoted);
            tx.ready(queueId, promoted);
        }
    }

    record MoveResult(boolean deadLettersRemain, boolean moved) {}

    static MoveResult moveExhausted(
            final Connection c,
            final QueueCounters.Tx tx,
            final String queue,
            final long queueId,
            final QueueOptions options,
            final int limit,
            final Instant now)
            throws SQLException {
        final long dlqId;
        final List<Exhausted> found;
        final boolean deadLettersRemain;
        final List<Exhausted> moving;
        dlqId = SqliteQueues.requireQueue(c, options.deadLetterQueue().orElseThrow());
        found = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(SqliteStorage.SELECT_EXHAUSTED)) {
            ps.setLong(1, queueId);
            ps.setInt(2, limit);
            ps.setInt(3, DeadLetters.MAX_MOVES_PER_PULL + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    found.add(new Exhausted(
                            rs.getLong(1),
                            ByteBuffer.wrap(rs.getBytes(2)),
                            MessageHeaders.decode(rs.getBytes(3)),
                            rs.getInt(4),
                            rs.getInt(5) != 0));
                }
            }
        }

        deadLettersRemain = found.size() > DeadLetters.MAX_MOVES_PER_PULL;
        moving = found.subList(0, Math.min(found.size(), DeadLetters.MAX_MOVES_PER_PULL));
        try (PreparedStatement insert = c.prepareStatement("""
                INSERT INTO message(queue_id, payload, headers, delivery_count, published_at)
                VALUES (?, ?, ?, 0, ?)""");
                PreparedStatement delete = c.prepareStatement("DELETE FROM message WHERE id = ?")) {
            for (final Exhausted e : moving) {
                insert.setLong(1, dlqId);
                insert.setBytes(2, e.payload().array());
                insert.setBytes(
                        3,
                        MessageHeaders.encode(DeadLetters.headers(
                                new DeadLetters.Origin(queue, new MessageId(e.id()), e.headers(), e.deliveryCount()),
                                DeadLetters.Reason.MAX_DELIVERIES,
                                now)));
                insert.setLong(4, SqliteStorage.toNanos(now));
                insert.executeUpdate();
                delete.setLong(1, e.id());
                delete.executeUpdate();

                if (e.leased()) {
                    tx.leased(queueId, -1);
                } else {
                    tx.ready(queueId, -1);
                }
                tx.ready(dlqId, 1);
            }
        }
        return new MoveResult(deadLettersRemain, !moving.isEmpty());
    }

    record Exhausted(long id, ByteBuffer payload, Map<String, String> headers, int deliveryCount, boolean leased) {}

    static long delayBarrier(final Connection c, final long queueId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(SqliteStorage.SELECT_DELAY_BARRIER)) {
            ps.setLong(1, queueId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    final long id;
                    id = rs.getLong(1);
                    if (!rs.wasNull()) {
                        return id - 1;
                    }
                }
            }
        }
        return Long.MAX_VALUE;
    }

    static PullResult emptyPullResult(final MoveResult moved) {
        return moved.deadLettersRemain()
                ? PullResult.emptyDeadLettersRemain(moved.moved())
                : PullResult.empty(moved.moved());
    }
}
