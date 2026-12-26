package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.NoDeadLetterQueueException;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.storage.DeadLetters;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.LeaseToken;
import io.github.ppzxc.smq.storage.Result;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class SqliteSettle {

    private SqliteSettle() {}

    static List<Result> apply(
            final Connection c,
            final QueueCounters.Tx tx,
            final LeaseToken token,
            final List<Disposition> items,
            final Instant now,
            final Set<String> destinations)
            throws SQLException {
        final List<Result> results;
        results = new ArrayList<>(items.size());
        try (PreparedStatement ack = c.prepareStatement("DELETE FROM message WHERE id = ? AND lease_token = ?");
                PreparedStatement ackFrom =
                        c.prepareStatement("DELETE FROM message WHERE id = ? AND lease_token = ? AND "
                                + SqliteQueues.OF_LIVE_QUEUE + " RETURNING queue_id");
                PreparedStatement find = c.prepareStatement("""
                        SELECT m.queue_id, q.name, q.dead_letter_queue_id, m.payload, m.headers, m.delivery_count, dlq.name
                        FROM message m JOIN queue q ON q.id = m.queue_id
                        LEFT JOIN queue dlq ON dlq.id = q.dead_letter_queue_id
                        WHERE m.id = ? AND m.lease_token = ? AND q.name >= '$'""");
                PreparedStatement insert = c.prepareStatement("""
                        INSERT INTO message(queue_id, payload, headers, delivery_count, published_at)
                        VALUES (?, ?, ?, 0, ?)""");
                PreparedStatement nack = c.prepareStatement("""
                        UPDATE message SET lease_token = NULL, lease_deadline = NULL, available_at = ?
                        WHERE id = ? AND lease_token = ? AND \
                        """ + SqliteQueues.OF_LIVE_QUEUE + " RETURNING queue_id")) {
            for (final Disposition d : items) {
                final int updated;
                updated = switch (d.kind()) {
                    case ACK -> settleAck(ackFrom, tx, token, d);
                    case NACK -> settleNack(nack, tx, token, d, now);
                    case REJECT -> reject(find, insert, ack, tx, token, d, now, destinations);
                };
                results.add(new Result(d.id(), updated == 1 ? Outcome.OK : Outcome.STALE));
            }
        }
        return results;
    }

    private static int settleAck(
            final PreparedStatement ack, final QueueCounters.Tx tx, final LeaseToken token, final Disposition d)
            throws SQLException {
        ack.setLong(1, d.id().value());
        ack.setLong(2, token.value());
        try (ResultSet rs = ack.executeQuery()) {
            if (!rs.next()) {
                return 0;
            }
            tx.leased(rs.getLong(1), -1);
            return 1;
        }
    }

    private static int settleNack(
            final PreparedStatement nack,
            final QueueCounters.Tx tx,
            final LeaseToken token,
            final Disposition d,
            final Instant now)
            throws SQLException {
        final Instant availableAt;
        availableAt = d.availableAt(now);
        SqliteStorage.setInstantOrNull(nack, 1, availableAt);
        nack.setLong(2, d.id().value());
        nack.setLong(3, token.value());
        try (ResultSet rs = nack.executeQuery()) {
            final long queueId;
            if (!rs.next()) {
                return 0;
            }
            queueId = rs.getLong(1);
            tx.leased(queueId, -1);
            if (availableAt == null) {
                tx.ready(queueId, 1);
            } else {
                tx.delayed(queueId, 1);
            }
            return 1;
        }
    }

    private static int reject(
            final PreparedStatement find,
            final PreparedStatement insert,
            final PreparedStatement delete,
            final QueueCounters.Tx tx,
            final LeaseToken token,
            final Disposition d,
            final Instant now,
            final Set<String> destinations)
            throws SQLException {
        final long sourceId;
        final String queueName;
        final String destination;
        final long dlqId;
        final byte[] payload;
        final Map<String, String> headers;
        final int deliveryCount;
        final int deleted;
        find.setLong(1, d.id().value());
        find.setLong(2, token.value());

        try (ResultSet rs = find.executeQuery()) {
            if (!rs.next()) {
                return 0;
            }
            sourceId = rs.getLong(1);
            queueName = rs.getString(2);
            dlqId = rs.getLong(3);
            if (rs.wasNull()) {
                throw new NoDeadLetterQueueException(queueName);
            }
            payload = rs.getBytes(4);
            headers = MessageHeaders.decode(rs.getBytes(5));
            deliveryCount = rs.getInt(6);
            destination = rs.getString(7);
        }
        insert.setLong(1, dlqId);
        insert.setBytes(2, payload);
        insert.setBytes(
                3,
                MessageHeaders.encode(DeadLetters.headers(
                        new DeadLetters.Origin(queueName, d.id(), headers, deliveryCount),
                        DeadLetters.Reason.REJECTED,
                        now)));
        insert.setLong(4, SqliteStorage.toNanos(now));
        insert.executeUpdate();
        delete.setLong(1, d.id().value());
        delete.setLong(2, token.value());
        deleted = delete.executeUpdate();
        if (deleted == 1) {
            destinations.add(destination);
            tx.leased(sourceId, -1);
            tx.ready(dlqId, 1);
        }
        return deleted;
    }
}
