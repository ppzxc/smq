package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.SmqStorageException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;

final class SqliteRemoval {

    static final int BATCH_MESSAGES = 250;

    static final String SELECT_LAST_MESSAGES = """
            SELECT id, lease_token IS NOT NULL, available_at IS NOT NULL, length(payload) + length(headers)
            FROM message WHERE queue_id = ? AND id <= ? ORDER BY id DESC LIMIT ?""";
    static final String DELETE_RANGE =
            "DELETE FROM message INDEXED BY message_ready WHERE queue_id = ? AND id BETWEEN ? AND ?";

    private static final System.Logger LOG = System.getLogger(SqliteRemoval.class.getName());

    private static final long BATCH_BYTES = 1024L * 1024L;

    private static final int CHECKPOINT_EVERY_BATCHES = 8;

    private SqliteRemoval() {}

    static void finishDeletions(final TransactionExecutor executor) {
        final List<Long> queueIds;
        queueIds = executor.read(c -> {
            final List<Long> found;
            found = new ArrayList<>();
            try (Statement s = c.createStatement();
                    ResultSet rs = s.executeQuery("SELECT id FROM queue WHERE name < '$'")) {
                while (rs.next()) {
                    found.add(rs.getLong(1));
                }
            }
            return found;
        });
        for (final long queueId : queueIds) {
            finishDeletion(executor, queueId);
        }
    }

    static void finishDeletion(final TransactionExecutor executor, final long queueId) {
        try {
            repeat(executor, () -> executor.execute(c -> deleteBatch(c, queueId)));
        } catch (SmqStorageException e) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "messages of a deleted queue remain in the file; the next open removes them",
                    e);
        }
    }

    static long repeat(final TransactionExecutor executor, final LongSupplier batch) {
        long removed;
        long batches;
        long last;
        boolean checkpointing;
        removed = 0;
        batches = 0;
        checkpointing = true;
        do {
            last = batch.getAsLong();
            removed += last;
            batches++;
            if (checkpointing && batches % CHECKPOINT_EVERY_BATCHES == 0) {
                checkpointing = executor.executeOutsideTransaction(SqliteRemoval::checkpoint);
            }
        } while (last > 0);
        return removed;
    }

    private static boolean checkpoint(final Connection c) {
        try (Statement s = c.createStatement()) {
            s.execute("PRAGMA wal_checkpoint(PASSIVE)");
            return true;
        } catch (SQLException e) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "sqlite checkpoint failed while removing messages; the check by WAL size will retry",
                    e);
            return false;
        }
    }

    private static long deleteBatch(final Connection c, final long queueId) throws SQLException {
        final long removed;
        removed = total(removeLast(c, queueId, Long.MAX_VALUE));
        if (removed > 0) {
            return removed;
        }
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM queue WHERE id = ?")) {
            ps.setLong(1, queueId);
            ps.executeUpdate();
        }
        return 0;
    }

    static long lastMessage(final Connection c, final String queue) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT (SELECT MAX(id) FROM message WHERE queue_id = queue.id) FROM queue WHERE name = ?")) {
            ps.setString(1, queue);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new QueueNotFoundException(queue);
                }
                return rs.getLong(1);
            }
        }
    }

    static long purgeBatch(final Connection c, final QueueCounters.Tx tx, final String queue, final long lastId)
            throws SQLException {
        final Long queueId;
        final QueueCounts removed;
        queueId = SqliteQueues.findQueue(c, queue);
        if (queueId == null) {
            return 0;
        }
        removed = removeLast(c, queueId, lastId);
        tx.ready(queueId, -removed.ready());
        tx.leased(queueId, -removed.leased());
        tx.delayed(queueId, -removed.delayed());
        return total(removed);
    }

    private static long total(final QueueCounts counts) {
        return counts.ready() + counts.leased() + counts.delayed();
    }

    private static QueueCounts removeLast(final Connection c, final long queueId, final long lastId)
            throws SQLException {
        long firstId;
        long ready;
        long leased;
        long delayed;
        long bytes;
        firstId = Long.MAX_VALUE;
        ready = 0;
        leased = 0;
        delayed = 0;
        bytes = 0;
        try (PreparedStatement ps = c.prepareStatement(SELECT_LAST_MESSAGES)) {
            ps.setLong(1, queueId);
            ps.setLong(2, lastId);
            ps.setInt(3, BATCH_MESSAGES);
            try (ResultSet rs = ps.executeQuery()) {
                while (bytes < BATCH_BYTES && rs.next()) {
                    firstId = rs.getLong(1);
                    if (rs.getBoolean(2)) {
                        leased++;
                    } else if (rs.getBoolean(3)) {
                        delayed++;
                    } else {
                        ready++;
                    }
                    bytes += rs.getLong(4);
                }
            }
        }
        try (PreparedStatement ps = c.prepareStatement(DELETE_RANGE)) {
            ps.setLong(1, queueId);
            ps.setLong(2, firstId);
            ps.setLong(3, lastId);
            ps.executeUpdate();
        }
        return new QueueCounts(ready, leased, delayed);
    }
}
