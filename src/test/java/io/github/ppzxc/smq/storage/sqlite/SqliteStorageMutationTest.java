package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.evaluate;
import static io.github.ppzxc.smq.TypeCasts.proxyOf;
import static io.github.ppzxc.smq.TypeCasts.requireType;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.IncompatibleStorageException;
import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueDeclarationConflictException;
import io.github.ppzxc.smq.QueueInUseException;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.Result;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SqliteStorageMutationTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private static final Duration LEASE = Duration.ofSeconds(10L);

    private static final Logger STORAGE_LOGGER = Logger.getLogger(SqliteStorage.class.getName());

    @TempDir
    Path dir;

    @Test
    void storageLockPreservesCauseWhenProvided() {
        final IllegalStateException cause;
        cause = new IllegalStateException("held");
        Assertions.assertSame(
                cause,
                StorageLock.locked(Path.of("a.db"), Path.of("a.db.lock"), cause).getCause(),
                "StorageLockedException should retain non-null cause.");
    }

    @Test
    void storageLockOmitsCauseWhenNull() {
        Assertions.assertNull(
                StorageLock.locked(Path.of("a.db"), Path.of("a.db.lock"), null).getCause(),
                "StorageLockedException should omit cause when null.");
    }

    @Test
    void connectSetsZeroBusyTimeout() throws SQLException {
        final String busyTimeout;
        try (Connection c = SqliteStorage.connect(this.dir.resolve("bt.db"), Durability.PROCESS_CRASH);
                Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("PRAGMA busy_timeout")) {
            if (!rs.next()) {
                throw new AssertionError("Expected busy_timeout pragma row");
            }
            busyTimeout = rs.getString(1);
        }
        Assertions.assertEquals("0", busyTimeout, "SQLite connection busy_timeout should be zero.");
    }

    @Test
    void openRejectsNonSqliteFileAsIncompatibleStorage() throws IOException {
        final Path garbage;
        garbage = this.dir.resolve("garbage.db");
        Files.write(garbage, "not a sqlite file".getBytes(StandardCharsets.UTF_8));
        Assertions.assertThrows(
                IncompatibleStorageException.class,
                () -> SqliteStorage.open(garbage, Durability.PROCESS_CRASH),
                "Opening a non-SQLite file should fail with IncompatibleStorageException.");
    }

    @Test
    void openLogsWarningWhenCleanupConnectionCloseThrowsSqlException() {
        final List<LogRecord> warnings;
        final Path db;
        final Handler handler;
        warnings = new ArrayList<>();
        db = this.dir.resolve("cleanup-warn.db");
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        STORAGE_LOGGER.addHandler(handler);
        try {
            try {
                evaluate(SqliteStorage.open(
                        db,
                        Durability.PROCESS_CRASH,
                        Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                        failingInitAndCloseConnector(new SQLException("close fail"))));
            } catch (SmqStorageException expected) {
                evaluate(expected);
            }
            Assertions.assertEquals(
                    1, warnings.size(), "Cleanup close SQLException during open failure should log one warning.");
        } finally {
            STORAGE_LOGGER.removeHandler(handler);
        }
    }

    @Test
    void openReleasesStorageLockWhenCleanupConnectionCloseThrowsUnchecked() {
        final Path db;
        db = this.dir.resolve("cleanup-unchecked.db");
        try {
            evaluate(SqliteStorage.open(
                    db,
                    Durability.PROCESS_CRASH,
                    Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                    failingInitAndCloseConnector(new IllegalStateException("close boom"))));
        } catch (IllegalStateException expected) {
            evaluate(expected);
        }
        try (SqliteStorage reopened = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            Assertions.assertNotNull(
                    reopened, "Storage lock should be released when cleanup close throws an unchecked exception.");
        }
    }

    @Test
    void redeclaringQueueWithSameOptionsSucceeds() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("redeclare-same.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
            s.declare("q", QueueOptions.defaults());
            Assertions.assertTrue(s.exists("q"), "Redeclaring a queue with identical options should succeed.");
        }
    }

    @Test
    void redeclaringQueueWithDifferentOptionsThrowsConflict() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("redeclare-diff.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
            Assertions.assertThrows(
                    QueueDeclarationConflictException.class,
                    () -> s.declare("q", QueueOptions.defaults().singleActiveConsumer(true)),
                    "Redeclaring a queue with different options should fail.");
        }
    }

    @Test
    void deleteRejectsQueueReferencedAsDeadLetterQueue() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("dlq-in-use.db"), Durability.PROCESS_CRASH)) {
            s.declare("dead", QueueOptions.defaults());
            s.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            Assertions.assertThrows(
                    QueueInUseException.class,
                    () -> s.delete("dead"),
                    "Deleting a dead-letter queue still referenced by another queue should fail.");
        }
    }

    @Test
    void deleteRemovesMessagesOfDeletedQueueFromDatabase() {
        final long remaining;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("delete-msgs.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.publish(
                    "q",
                    List.of(
                            new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of()),
                            new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of())),
                    InstantSource.fixed(T0)));
            evaluate(s.delete("q"));
            remaining = s.inTransaction(c -> {
                try (Statement st = c.createStatement();
                        ResultSet rs = st.executeQuery("SELECT count(*) FROM message")) {
                    if (!rs.next()) {
                        throw new AssertionError("Expected count row");
                    }
                    return rs.getLong(1);
                }
            });
        }
        Assertions.assertEquals(0L, remaining, "Deleting a queue should delete all its messages from storage.");
    }

    @Test
    void pullOnEmptyQueueDoesNotOpenWriteTransaction() {
        final AtomicInteger begins;
        final int before;
        begins = new AtomicInteger();
        try (SqliteStorage s = SqliteStorage.open(
                this.dir.resolve("any-ready.db"),
                Durability.PROCESS_CRASH,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                beginCountingConnector(begins))) {
            s.declare("q", QueueOptions.defaults());
            before = begins.get();
            evaluate(s.pull("q", 1, LEASE, InstantSource.fixed(T0)));
            Assertions.assertEquals(
                    before, begins.get(), "Pulling from an empty queue should not open a write transaction.");
        }
    }

    @Test
    void pullOnMissingQueueThrowsQueueNotFound() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("missing-pull.db"), Durability.PROCESS_CRASH)) {
            Assertions.assertThrows(
                    QueueNotFoundException.class,
                    () -> s.pull("missing", 1, LEASE, InstantSource.fixed(T0)),
                    "Pulling from a missing queue should throw QueueNotFoundException.");
        }
    }

    @Test
    void supportsQueueWakeupsReturnsTrue() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("wakeups.db"), Durability.PROCESS_CRASH)) {
            Assertions.assertTrue(s.supportsQueueWakeups(), "SQLite storage should report queue wakeup support.");
        }
    }

    @Test
    void nonSingleActiveQueuePullsReadyMessageBehindDelayedMessage() {
        final PullResult pulled;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("non-sac.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.publish(
                    "q",
                    List.of(
                            new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of(), Duration.ofSeconds(10L)),
                            new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of())),
                    InstantSource.fixed(T0)));
            pulled = s.pull("q", 1, LEASE, InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                (byte) 2,
                pulled.messages().getFirst().payload().toByteArray()[0],
                "Non-SAC queue should pull a ready message behind an earlier delayed message.");
    }

    @Test
    void singleActiveQueueDelayBarrierBlocksReadyMessagesBehindDelayedMessage() {
        final List<MessageId> ids;
        final PullResult pulled;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("sac-barrier.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
            ids = s.publish(
                    "q",
                    List.of(
                            new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of()),
                            new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(10L)),
                            new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of())),
                    InstantSource.fixed(T0));
            pulled = s.pull("q", 10, LEASE, InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                List.of(ids.getFirst()),
                pulled.messages().stream().map(Message::id).toList(),
                "SAC delay barrier should stop ready messages behind a delayed message.");
    }

    @Test
    void singleActiveQueueDelayBarrierIgnoresDelayedMessagesInOtherQueues() {
        final List<MessageId> q1Ids;
        final PullResult pulled;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("sac-other-q.db"), Durability.PROCESS_CRASH)) {
            s.declare("q1", QueueOptions.defaults().singleActiveConsumer(true));
            s.declare("q2", QueueOptions.defaults().singleActiveConsumer(true));
            evaluate(s.publish(
                    "q2",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {9}), Map.of(), Duration.ofSeconds(10L))),
                    InstantSource.fixed(T0)));
            q1Ids = s.publish(
                    "q1",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())),
                    InstantSource.fixed(T0));
            pulled = s.pull("q1", 10, LEASE, InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                q1Ids,
                pulled.messages().stream().map(Message::id).toList(),
                "Delayed messages in another queue should not block the target SAC queue.");
    }

    @Test
    void pullSortsMessagesByIdEvenIfReturningOrderIsReversed() {
        final List<MessageId> ids;
        final PullResult pulled;
        try (SqliteStorage s = SqliteStorage.open(
                this.dir.resolve("reverse-returning.db"),
                Durability.PROCESS_CRASH,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                reversingReturningPullConnector())) {
            s.declare("q", QueueOptions.defaults());
            ids = s.publish(
                    "q",
                    List.of(
                            new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of()),
                            new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of())),
                    InstantSource.fixed(T0));
            pulled = s.pull("q", 2, LEASE, InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                ids,
                pulled.messages().stream().map(Message::id).toList(),
                "Pulled messages should be sorted by ascending id regardless of SQLite RETURNING row order.");
    }

    @Test
    void settleNackReturnsOkOutcome() {
        final List<Result> settled;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("nack-ok.db"), Durability.PROCESS_CRASH)) {
            final PullResult pulled;
            s.declare("q", QueueOptions.defaults());
            evaluate(s.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())),
                    InstantSource.fixed(T0)));
            pulled = s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            settled = s.settle(
                    Objects.requireNonNull(pulled.token()),
                    List.of(new Disposition(pulled.messages().getFirst().id(), Kind.NACK)),
                    InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                Outcome.OK, settled.getFirst().outcome(), "Settling an active lease with NACK should return OK.");
    }

    @Test
    void settleRejectReturnsOkOutcome() {
        final List<Result> settled;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("reject-ok.db"), Durability.PROCESS_CRASH)) {
            final PullResult pulled;
            s.declare("dead", QueueOptions.defaults());
            s.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            evaluate(s.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())),
                    InstantSource.fixed(T0)));
            pulled = s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            settled = s.settle(
                    Objects.requireNonNull(pulled.token()),
                    List.of(new Disposition(pulled.messages().getFirst().id(), Kind.REJECT)),
                    InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                Outcome.OK, settled.getFirst().outcome(), "Settling an active lease with REJECT should return OK.");
    }

    @Test
    void extendPersistsNewLeaseDeadlineSoMessageStaysLeased() {
        final PullResult afterOriginalLease;
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("extend-persist.db"), Durability.PROCESS_CRASH)) {
            final PullResult pulled;
            s.declare("q", QueueOptions.defaults());
            evaluate(s.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())),
                    InstantSource.fixed(T0)));
            pulled = s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            evaluate(s.extend(
                    Objects.requireNonNull(pulled.token()),
                    List.of(pulled.messages().getFirst().id()),
                    Duration.ofSeconds(10L),
                    InstantSource.fixed(T0.plusSeconds(5L))));
            afterOriginalLease = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        }
        Assertions.assertTrue(
                afterOriginalLease.messages().isEmpty(),
                "Extending a lease should persist the new deadline in SQLite.");
    }

    @Test
    void publishAndPullPreservesHeadersIncludingEmptyValue() {
        final Map<String, String> headers;
        final PullResult pulled;
        headers = Map.of("alpha", "beta", "empty", "");
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("headers.db"), Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), headers)),
                    InstantSource.fixed(T0)));
            pulled = s.pull("q", 1, LEASE, InstantSource.fixed(T0));
        }
        Assertions.assertEquals(
                headers,
                pulled.messages().getFirst().headers(),
                "Decoded message headers should preserve keys and empty string values.");
    }

    private static SqliteStorage.Connector failingInitAndCloseConnector(final Throwable closeFailure) {
        return (path, durability) -> proxyOf(Connection.class, (proxy, method, args) -> {
            if ("close".equals(method.getName())) {
                SqliteJdbcProxies.rethrow(closeFailure);
            }
            if ("createStatement".equals(method.getName())) {
                throw new SQLException("init fail");
            }
            return null;
        });
    }

    private static SqliteStorage.Connector beginCountingConnector(final AtomicInteger begins) {
        return (path, durability) -> beginCountingConnection(SqliteStorage.connect(path, durability), begins);
    }

    private static Connection beginCountingConnection(final Connection real, final AtomicInteger begins) {
        return proxyOf(Connection.class, (p, m, a) -> handleBeginCountingCall(real, m, a, begins));
    }

    private static @Nullable Object handleBeginCountingCall(
            final Connection real, final Method m, final @Nullable Object[] a, final AtomicInteger begins)
            throws SQLException {
        final Object result;
        final Statement st;
        result = invoke(m, real, a);
        if (!"createStatement".equals(m.getName()) || result == null) {
            return result;
        }
        st = requireType(result, Statement.class);
        return beginCountingStatement(st, begins);
    }

    private static Statement beginCountingStatement(final Statement statement, final AtomicInteger begins) {
        return proxyOf(Statement.class, (p, m, a) -> {
            if ("execute".equals(m.getName()) && a != null && a.length > 0 && "BEGIN IMMEDIATE".equals(a[0])) {
                begins.incrementAndGet();
            }
            return invoke(m, statement, a);
        });
    }

    private static SqliteStorage.Connector reversingReturningPullConnector() {
        return (path, durability) -> reversePrepareConnection(SqliteStorage.connect(path, durability));
    }

    private static Connection reversePrepareConnection(final Connection real) {
        return proxyOf(Connection.class, (p, m, a) -> handleReversePrepareCall(real, m, a));
    }

    private static @Nullable Object handleReversePrepareCall(
            final Connection real, final Method m, final @Nullable Object @Nullable ... a) throws SQLException {
        final Object result;
        final PreparedStatement ps;
        result = invoke(m, real, a);
        if (!"prepareStatement".equals(m.getName())
                || a == null
                || a.length == 0
                || !(a[0] instanceof String sql)
                || !sql.contains("RETURNING id, payload")) {
            return result;
        }
        ps = requireType(Objects.requireNonNull(result), PreparedStatement.class);
        return reverseResultSetStatement(ps);
    }

    private static PreparedStatement reverseResultSetStatement(final PreparedStatement statement) {
        return proxyOf(
                PreparedStatement.class,
                (p, m, a) ->
                        "executeQuery".equals(m.getName()) ? reverseResultSet(statement) : invoke(m, statement, a));
    }

    private static ResultSet reverseResultSet(final PreparedStatement statement) throws SQLException {
        final List<Object[]> rows;
        rows = new ArrayList<>();
        try (ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                rows.add(new Object[] {rs.getLong(1), rs.getBytes(2), rs.getBytes(3), rs.getInt(4), rs.getLong(5)});
            }
        }
        Collections.reverse(rows);
        return rowsResultSet(rows);
    }

    private static ResultSet rowsResultSet(final List<Object[]> rows) {
        final AtomicInteger index;
        index = new AtomicInteger(-1);
        return proxyOf(ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
            case "next" -> index.incrementAndGet() < rows.size();
            case "getLong", "getBytes", "getInt" -> rows.get(index.get())[(int) args[0] - 1];
            default -> null;
        });
    }

    private static @Nullable Object invoke(
            final Method method, final Object target, final @Nullable Object @Nullable ... args) throws SQLException {
        try {
            return method.invoke(target, args);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        } catch (InvocationTargetException e) {
            SqliteJdbcProxies.rethrow(Objects.requireNonNull(e.getCause()));
            return null;
        }
    }
}
