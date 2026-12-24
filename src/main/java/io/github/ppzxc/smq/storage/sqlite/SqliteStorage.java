package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqException;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Extended;
import io.github.ppzxc.smq.storage.LeaseToken;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.Result;
import io.github.ppzxc.smq.storage.Storage;
import java.io.Serial;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ForkJoinTask;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;

public final class SqliteStorage implements Storage {

    private static final System.Logger LOG = System.getLogger(SqliteStorage.class.getName());

    public static final int APPLICATION_ID = SqliteSchema.APPLICATION_ID;

    public static final int SCHEMA_VERSION = 2;

    private static final String STORED_READY = "lease_deadline IS NULL AND available_at IS NULL";

    static final String PROMOTE_EXPIRED_LEASES =
            "UPDATE message SET lease_deadline = NULL WHERE queue_id = ? AND lease_deadline <= ?";
    static final String PROMOTE_DUE_DELAYS =
            "UPDATE message SET available_at = NULL WHERE queue_id = ? AND available_at <= ?";

    private static final String QUEUE_ID_BY_NAME = "(SELECT id FROM queue WHERE name = ?)";
    static final String ANY_READY = """
            SELECT EXISTS(SELECT 1 FROM message WHERE queue_id = %1$s AND %2$s)
                OR EXISTS(SELECT 1 FROM message WHERE queue_id = %1$s AND lease_deadline <= ?)
                OR EXISTS(SELECT 1 FROM message WHERE queue_id = %1$s AND available_at <= ?),
                EXISTS(SELECT 1 FROM queue WHERE name = ?)
            """.replace("%1$s", QUEUE_ID_BY_NAME).replace("%2$s", STORED_READY);

    private static final String STORED_READY_FROM_WHERE = " FROM message WHERE queue_id = ? AND " + STORED_READY;
    private static final String PULLABLE_FROM_WHERE =
            STORED_READY_FROM_WHERE + " AND delivery_count < ? AND id <= ? ORDER BY id LIMIT ?";

    static final String SELECT_DELAY_BARRIER =
            "SELECT MIN(id) FROM message INDEXED BY message_delayed_id WHERE queue_id = ? AND available_at IS NOT NULL";

    static final String SELECT_PULLABLE = "SELECT id" + PULLABLE_FROM_WHERE;
    static final String SELECT_PULLABLE_STATE = "SELECT lease_token IS NOT NULL" + PULLABLE_FROM_WHERE;

    static final String SELECT_EXHAUSTED = "SELECT id, payload, headers, delivery_count, lease_token IS NOT NULL"
            + STORED_READY_FROM_WHERE
            + " AND delivery_count > 0 AND delivery_count >= ? ORDER BY delivery_count, id LIMIT ?";

    private static final SqliteSchema SCHEMA = new SqliteSchema(SCHEMA_VERSION, Map.of(1, SqliteSchema::upgradeV1ToV2));

    private final TransactionExecutor executor;
    private final Duration lockWaitFloor;
    private final StorageLock storageLock;
    private final Path path;
    private final QueueCounters counters;
    private volatile boolean closed;

    private SqliteStorage(
            final Path path,
            final TransactionExecutor executor,
            final Duration lockWaitFloor,
            final StorageLock storageLock,
            final QueueCounters counters) {
        this.path = path;
        this.counters = counters;
        this.executor = executor;
        this.lockWaitFloor = lockWaitFloor;
        this.storageLock = storageLock;
    }

    public static SqliteStorage open(final Path path, final Durability durability) {
        return open(path, durability, Deadline.DEFAULT_LOCK_WAIT_FLOOR);
    }

    public static SqliteStorage open(final Path path, final Durability durability, final Duration lockWaitFloor) {
        return open(path, durability, lockWaitFloor, true);
    }

    public static SqliteStorage open(
            final Path path, final Durability durability, final Duration lockWaitFloor, final boolean autoVacuum) {
        return open(path, durability, lockWaitFloor, SqliteStorage::connect, autoVacuum);
    }

    static SqliteStorage open(
            final Path path, final Durability durability, final Duration lockWaitFloor, final Connector connector) {
        return open(path, durability, lockWaitFloor, connector, true);
    }

    private static SqliteStorage open(
            final Path path,
            final Durability durability,
            final Duration lockWaitFloor,
            final Connector connector,
            final boolean autoVacuum) {
        if (lockWaitFloor.isNegative()) {
            throw new IllegalArgumentException("lockWaitFloor must not be negative: " + lockWaitFloor);
        }
        try (Owned<StorageLock> storageLock = new Owned<>(StorageLock.acquire(path), StorageLock::close);
                Owned<Connection> connection = new Owned<>(
                        StatementCachingConnection.wrap(connector.connect(path, durability)),
                        SqliteStorage::closeQuietly)) {
            final TransactionExecutor executor;
            final QueueCounters counters;
            final SqliteStorage storage;
            SqliteSchema.configureNewDatabase(connection.get(), autoVacuum);
            executor = new TransactionExecutor(connection.get());
            executor.execute(c -> {
                final int version;
                version = SCHEMA.establish(c);
                SqliteSchema.ensureDelayedIdIndex(c);
                return version;
            });

            executor.executeOutsideTransaction(c -> {
                try (Statement s = c.createStatement()) {
                    TransactionExecutor.configureWal(s);
                    return Boolean.TRUE;
                }
            });
            counters = new QueueCounters();
            executor.execute(c -> {
                SqliteQueues.loadCounters(c, counters);
                return Boolean.TRUE;
            });
            storage = new SqliteStorage(path, executor, lockWaitFloor, storageLock.get(), counters);
            connection.release();
            storageLock.release();
            return storage;
        } catch (SQLException e) {
            rethrowSuppressed(e);
            throw openFailure(path, e);
        }
    }

    @FunctionalInterface
    interface Connector {
        Connection connect(Path path, Durability durability) throws SQLException;
    }

    private static void rethrowSuppressed(final Throwable failure) {
        for (final Throwable suppressed : failure.getSuppressed()) {
            if (suppressed instanceof RuntimeException || suppressed instanceof Error) {
                final ForkJoinTask<@Nullable Void> task;
                task = new RethrowTask();
                task.completeExceptionally(suppressed);
                task.join();
            }
        }
    }

    private static final class RethrowTask extends ForkJoinTask<@Nullable Void> {

        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        protected boolean exec() {
            return true;
        }

        @Override
        protected void setRawResult(final @Nullable Void value) {}

        @Override
        public @Nullable Void getRawResult() {
            return null;
        }
    }

    private static SmqException openFailure(final Path path, final SQLException e) {
        if (isNotADatabase(e)) {
            throw SCHEMA.notSmq("not a SQLite file");
        }
        if (isBusyCause(e)) {
            throw StorageLock.locked(path, StorageLock.lockPathOf(path), e);
        }
        return new SmqStorageException("cannot open " + path, e);
    }

    static Connection connect(final Path path, final Durability durability) throws SQLException {
        final SQLiteConfig config;
        config = new SQLiteConfig();
        config.setBusyTimeout(0);
        try (Owned<Connection> connection = new Owned<>(
                DriverManager.getConnection("jdbc:sqlite:" + path.toAbsolutePath(), config.toProperties()),
                SqliteStorage::closeQuietly)) {
            try (Statement s = connection.get().createStatement()) {

                try (ResultSet rs = s.executeQuery("PRAGMA locking_mode = EXCLUSIVE")) {
                    requireExclusive(rs.next() ? rs.getString(1) : null);
                }

                switch (durability) {
                    case POWER_LOSS -> s.execute("PRAGMA synchronous = FULL");
                    case PROCESS_CRASH -> s.execute("PRAGMA synchronous = NORMAL");
                }
            }
            return connection.release();
        }
    }

    static void requireExclusive(final @Nullable String mode) throws SQLException {
        if (!"exclusive".equalsIgnoreCase(mode)) {
            throw new SQLException("locking_mode=EXCLUSIVE was not applied: " + mode);
        }
    }

    private static boolean isBusyCause(final Throwable t) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException se && TransactionExecutor.isBusy(se)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isNotADatabase(final Throwable t) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLiteException se && se.getResultCode() == SQLiteErrorCode.SQLITE_NOTADB) {
                return true;
            }
        }
        return false;
    }

    <T> T inTransaction(final TransactionExecutor.TxBody<T> body) {
        return inTransaction(body, Deadline.NONE);
    }

    private <T> T inTransaction(final TransactionExecutor.TxBody<T> body, final Deadline deadline) {
        return executor.execute(body, deadline);
    }

    @FunctionalInterface
    private interface CountingBody<T> {
        T apply(Connection connection, QueueCounters.Tx tx) throws SQLException;
    }

    private <T> T inCountingTransaction(final CountingBody<T> body) {
        return inCountingTransaction(body, Deadline.NONE);
    }

    private <T> T inCountingTransaction(final CountingBody<T> body, final Deadline deadline) {
        final QueueCounters.Tx tx;
        tx = counters.begin();
        return executor.execute(c -> body.apply(c, tx), deadline, tx::apply);
    }

    private <T> T inCountingTransactionInterruptibly(final CountingBody<T> body, final Deadline deadline)
            throws InterruptedException {
        final QueueCounters.Tx tx;
        tx = counters.begin();
        return executor.executeInterruptibly(c -> body.apply(c, tx), deadline, tx::apply);
    }

    @Override
    public void declare(final String queue, final QueueOptions options) {
        inCountingTransaction((c, tx) -> {
            SqliteQueues.declare(c, queue, options, tx);
            return true;
        });
    }

    @Override
    public boolean delete(final String queue) {
        return inCountingTransaction((c, tx) -> SqliteQueues.delete(c, queue, tx));
    }

    @Override
    public boolean exists(final String queue) {
        return executor.read(c -> SqliteQueues.exists(c, queue));
    }

    @Override
    public Optional<QueueOptions> options(final String queue) {
        return executor.read(c -> SqliteQueues.options(c, queue));
    }

    @Override
    public QueueCounts counts(final String queue) {
        final QueueCounts counts;
        if (closed) {
            throw new IllegalStateException("storage is closed");
        }
        counts = counters.get(queue);
        if (counts == null) {
            throw new QueueNotFoundException(queue);
        }
        return counts;
    }

    @Override
    public List<MessageId> publish(final String queue, final List<OutgoingMessage> batch, final InstantSource clock) {
        return inCountingTransaction((c, tx) -> {
            final Instant now;
            final long queueId;
            final List<MessageId> ids;
            now = clock.instant();
            queueId = SqliteQueues.requireQueue(c, queue);
            ids = new ArrayList<>(batch.size());
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO message(queue_id, payload, headers, published_at, available_at) VALUES (?, ?, ?, ?, ?)",
                    Statement.RETURN_GENERATED_KEYS)) {
                for (final OutgoingMessage m : batch) {
                    final Instant availableAt;
                    ps.setLong(1, queueId);
                    ps.setBytes(2, m.payload().toByteArray());
                    ps.setBytes(3, MessageHeaders.encode(m.headers()));
                    ps.setLong(4, toNanos(now));
                    availableAt = m.delay().isZero() ? null : now.plus(m.delay());
                    setInstantOrNull(ps, 5, availableAt);
                    ps.executeUpdate();
                    if (availableAt == null) {
                        tx.ready(queueId, 1);
                    } else {
                        tx.delayed(queueId, 1);
                    }
                    try (ResultSet keys = ps.getGeneratedKeys()) {
                        keys.next();
                        ids.add(new MessageId(keys.getLong(1)));
                    }
                }
            }
            return ids;
        });
    }

    private boolean anyReady(final String queue, final InstantSource clock, final Deadline waitDeadline) {
        return executor.anyOrUncertain(SqlitePull.anyReadyProbe(queue, clock), waitDeadline);
    }

    private boolean anyReadyInterruptibly(final String queue, final InstantSource clock, final Deadline waitDeadline)
            throws InterruptedException {
        return executor.anyOrUncertainInterruptibly(SqlitePull.anyReadyProbe(queue, clock), waitDeadline);
    }

    @Override
    public PullResult pull(final String queue, final int max, final Duration lease, final InstantSource clock) {
        return pull(queue, max, lease, clock, Deadline.NONE, new HashSet<>());
    }

    @Override
    public PullResult pull(
            final String queue, final int max, final Duration lease, final InstantSource clock, final Duration wait)
            throws InterruptedException {
        return pull(queue, max, lease, clock, wait, _ -> {});
    }

    @Override
    public PullResult pull(
            final String queue,
            final int max,
            final Duration lease,
            final InstantSource clock,
            final Duration wait,
            final Consumer<Optional<String>> deadLetter)
            throws InterruptedException {
        try {
            final Set<String> destinations;
            final PullResult result;
            destinations = new HashSet<>();
            result = pullInterruptibly(queue, max, lease, clock, Deadline.after(wait, lockWaitFloor), destinations);
            destinations.forEach(name -> deadLetter.accept(Optional.of(name)));
            return result;
        } catch (Deadline.Expired e) {
            return PullResult.empty();
        }
    }

    private PullResult pull(
            final String queue,
            final int max,
            final Duration lease,
            final InstantSource clock,
            final Deadline waitDeadline,
            final Set<String> destinations) {
        if (!anyReady(queue, clock, waitDeadline)) {
            return PullResult.empty();
        }
        return inCountingTransaction(pullBody(queue, max, lease, clock, destinations), waitDeadline);
    }

    @Override
    public boolean supportsQueueWakeups() {
        return true;
    }

    @Override
    public Optional<Instant> nextReadyAt(final String queue, final InstantSource clock, final Duration wait)
            throws InterruptedException {
        return SqlitePull.nextReadyAt(executor, queue, clock, wait);
    }

    private PullResult pullInterruptibly(
            final String queue,
            final int max,
            final Duration lease,
            final InstantSource clock,
            final Deadline waitDeadline,
            final Set<String> destinations)
            throws InterruptedException {
        if (!anyReadyInterruptibly(queue, clock, waitDeadline)) {
            return PullResult.empty();
        }
        return inCountingTransactionInterruptibly(pullBody(queue, max, lease, clock, destinations), waitDeadline);
    }

    private static CountingBody<PullResult> pullBody(
            final String queue,
            final int max,
            final Duration lease,
            final InstantSource clock,
            final Set<String> destinations) {
        return (c, tx) -> {
            final Instant now;
            final long queueId;
            final QueueOptions options;
            final int limit;
            final SqlitePull.MoveResult moved;
            final long barrier;
            final SqlitePull.PullCounts counts;
            final long fromReady;
            final long picked;
            final long token;
            final Instant deadline;
            final List<Message> messages;
            now = clock.instant();
            queueId = SqliteQueues.requireQueue(c, queue);
            options = SqliteQueues.readOptions(c, queue);

            if (options.singleActiveConsumer() && SqliteQueues.hasActiveLease(c, queueId, now)) {
                return PullResult.empty();
            }
            SqlitePull.promote(c, tx, queueId, toNanos(now));
            limit = options.maxDeliveries().orElse(Integer.MAX_VALUE);
            moved = options.maxDeliveries().isPresent()
                    ? SqlitePull.moveExhausted(c, tx, queue, queueId, options, limit, now)
                    : new SqlitePull.MoveResult(false, false);
            if (moved.moved()) {
                destinations.add(options.deadLetterQueue().orElseThrow());
            }
            barrier = options.singleActiveConsumer() ? SqlitePull.delayBarrier(c, queueId) : Long.MAX_VALUE;

            counts = SqlitePull.countPullable(c, queueId, limit, barrier, max);
            fromReady = counts.ready();
            picked = counts.total();
            if (picked == 0) {
                return SqlitePull.emptyPullResult(moved);
            }
            tx.ready(queueId, -fromReady);
            tx.leased(queueId, fromReady);
            token = SqlitePull.nextLeaseToken(c);
            deadline = now.plus(lease);
            messages = SqlitePull.leaseMessages(c, token, deadline, queueId, limit, barrier, max);
            messages.sort(Comparator.comparing(Message::id));
            return PullResult.of(new LeaseToken(token), deadline, messages, moved.moved());
        };
    }

    @Override
    public List<Result> settle(final LeaseToken token, final List<Disposition> items, final InstantSource clock) {
        return settle(token, items, clock, _ -> {});
    }

    @Override
    public List<Result> settle(
            final LeaseToken token,
            final List<Disposition> items,
            final InstantSource clock,
            final Consumer<Optional<String>> deadLetter) {
        final Set<String> destinations;
        final List<Result> settled;
        destinations = new HashSet<>();
        settled = inCountingTransaction(
                (c, tx) -> SqliteSettle.apply(c, tx, token, items, clock.instant(), destinations));
        destinations.forEach(name -> deadLetter.accept(Optional.of(name)));
        return settled;
    }

    @Override
    public Extended extend(
            final LeaseToken token, final List<MessageId> ids, final Duration d, final InstantSource clock) {
        return inTransaction(c -> {
            final Instant now;
            final Instant deadline;
            final List<Result> results;
            now = clock.instant();
            deadline = now.plus(d);
            results = new ArrayList<>(ids.size());

            try (PreparedStatement ps = c.prepareStatement("""
                    UPDATE message SET lease_deadline = ?
                    WHERE id = ? AND lease_token = ?
                      AND (lease_deadline > ?
                           OR NOT EXISTS (SELECT 1 FROM queue q
                                          WHERE q.id = message.queue_id AND q.single_active_consumer = 1))""")) {
                for (final MessageId id : ids) {
                    ps.setLong(1, toNanos(deadline));
                    ps.setLong(2, id.value());
                    ps.setLong(3, token.value());
                    ps.setLong(4, toNanos(now));
                    results.add(new Result(id, ps.executeUpdate() == 1 ? Outcome.OK : Outcome.STALE));
                }
            }
            return new Extended(deadline, results);
        });
    }

    @Override
    public void snapshot(final Path target) {
        SqliteSnapshot.write(executor, path, target);
    }

    @Override
    public void close() {
        closed = true;
        try (storageLock) {
            executor.close();
        }
    }

    private static final class Owned<T> implements AutoCloseable {

        private final T resource;
        private final Consumer<T> closer;
        private boolean held;

        Owned(final T resource, final Consumer<T> closer) {
            this.resource = resource;
            this.closer = closer;
            this.held = true;
        }

        T get() {
            return this.resource;
        }

        T release() {
            this.held = false;
            return this.resource;
        }

        @Override
        public void close() {
            if (this.held) {
                this.closer.accept(this.resource);
            }
        }
    }

    private static void closeQuietly(final @Nullable Connection c) {
        if (c != null) {
            try {
                c.close();
            } catch (SQLException e) {
                LOG.log(System.Logger.Level.WARNING, "failed to close SQLite connection during cleanup", e);
            }
        }
    }

    static void setInstantOrNull(final PreparedStatement ps, final int index, final @Nullable Instant t)
            throws SQLException {
        if (t == null) {
            ps.setNull(index, Types.INTEGER);
        } else {
            ps.setLong(index, toNanos(t));
        }
    }

    static long toNanos(final Instant t) {
        return Math.addExact(Math.multiplyExact(t.getEpochSecond(), 1_000_000_000L), t.getNano());
    }

    static Instant fromNanos(final long nanos) {
        return Instant.ofEpochSecond(Math.floorDiv(nanos, 1_000_000_000L), Math.floorMod(nanos, 1_000_000_000L));
    }
}
