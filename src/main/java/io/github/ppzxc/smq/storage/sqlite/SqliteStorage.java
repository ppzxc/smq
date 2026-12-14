package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.NoDeadLetterQueueException;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueDeclarationConflictException;
import io.github.ppzxc.smq.QueueInUseException;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqException;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.storage.DeadLetters;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Extended;
import io.github.ppzxc.smq.storage.LeaseToken;
import io.github.ppzxc.smq.storage.NewMessage;
import io.github.ppzxc.smq.storage.NewMessageAccess;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.Result;
import io.github.ppzxc.smq.storage.Storage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serial;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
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

    @FunctionalInterface
    interface Connector {
        Connection connect(Path path, Durability durability) throws SQLException;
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
                loadCounters(c, counters);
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

    private static void rethrowSuppressed(final Throwable failure) {
        for (final Throwable suppressed : failure.getSuppressed()) {
            if (suppressed instanceof RuntimeException || suppressed instanceof Error) {
                final ForkJoinTask<Void> task;
                task = new RethrowTask();
                task.completeExceptionally(suppressed);
                task.join();
            }
        }
    }

    private static final class RethrowTask extends ForkJoinTask<Void> {

        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        protected boolean exec() {
            return true;
        }

        @Override
        public void setRawResult(final Void value) {}

        @Override
        public Void getRawResult() {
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

    private static void loadCounters(final Connection c, final QueueCounters counters) throws SQLException {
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
                        ) m ON m.queue_id = q.id""")) {
            while (rs.next()) {
                counters.register(
                        rs.getString(2), rs.getLong(1), new QueueCounts(rs.getLong(3), rs.getLong(4), rs.getLong(5)));
            }
        }
    }

    @Override
    public void declare(final String queue, final QueueOptions options) {
        inCountingTransaction((c, tx) -> {
            if (findQueue(c, queue) != null) {
                final QueueOptions existing;
                existing = readOptions(c, queue);
                if (!existing.equals(options)) {
                    throw new QueueDeclarationConflictException(queue, existing, options);
                }
                return true;
            }
            insertQueue(c, queue, options);
            tx.declared(queue, requireQueue(c, queue));
            return true;
        });
    }

    private static void insertQueue(final Connection c, final String queue, final QueueOptions options)
            throws SQLException {
        Long dlqId;
        dlqId = null;
        if (options.deadLetterQueue().isPresent()) {
            dlqId = requireQueue(c, options.deadLetterQueue().get());
        }
        try (PreparedStatement ps = c.prepareStatement("""
            INSERT INTO queue(name, max_deliveries, dead_letter_queue_id, single_active_consumer)
            VALUES (?, ?, ?, ?)""")) {
            ps.setString(1, queue);
            if (options.maxDeliveries().isPresent()) {
                ps.setInt(2, options.maxDeliveries().getAsInt());
            } else {
                ps.setNull(2, java.sql.Types.INTEGER);
            }
            if (dlqId != null) {
                ps.setLong(3, dlqId);
            } else {
                ps.setNull(3, java.sql.Types.INTEGER);
            }
            ps.setInt(4, options.singleActiveConsumer() ? 1 : 0);
            ps.executeUpdate();
        }
    }

    @Override
    public boolean delete(final String queue) {
        return inCountingTransaction((c, tx) -> {
            final Long queueId;
            queueId = findQueue(c, queue);
            if (queueId == null) {
                return false;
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
            try (PreparedStatement ps = c.prepareStatement("DELETE FROM message WHERE queue_id = ?")) {
                ps.setLong(1, queueId);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement("DELETE FROM queue WHERE id = ?")) {
                ps.setLong(1, queueId);
                ps.executeUpdate();
            }
            tx.deleted(queue, queueId);
            return true;
        });
    }

    @Override
    public boolean exists(final String queue) {
        return executor.read(c -> findQueue(c, queue) != null);
    }

    @Override
    public Optional<QueueOptions> options(final String queue) {
        return executor.read(c -> findQueue(c, queue) == null ? Optional.empty() : Optional.of(readOptions(c, queue)));
    }

    private static QueueOptions readOptions(final Connection c, final String queue) throws SQLException {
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

    static final String SELECT_ACTIVE_LEASE = "SELECT 1 FROM message INDEXED BY message_lease_deadline"
            + " WHERE queue_id = ? AND lease_deadline > ? LIMIT 1";

    private static boolean hasActiveLease(final Connection c, final long queueId, final Instant now)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(SELECT_ACTIVE_LEASE)) {
            ps.setLong(1, queueId);
            ps.setLong(2, toNanos(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static @Nullable Long findQueue(final Connection c, final String queue) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT id FROM queue WHERE name = ?")) {
            ps.setString(1, queue);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : null;
            }
        }
    }

    private static long requireQueue(final Connection c, final String queue) throws SQLException {
        final Long id;
        id = findQueue(c, queue);
        if (id == null) {
            throw new QueueNotFoundException(queue);
        }
        return id;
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
    public List<MessageId> publish(final String queue, final List<NewMessage> batch, final InstantSource clock) {
        return inCountingTransaction((c, tx) -> {
            final Instant now;
            final long queueId;
            final List<MessageId> ids;
            now = clock.instant();
            queueId = requireQueue(c, queue);
            ids = new ArrayList<>(batch.size());
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO message(queue_id, payload, headers, published_at, available_at) VALUES (?, ?, ?, ?, ?)",
                    Statement.RETURN_GENERATED_KEYS)) {
                for (final NewMessage m : batch) {
                    final Instant availableAt;
                    ps.setLong(1, queueId);
                    NewMessageAccess.bindPayload(m, ps, 2);
                    ps.setBytes(3, encodeHeaders(m.headers()));
                    ps.setLong(4, toNanos(now));
                    availableAt = m.availableAt(now);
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
        return executor.anyOrUncertain(anyReadyProbe(queue, clock), waitDeadline);
    }

    private boolean anyReadyInterruptibly(final String queue, final InstantSource clock, final Deadline waitDeadline)
            throws InterruptedException {
        return executor.anyOrUncertainInterruptibly(anyReadyProbe(queue, clock), waitDeadline);
    }

    private TransactionExecutor.ReadProbe anyReadyProbe(final String queue, final InstantSource clock) {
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
            if (queueExists && singleActiveConsumer && hasActiveLease(connection, queueId, now)) {
                return false;
            }
            try (PreparedStatement ps = connection.prepareStatement(ANY_READY)) {
                final long nowNanos;
                nowNanos = toNanos(now);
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

    @Override
    public boolean supportsQueueWakeups() {
        return true;
    }

    @Override
    public Optional<Instant> nextReadyAt(final String queue, final InstantSource clock, final Duration wait)
            throws InterruptedException {
        try {
            return executor.readInterruptibly(
                    c -> {
                        final long now;
                        now = toNanos(clock.instant());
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
                                return rs.wasNull() ? Optional.empty() : Optional.of(fromNanos(value));
                            }
                        }
                    },
                    Deadline.after(wait, Duration.ZERO));
        } catch (Deadline.Expired e) {
            return Optional.empty();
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

    private CountingBody<PullResult> pullBody(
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
            final MoveResult moved;
            final long barrier;
            final PullCounts counts;
            final long fromReady;
            final long picked;
            final long token;
            final Instant deadline;
            final List<Message> messages;
            now = clock.instant();
            queueId = requireQueue(c, queue);
            options = readOptions(c, queue);

            if (options.singleActiveConsumer() && hasActiveLease(c, queueId, now)) {
                return PullResult.empty();
            }
            promote(c, tx, queueId, toNanos(now));
            limit = options.maxDeliveries().orElse(Integer.MAX_VALUE);
            moved = options.maxDeliveries().isPresent()
                    ? moveExhausted(c, tx, queue, queueId, options, limit, now)
                    : new MoveResult(false, false);
            if (moved.moved()) {
                destinations.add(options.deadLetterQueue().orElseThrow());
            }
            barrier = options.singleActiveConsumer() ? delayBarrier(c, queueId) : Long.MAX_VALUE;

            counts = countPullable(c, queueId, limit, barrier, max);
            fromReady = counts.ready();
            picked = counts.total();
            if (picked == 0) {
                return emptyPullResult(moved);
            }
            tx.ready(queueId, -fromReady);
            tx.leased(queueId, fromReady);
            token = nextLeaseToken(c);
            deadline = now.plus(lease);
            messages = leaseMessages(c, token, deadline, queueId, limit, barrier, max);
            messages.sort(Comparator.comparing(Message::id));
            return PullResult.of(new LeaseToken(token), deadline, messages, moved.moved());
        };
    }

    private static PullResult emptyPullResult(final MoveResult moved) {
        return moved.remain() ? PullResult.emptyDeadLettersRemain(moved.moved()) : PullResult.empty(moved.moved());
    }

    private static long nextLeaseToken(final Connection c) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs =
                        s.executeQuery("UPDATE meta SET value = value + 1 WHERE key = 'lease_seq' RETURNING value")) {
            if (!rs.next()) {
                throw new SQLException("lease sequence row missing");
            }
            return rs.getLong(1);
        }
    }

    private static List<Message> leaseMessages(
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
    WHERE id IN (""" + SELECT_PULLABLE + """
    )
    RETURNING id, payload, headers, delivery_count, published_at""")) {
            ps.setLong(1, token);
            ps.setLong(2, toNanos(deadline));
            ps.setLong(3, queueId);
            ps.setInt(4, limit);
            ps.setLong(5, barrier);
            ps.setInt(6, max);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    messages.add(new Message(
                            new MessageId(rs.getLong(1)),
                            rs.getBytes(2),
                            decodeHeaders(rs.getBytes(3)),
                            rs.getInt(4),
                            fromNanos(rs.getLong(5))));
                }
            }
        }
        return messages;
    }

    private record PullCounts(long ready, long total) {}

    private static PullCounts countPullable(
            final Connection c, final long queueId, final int limit, final long barrier, final int max)
            throws SQLException {
        long ready;
        long total;
        ready = 0;
        total = 0;
        try (PreparedStatement peek = c.prepareStatement(SELECT_PULLABLE_STATE)) {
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

    private static void promote(final Connection c, final QueueCounters.Tx tx, final long queueId, final long nowNanos)
            throws SQLException {

        try (PreparedStatement ps = c.prepareStatement(PROMOTE_EXPIRED_LEASES)) {
            ps.setLong(1, queueId);
            ps.setLong(2, nowNanos);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = c.prepareStatement(PROMOTE_DUE_DELAYS)) {
            final long promoted;
            ps.setLong(1, queueId);
            ps.setLong(2, nowNanos);
            promoted = ps.executeLargeUpdate();
            tx.delayed(queueId, -promoted);
            tx.ready(queueId, promoted);
        }
    }

    private static MoveResult moveExhausted(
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
        dlqId = requireQueue(c, options.deadLetterQueue().orElseThrow());
        found = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(SELECT_EXHAUSTED)) {
            ps.setLong(1, queueId);
            ps.setInt(2, limit);
            ps.setInt(3, DeadLetters.MAX_MOVES_PER_PULL + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    found.add(new Exhausted(
                            rs.getLong(1),
                            rs.getBytes(2),
                            decodeHeaders(rs.getBytes(3)),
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
                insert.setBytes(2, e.payload);
                insert.setBytes(
                        3,
                        encodeHeaders(DeadLetters.headers(
                                new DeadLetters.Origin(queue, new MessageId(e.id), e.headers, e.deliveryCount),
                                DeadLetters.Reason.MAX_DELIVERIES,
                                now)));
                insert.setLong(4, toNanos(now));
                insert.executeUpdate();
                delete.setLong(1, e.id);
                delete.executeUpdate();

                if (e.leased) {
                    tx.leased(queueId, -1);
                } else {
                    tx.ready(queueId, -1);
                }
                tx.ready(dlqId, 1);
            }
        }
        return new MoveResult(deadLettersRemain, !moving.isEmpty());
    }

    private record MoveResult(boolean remain, boolean moved) {}

    private static final class Exhausted {

        private final long id;

        private final byte[] payload;

        private final Map<String, String> headers;

        private final int deliveryCount;

        private final boolean leased;

        private Exhausted(
                final long id,
                final byte[] payload,
                final Map<String, String> headers,
                final int deliveryCount,
                final boolean leased) {
            this.id = id;
            this.payload = payload;
            this.headers = headers;
            this.deliveryCount = deliveryCount;
            this.leased = leased;
        }
    }

    private static long delayBarrier(final Connection c, final long queueId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(SELECT_DELAY_BARRIER)) {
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
        settled = inCountingTransaction((c, tx) -> {
            final Instant now;
            final List<Result> results;
            now = clock.instant();
            results = new ArrayList<>(items.size());
            try (PreparedStatement ack = c.prepareStatement("DELETE FROM message WHERE id = ? AND lease_token = ?");
                    PreparedStatement ackFrom = c.prepareStatement(
                            "DELETE FROM message WHERE id = ? AND lease_token = ? RETURNING queue_id");
                    PreparedStatement find = c.prepareStatement("""
                            SELECT m.queue_id, q.name, q.dead_letter_queue_id, m.payload, m.headers, m.delivery_count, dlq.name
                            FROM message m JOIN queue q ON q.id = m.queue_id
                            LEFT JOIN queue dlq ON dlq.id = q.dead_letter_queue_id
                            WHERE m.id = ? AND m.lease_token = ?""");
                    PreparedStatement insert = c.prepareStatement("""
                            INSERT INTO message(queue_id, payload, headers, delivery_count, published_at)
                            VALUES (?, ?, ?, 0, ?)""");
                    PreparedStatement nack = c.prepareStatement("""
                            UPDATE message SET lease_token = NULL, lease_deadline = NULL, available_at = ?
                            WHERE id = ? AND lease_token = ?
                            RETURNING queue_id""")) {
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
        });
        destinations.forEach(name -> deadLetter.accept(Optional.of(name)));
        return settled;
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
        setInstantOrNull(nack, 1, availableAt);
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
            headers = decodeHeaders(rs.getBytes(5));
            deliveryCount = rs.getInt(6);
            destination = rs.getString(7);
        }
        insert.setLong(1, dlqId);
        insert.setBytes(2, payload);
        insert.setBytes(
                3,
                encodeHeaders(DeadLetters.headers(
                        new DeadLetters.Origin(queueName, d.id(), headers, deliveryCount),
                        DeadLetters.Reason.REJECTED,
                        now)));
        insert.setLong(4, toNanos(now));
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
        try {
            final Path parent;
            validateSnapshotTarget(target);
            parent = target.toAbsolutePath().getParent();
            if (parent == null) {
                throw new IllegalArgumentException("not a file path: " + target);
            }
            try (SnapshotTempFile temp = new SnapshotTempFile(parent)) {
                executor.executeOutsideTransaction(c -> {
                    StatementCachingConnection.releaseStatements(c);
                    try (PreparedStatement s = c.prepareStatement("VACUUM INTO ?")) {
                        s.setString(1, temp.path().toString());
                        s.execute();
                        return Boolean.TRUE;
                    }
                });
                Files.createLink(target, temp.path());
                temp.linked();
            }
        } catch (IOException e) {
            throw new SmqStorageException("cannot snapshot to " + target, e);
        }
    }

    private static final class SnapshotTempFile implements AutoCloseable {

        private final Path path;
        private boolean linked;

        SnapshotTempFile(final Path parent) throws IOException {
            this.path = Files.createTempFile(parent, "smq-snapshot-", ".tmp");
        }

        Path path() {
            return this.path;
        }

        void linked() {
            this.linked = true;
        }

        @Override
        public void close() throws IOException {
            if (!this.linked) {
                Files.deleteIfExists(this.path);
                return;
            }
            try {
                Files.deleteIfExists(this.path);
            } catch (IOException e) {
                LOG.log(System.Logger.Level.WARNING, "failed to remove temporary snapshot file " + this.path, e);
            }
        }
    }

    private void validateSnapshotTarget(final Path target) throws IOException {
        final Path realTarget;
        final Path realDb;
        realTarget = realPathOf(target);
        realDb = realPathOf(path);
        if (realTarget.equals(realDb)
                || realTarget.equals(realDb.resolveSibling(realDb.getFileName() + "-wal"))
                || realTarget.equals(StorageLock.lockPathOf(realDb))) {
            throw new IllegalArgumentException("snapshot target overlaps the live database: " + target);
        }
        if (Files.exists(target)) {
            throw new FileAlreadyExistsException(target.toString());
        }
    }

    private static Path realPathOf(final Path file) throws IOException {
        final Path absolute;
        final Path parent;
        final Path name;
        absolute = file.toAbsolutePath().normalize();
        parent = absolute.getParent();
        name = absolute.getFileName();
        if (parent == null || name == null) {
            throw new IllegalArgumentException("not a file path: " + file);
        }
        return parent.toRealPath().resolve(name);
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
        private boolean owned;

        Owned(final T resource, final Consumer<T> closer) {
            this.resource = resource;
            this.closer = closer;
            this.owned = true;
        }

        T get() {
            return this.resource;
        }

        T release() {
            this.owned = false;
            return this.resource;
        }

        @Override
        public void close() {
            if (this.owned) {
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

    private static void setInstantOrNull(final PreparedStatement ps, final int index, final @Nullable Instant t)
            throws SQLException {
        if (t == null) {
            ps.setNull(index, java.sql.Types.INTEGER);
        } else {
            ps.setLong(index, toNanos(t));
        }
    }

    private static long toNanos(final Instant t) {
        return Math.addExact(Math.multiplyExact(t.getEpochSecond(), 1_000_000_000L), t.getNano());
    }

    private static Instant fromNanos(final long nanos) {
        return Instant.ofEpochSecond(Math.floorDiv(nanos, 1_000_000_000L), Math.floorMod(nanos, 1_000_000_000L));
    }

    private static byte[] encodeHeaders(final Map<String, String> headers) {
        try {
            final ByteArrayOutputStream bytes;
            final DataOutputStream out;
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(headers.size());
            for (final Map.Entry<String, String> e : headers.entrySet()) {
                writeString(out, e.getKey());
                writeString(out, e.getValue());
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<String, String> decodeHeaders(final byte[] raw) {
        try {
            return decodeHeadersChecked(raw);
        } catch (IOException e) {
            throw new SmqStorageException("invalid message headers", e);
        }
    }

    private static Map<String, String> decodeHeadersChecked(final byte[] raw) throws IOException {
        final DataInputStream in;
        final int n;
        final Map<String, String> headers;
        in = new DataInputStream(new ByteArrayInputStream(raw));
        n = in.readInt();
        if (n < 0 || n > in.available() / 8) {
            throw new IOException("invalid header count");
        }
        headers = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            headers.put(readString(in), readString(in));
        }
        return headers;
    }

    private static void writeString(final DataOutputStream out, final String s) throws IOException {
        final byte[] b;
        b = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(final DataInputStream in) throws IOException {
        final int length;
        final byte[] b;
        length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IOException("invalid header string length");
        }
        b = new byte[length];
        in.readFully(b);
        return new String(b, java.nio.charset.StandardCharsets.UTF_8);
    }
}
