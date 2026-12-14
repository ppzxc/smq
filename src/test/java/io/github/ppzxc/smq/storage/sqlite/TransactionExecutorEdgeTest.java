package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.SmqStorageException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TransactionExecutorEdgeTest {

    private static final Logger EXECUTOR_LOGGER = Logger.getLogger(TransactionExecutor.class.getName());

    @TempDir
    Path dir;

    private Connection connection;

    @BeforeEach
    void setUp() throws Exception {
        this.connection = SqliteStorage.connect(this.dir.resolve("t.db"), Durability.PROCESS_CRASH);
        try (Statement s = this.connection.createStatement()) {
            TransactionExecutor.configureWal(s);
            s.execute("CREATE TABLE t (v INTEGER)");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        if (this.connection != null) {
            this.connection.close();
        }
    }

    @Test
    void closeLogsWarningWhenConnectionCloseFails() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(closeFailingConnection());
        withLogs(Level.WARNING, warnings, ex::close);
        Assertions.assertEquals(1, warnings.size(), "Connection close failure should log one warning.");
    }

    private static Connection closeFailingConnection() {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        throw new SQLException("close fail");
                    }
                    return null;
                });
    }

    @Test
    void closeReleasesLockForOtherThreads() throws Exception {
        final TransactionExecutor ex;
        final @Nullable Throwable cause;
        ex = new TransactionExecutor(this.connection);
        ex.close();
        try (ExecutorService threads = Executors.newSingleThreadExecutor()) {
            cause = readFailureAfterClose(threads, ex);
        }
        Assertions.assertInstanceOf(
                SmqStorageException.class,
                cause,
                "Unlocking on close should let waiting threads fail with SmqStorageException instead of lock timeout.");
    }

    private static @Nullable Throwable readFailureAfterClose(
            final ExecutorService threads, final TransactionExecutor ex) throws Exception {
        try {
            evaluate(threads.submit(() -> ex.read(
                            c -> {
                                try (Statement s = c.createStatement();
                                        ResultSet rs = s.executeQuery("SELECT 1")) {
                                    return rs.next() ? rs.getInt(1) : 0;
                                }
                            },
                            Deadline.after(Duration.ofMillis(100L), Duration.ZERO)))
                    .get(2L, TimeUnit.SECONDS));
            return null;
        } catch (ExecutionException expected) {
            return expected.getCause();
        }
    }

    @Test
    void rollbackFailureIsAttachedAsSuppressedOnOriginalException() {
        final SQLException rollbackFailure;
        final SQLException original;
        final TransactionExecutor ex;
        rollbackFailure = new SQLException("rb");
        original = new SQLException("body fail");
        ex = new TransactionExecutor(interceptQuery(this.connection, "ROLLBACK", () -> rollbackFailure, false));
        try {
            evaluate(ex.execute(c -> {
                throw original;
            }));
        } catch (SmqStorageException expected) {
            evaluate(expected);
        }
        Assertions.assertTrue(
                original.getSuppressed().length == 1 && Objects.equals(original.getSuppressed()[0], rollbackFailure),
                "Rollback failure should be added as suppressed exception on the original cause.");
    }

    @Test
    void afterCommitHookFailureLogsErrorAndReturnsCommitResult() throws Exception {
        final List<LogRecord> errors;
        final TransactionExecutor ex;
        final int[] result;
        errors = new ArrayList<>();
        ex = new TransactionExecutor(this.connection);
        result = new int[1];
        withLogs(
                Level.SEVERE,
                errors,
                () -> result[0] = ex.execute(c -> 42, Deadline.NONE, () -> {
                    throw new IllegalStateException("hook boom");
                }));
        Assertions.assertTrue(
                result[0] == 42 && errors.size() == 1,
                "After-commit hook failure should log one severe error without losing commit result.");
    }

    @Test
    void checkpointTriggersWhenWalSizeEqualsThreshold() {
        final AtomicInteger attempts;
        final TransactionExecutor ex;
        attempts = new AtomicInteger();
        ex = new TransactionExecutor(
                interceptQuery(
                        this.connection,
                        "wal_checkpoint",
                        () -> {
                            attempts.incrementAndGet();
                            return null;
                        },
                        false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS);
        Assertions.assertEquals(1, attempts.get(), "Checkpoint should run when WAL size equals CHECKPOINT_WAL_BYTES.");
    }

    @Test
    void checkpointSkipsRewindWhenWalSizeEqualsRememberedRestartSize() {
        final AtomicInteger attempts;
        final TransactionExecutor ex;
        attempts = new AtomicInteger();
        ex = new TransactionExecutor(
                interceptQuery(
                        this.connection,
                        "wal_checkpoint",
                        () -> {
                            attempts.incrementAndGet();
                            return null;
                        },
                        false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS * 2);
        Assertions.assertEquals(
                1, attempts.get(), "Checkpoint should be skipped when WAL size equals remembered restart size.");
    }

    @Test
    void busyCheckpointResultLogsWarningWithoutCause() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(
                interceptQuery(this.connection, "wal_checkpoint", () -> null, true),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.size() == 1 && warnings.getFirst().getThrown() == null,
                "Busy checkpoint result should log one warning without a throwable cause.");
    }

    @Test
    void checkpointFailureLogsWarningWithCauseAttached() throws Exception {
        final List<LogRecord> warnings;
        final SQLException injected;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        injected = new SQLException("ckpt boom");
        ex = new TransactionExecutor(
                interceptQuery(this.connection, "wal_checkpoint", () -> injected, false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.size() == 1 && Objects.equals(warnings.getFirst().getThrown(), injected),
                "Checkpoint exception should log one warning carrying the injected cause.");
    }

    @Test
    void checkpointRuntimeFailureIsLoggedAndCommitSucceeds() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(
                interceptQuery(
                        this.connection,
                        "wal_checkpoint",
                        () -> new IllegalStateException("checkpoint runtime"),
                        false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.stream().anyMatch(record -> record.getThrown() instanceof IllegalStateException),
                "Checkpoint runtime failure should be logged without failing the committed write.");
    }

    @Test
    void afterCommitHookErrorPropagates() {
        final AssertionError failure;
        final TransactionExecutor ex;
        failure = new AssertionError("hook");
        ex = new TransactionExecutor(this.connection);
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(
                        AssertionError.class,
                        () -> ex.execute(
                                c -> {
                                    try (Statement s = c.createStatement()) {
                                        s.execute("INSERT INTO t VALUES (1)");
                                    }
                                    return Boolean.TRUE;
                                },
                                Deadline.NONE,
                                () -> {
                                    throw failure;
                                })),
                "After-commit hook Error should escape unchanged.");
    }

    @Test
    void emptyCheckpointResultIsHandled() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(
                interceptQuery(
                        this.connection,
                        "wal_checkpoint",
                        () -> null,
                        TransactionExecutorEdgeTest::emptyCheckpointResultSet),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertFalse(warnings.isEmpty(), "Empty checkpoint result should be handled and logged.");
    }

    @Test
    void walSizeReadErrorIsLoggedAndCommitSucceeds() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(this.connection, walFile -> {
            throw new AssertionError("wal size");
        });
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.stream().anyMatch(record -> record.getThrown() instanceof AssertionError),
                "WAL size Error should be logged without failing the committed write.");
    }

    @Test
    void walLocationErrorIsLoggedAndCommitSucceeds() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(
                interceptQuery(this.connection, "database_list", () -> new AssertionError("locate"), false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.stream().anyMatch(record -> record.getThrown() instanceof AssertionError),
                "WAL location Error should be logged without failing the committed write.");
    }

    @Test
    void checkpointErrorIsLoggedAndCommitSucceeds() throws Exception {
        final List<LogRecord> warnings;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        ex = new TransactionExecutor(
                interceptQuery(this.connection, "wal_checkpoint", () -> new AssertionError("checkpoint"), false),
                walFile -> TransactionExecutor.CHECKPOINT_WAL_BYTES);
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.stream().anyMatch(record -> record.getThrown() instanceof AssertionError),
                "Checkpoint Error should be logged without failing the committed write.");
    }

    @Test
    void sizeReadAfterRewindErrorIsLogged() throws Exception {
        final List<LogRecord> warnings;
        final AtomicInteger reads;
        final TransactionExecutor ex;
        warnings = new ArrayList<>();
        reads = new AtomicInteger();
        ex = new TransactionExecutor(this.connection, walFile -> {
            if (reads.getAndIncrement() == 0) {
                return TransactionExecutor.CHECKPOINT_WAL_BYTES;
            }
            throw new AssertionError("size after rewind");
        });
        withLogs(
                Level.WARNING,
                warnings,
                () -> commitTinyInserts(ex, TransactionExecutor.CHECKPOINT_CHECK_EVERY_COMMITS));
        Assertions.assertTrue(
                warnings.stream().anyMatch(record -> record.getThrown() instanceof AssertionError),
                "Post-rewind size Error should be logged without failing the committed write.");
    }

    private static void commitTinyInserts(final TransactionExecutor ex, final int count) {
        for (int i = 0; i < count; i++) {
            evaluate(ex.execute(c -> {
                try (Statement s = c.createStatement()) {
                    s.execute("INSERT INTO t VALUES (1)");
                }
                return Boolean.TRUE;
            }));
        }
    }

    private static Connection interceptQuery(
            final Connection real,
            final String fragment,
            final Supplier<@Nullable Throwable> onMatch,
            final boolean busyResult) {
        return interceptQuery(
                real,
                fragment,
                onMatch,
                busyResult ? TransactionExecutorEdgeTest::busyCheckpointResultSet : () -> null);
    }

    private static Connection interceptQuery(
            final Connection real,
            final String fragment,
            final Supplier<@Nullable Throwable> onMatch,
            final Supplier<ResultSet> resultSet) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    final Object result;
                    final Statement st;
                    result = invoke(method, real, args);
                    if (!"createStatement".equals(method.getName())) {
                        return result;
                    }
                    st = (Statement) Objects.requireNonNull(result);
                    return Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[] {Statement.class},
                            (p, m, a) -> handleStatementCall(m, st, a, fragment, onMatch, resultSet));
                });
    }

    private static @Nullable Object handleStatementCall(
            final Method m,
            final Statement st,
            final @Nullable Object[] args,
            final String fragment,
            final Supplier<@Nullable Throwable> onMatch,
            final Supplier<ResultSet> resultSet)
            throws Throwable {
        if (matchesSql(m, args, fragment)) {
            final Throwable failure;
            final ResultSet replacement;
            failure = onMatch.get();
            if (failure != null) {
                throw failure;
            }
            replacement = resultSet.get();
            if (replacement != null) {
                return replacement;
            }
        }
        return invoke(m, st, args);
    }

    private static boolean matchesSql(final Method m, final @Nullable Object[] args, final String fragment) {
        return ("executeQuery".equals(m.getName()) || "execute".equals(m.getName()))
                && args != null
                && args.length > 0
                && args[0] instanceof String sql
                && sql.contains(fragment);
    }

    private static ResultSet busyCheckpointResultSet() {
        return checkpointResultSet(true, 1);
    }

    private static ResultSet emptyCheckpointResultSet() {
        return checkpointResultSet(false, 0);
    }

    private static ResultSet checkpointResultSet(final boolean next, final int status) {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> next;
                    case "getInt" -> status;
                    default -> null;
                });
    }

    private static @Nullable Object invoke(final Method method, final Object target, final @Nullable Object[] args)
            throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static void withLogs(final Level minLevel, final List<LogRecord> records, final ThrowingRunnable body)
            throws Exception {
        final Handler handler;
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= minLevel.intValue()) {
                    records.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        EXECUTOR_LOGGER.addHandler(handler);
        try {
            body.run();
        } finally {
            EXECUTOR_LOGGER.removeHandler(handler);
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void evaluate(@Nullable final Object ignored) {}
}
