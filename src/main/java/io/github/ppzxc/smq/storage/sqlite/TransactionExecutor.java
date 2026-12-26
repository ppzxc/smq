package io.github.ppzxc.smq.storage.sqlite;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

final class TransactionExecutor {

    private static final System.Logger LOG = System.getLogger(TransactionExecutor.class.getName());

    private static final int SQLITE_BUSY = 5;

    static final int CHECKPOINT_CHECK_EVERY_COMMITS = 8;

    static final int CHECKPOINT_FAILURE_LOG_EVERY = 64;

    private static final long WAITING_NANOS = 20_000_000L;

    static final long CHECKPOINT_WAL_BYTES = 8L * 1024 * 1024;

    static final long WAL_FILE_KEEP_BYTES = 12L * 1024 * 1024;

    private static final String HOOK_FAILED = "after-commit hook failed; in-memory state may lag the database";
    private static final String CHECKPOINT_INCOMPLETE =
            "sqlite checkpoint did not complete after commit; the next check will retry";
    private static final String WAL_LOCATE_FAILED =
            "sqlite WAL file could not be located, so the checkpoint check was skipped; the next check will retry";
    private static final String WAL_SIZE_UNREADABLE =
            "sqlite WAL size could not be read, so the checkpoint check was skipped; the next check will retry";
    private static final String CHECKPOINT_UNEXPECTED =
            "sqlite checkpoint check failed unexpectedly after commit (not rate-limited); the next check will retry";

    private static final Path NO_WAL = Path.of("");

    private final Connection connection;

    private long commits;

    private Path walFile = NO_WAL;

    private boolean walFileLocated;

    private long walSizeAtRestart;

    private long consecutiveCheckpointFailures;

    private final WalSizeReader walSizeReader;

    private final OperationLanes lanes = new OperationLanes(this::runGroup);
    private final GroupTransaction transaction;

    @FunctionalInterface
    interface TxBody<T> {
        T apply(Connection connection) throws SQLException;
    }

    static void configureWal(final Statement s) throws SQLException {
        s.execute("PRAGMA wal_autocheckpoint = 0");
        s.execute("PRAGMA journal_size_limit = " + WAL_FILE_KEEP_BYTES);
        s.execute("PRAGMA journal_mode = WAL");
    }

    @FunctionalInterface
    interface WalSizeReader {
        long size(Path walFile) throws IOException;
    }

    TransactionExecutor(final Connection connection) {
        this(connection, Files::size);
    }

    TransactionExecutor(final Connection connection, final WalSizeReader walSizeReader) {
        this.connection = connection;
        this.walSizeReader = walSizeReader;
        this.transaction = new GroupTransaction(connection, lanes);
    }

    <T> T read(final TxBody<T> body) {
        return read(body, Deadline.NONE);
    }

    <T> T read(final TxBody<T> body, final Deadline deadline) {
        return submit(readOperation(body, deadline));
    }

    <T> T readInterruptibly(final TxBody<T> body, final Deadline deadline) throws InterruptedException {
        return submitInterruptibly(readOperation(body, deadline));
    }

    <T> T execute(final TxBody<T> body) {
        return execute(body, Deadline.NONE);
    }

    <T> T execute(final TxBody<T> body, final Deadline deadline) {
        return execute(body, deadline, () -> {});
    }

    <T> T execute(final TxBody<T> body, final Deadline deadline, final Runnable afterCommit) {
        return submit(new Operation<>(Operation.Kind.WRITE, body, afterCommit, deadline));
    }

    <T> T executeInterruptibly(final TxBody<T> body, final Deadline deadline, final Runnable afterCommit)
            throws InterruptedException {
        return submitInterruptibly(new Operation<>(Operation.Kind.WRITE, body, afterCommit, deadline));
    }

    <T> T executePublish(final TxBody<T> body, final Runnable afterCommit) {
        return submit(new Operation<>(Operation.Kind.PUBLISH, body, afterCommit, Deadline.NONE));
    }

    <T> T executeOutsideTransaction(final TxBody<T> body) {
        return submit(new Operation<>(Operation.Kind.ALONE, unlessUnusable(body), () -> {}, Deadline.NONE));
    }

    void close() {
        submit(new Operation<>(
                Operation.Kind.ALONE,
                c -> {
                    try {
                        c.close();
                    } catch (SQLException e) {
                        LOG.log(System.Logger.Level.WARNING, "failed to close SQLite connection", e);
                    }
                    return Boolean.TRUE;
                },
                () -> {},
                Deadline.NONE));
    }

    private <T> Operation<T> readOperation(final TxBody<T> body, final Deadline deadline) {
        return new Operation<>(Operation.Kind.READ, unlessUnusable(body), () -> {}, deadline);
    }

    private <T> TxBody<T> unlessUnusable(final TxBody<T> body) {
        return c -> {
            transaction.requireUsable();
            return body.apply(c);
        };
    }

    private <T> T submit(final Operation<T> operation) {
        try {
            return submitInterruptibly(operation);
        } catch (InterruptedException e) {
            throw new Deadline.Interrupted(e);
        }
    }

    private <T> T submitInterruptibly(final Operation<T> operation) throws InterruptedException {
        if (!lanes.runningOnCurrentThread()) {
            return lanes.submit(operation);
        }
        if (operation.kind() == Operation.Kind.READ) {
            operation.run(connection);
        } else {
            operation.fail(new SQLException("only reads can run inside another operation"));
        }
        return operation.result();
    }

    void runWaitingOperations() {
        final long start;
        boolean inTime;
        List<Operation<?>> group;
        start = System.nanoTime();
        inTime = true;
        group = new ArrayList<>();
        while (inTime && lanes.claimWaiting(group)) {
            inTime = System.nanoTime() - start < WAITING_NANOS;
            runClaimed(group);
            group = new ArrayList<>();
        }
    }

    private void runGroup(final Operation<?> leader) {
        final List<Operation<?>> group;
        group = new ArrayList<>();
        if (lanes.claimFirst(group, leader)) {
            runClaimed(group);
        }
    }

    private void runClaimed(final List<Operation<?>> group) {
        final boolean transactional;
        boolean succeeded;
        succeeded = false;
        transactional = group.getFirst().kind().startsTransaction();
        try {
            if (transactional) {
                succeeded = transaction.run(group);
            } else {
                group.getFirst().run(connection);
                succeeded = true;
            }
            if (succeeded) {
                group.forEach(TransactionExecutor::runAfterCommit);
            }
        } finally {
            for (final Operation<?> operation : group) {
                operation.complete(succeeded);
            }
        }
        if (transactional && succeeded) {
            checkpointIfWalIsLarge();
        }
    }

    private static void runAfterCommit(final Operation<?> operation) {
        final Throwable hookFailure;
        if (operation.failure() != null) {
            return;
        }
        hookFailure = Captured.failureOf(operation.afterCommit()::run);
        if (hookFailure instanceof RuntimeException) {
            logWithoutThrowing(hookFailure, () -> LOG.log(System.Logger.Level.ERROR, HOOK_FAILED, hookFailure));
        } else if (hookFailure != null) {
            operation.fail(hookFailure);
        }
    }

    private void checkpointIfWalIsLarge() {
        final Throwable checkpointFailure;
        commits++;
        if (commits % CHECKPOINT_CHECK_EVERY_COMMITS != 0) {
            return;
        }
        checkpointFailure = Captured.failureOf(this::checkWalSizeAndRewind);
        if (checkpointFailure != null) {
            walSizeAtRestart = 0;
            logWithoutThrowing(
                    checkpointFailure,
                    () -> LOG.log(System.Logger.Level.WARNING, CHECKPOINT_UNEXPECTED, checkpointFailure));
        }
    }

    static void logWithoutThrowing(final Throwable failure, final Runnable log) {
        final Throwable loggingFailure;
        loggingFailure = Captured.failureOf(log::run);
        if (loggingFailure != null) {
            Captured.suppress(failure, loggingFailure);
        }
    }

    private void checkWalSizeAndRewind() {
        final Long size;
        final Captured<Boolean> checkpoint;
        final Throwable failure;
        size = walSize();
        if (size == null) {
            return;
        }
        if (size < CHECKPOINT_WAL_BYTES) {
            consecutiveCheckpointFailures = 0;
            return;
        }
        if (size <= walSizeAtRestart) {

            return;
        }
        checkpoint = Captured.of(() -> {
            try (Statement s = connection.createStatement();
                    ResultSet rs = s.executeQuery("PRAGMA wal_checkpoint(RESTART)")) {
                return rs.next() && rs.getInt(1) == 0;
            }
        });
        failure = checkpoint.failure();
        if (failure != null) {
            if (failure instanceof SQLException sql) {
                rewindFailed(sql);
                return;
            }
            if (failure instanceof RuntimeException runtime) {
                rewindFailed(runtime);
                return;
            }
            Captured.rethrowUnchecked(failure);
            return;
        }
        if (Boolean.TRUE.equals(checkpoint.value())) {
            consecutiveCheckpointFailures = 0;
            rememberSizeAfterRestart();
        } else {
            rewindFailed(null);
        }
    }

    private @Nullable Long walSize() {
        if (!walFileLocated && !locateWalFileForSize()) {
            return null;
        }
        if (walFile.equals(NO_WAL)) {
            return 0L;
        }
        return readWalSize();
    }

    private boolean locateWalFileForSize() {
        final Captured<Path> located;
        final Throwable failure;
        located = Captured.of(this::locateWalFile);
        failure = located.failure();
        if (failure != null) {
            if (CheckpointFailures.isSqlOrRuntime(failure)) {
                checkpointFailed(WAL_LOCATE_FAILED, failure);
                return false;
            }
            Captured.rethrowUnchecked(failure);
            return false;
        }
        walFile = Objects.requireNonNull(located.value());
        walFileLocated = true;
        return true;
    }

    private @Nullable Long readWalSize() {
        return CheckpointFailures.readSize(
                walSizeReader, walFile, failure -> checkpointFailed(WAL_SIZE_UNREADABLE, failure));
    }

    private void rewindFailed(final @Nullable Exception cause) {
        walSizeAtRestart = 0;
        checkpointFailed(CHECKPOINT_INCOMPLETE, cause);
    }

    private void rememberSizeAfterRestart() {
        CheckpointFailures.readSizeAfterRestart(
                walSizeReader, walFile, WAL_FILE_KEEP_BYTES, size -> this.walSizeAtRestart = size, failure -> {
                    this.walSizeAtRestart = 0;
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "sqlite checkpoint rewound the WAL but its size could not be read; the next check may rewind again",
                            failure);
                });
    }

    private void checkpointFailed(final String what, final @Nullable Throwable cause) {
        final long failures;
        final String message;
        consecutiveCheckpointFailures++;
        failures = consecutiveCheckpointFailures;
        if (failures != 1 && failures % CHECKPOINT_FAILURE_LOG_EVERY != 0) {
            return;
        }
        message = what + " (consecutive failures: " + failures + ", the WAL may be growing)";
        if (cause == null) {
            LOG.log(System.Logger.Level.WARNING, message);
        } else {
            LOG.log(System.Logger.Level.WARNING, message, cause);
        }
    }

    private Path locateWalFile() throws SQLException {
        try (Statement s = connection.createStatement();
                ResultSet rs = s.executeQuery("PRAGMA database_list")) {
            while (rs.next()) {
                if ("main".equals(rs.getString(2))) {
                    final String file;
                    file = rs.getString(3);
                    return file == null || file.isEmpty() ? NO_WAL : Path.of(file + "-wal");
                }
            }
        }
        return NO_WAL;
    }

    static boolean isBusy(final SQLException e) {

        return (e.getErrorCode() & 0xFF) == SQLITE_BUSY;
    }
}
