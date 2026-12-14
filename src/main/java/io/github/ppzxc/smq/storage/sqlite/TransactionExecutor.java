package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

final class TransactionExecutor {

    private static final System.Logger LOG = System.getLogger(TransactionExecutor.class.getName());

    private static final int SQLITE_BUSY = 5;

    @FunctionalInterface
    interface TxBody<T> {
        T apply(Connection connection) throws SQLException;
    }

    @FunctionalInterface
    interface SqlAction<T> {
        T run(Connection connection) throws SQLException;
    }

    static final int CHECKPOINT_CHECK_EVERY_COMMITS = 8;

    static final int CHECKPOINT_FAILURE_LOG_EVERY = 64;

    static final long CHECKPOINT_WAL_BYTES = 8L * 1024 * 1024;

    static final long WAL_FILE_KEEP_BYTES = 12L * 1024 * 1024;

    static void configureWal(final Statement s) throws SQLException {
        s.execute("PRAGMA wal_autocheckpoint = 0");
        s.execute("PRAGMA journal_size_limit = " + WAL_FILE_KEEP_BYTES);
        s.execute("PRAGMA journal_mode = WAL");
    }

    private static final Path NO_WAL = Path.of("");

    private final Connection connection;

    private long commits;

    private Path walFile = NO_WAL;

    private boolean walFileLocated;

    private long walSizeAtRestart;

    private long consecutiveCheckpointFailures;

    private final WalSizeReader walSizeReader;

    private final ReentrantLock lock = new ReentrantLock();
    private @Nullable Throwable failure;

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
    }

    @FunctionalInterface
    interface ReadProbe {

        boolean apply(Connection connection) throws SQLException;
    }

    boolean anyOrUncertain(final ReadProbe probe) {
        return anyOrUncertain(probe, Deadline.NONE);
    }

    boolean anyOrUncertain(final ReadProbe probe, final Deadline deadline) {
        return read(probe::apply, deadline);
    }

    boolean anyOrUncertainInterruptibly(final ReadProbe probe, final Deadline deadline) throws InterruptedException {
        return readInterruptibly(probe::apply, deadline);
    }

    <T> T read(final TxBody<T> probe) {
        return read(probe, Deadline.NONE);
    }

    <T> T read(final TxBody<T> probe, final Deadline deadline) {
        try {
            return withLock(deadline, c -> {
                checkFailure();
                return probe.apply(c);
            });
        } catch (SQLException e) {
            throw new SmqStorageException("sqlite operation failed", e);
        }
    }

    <T> T readInterruptibly(final TxBody<T> probe, final Deadline deadline) throws InterruptedException {
        try {
            return withLockInterruptibly(deadline, c -> {
                checkFailure();
                return probe.apply(c);
            });
        } catch (SQLException e) {
            throw new SmqStorageException("sqlite operation failed", e);
        }
    }

    <T> T execute(final TxBody<T> body) {
        return execute(body, Deadline.NONE);
    }

    <T> T execute(final TxBody<T> body, final Deadline deadline) {
        return execute(body, deadline, () -> {});
    }

    <T> T execute(final TxBody<T> body, final Deadline deadline, final Runnable afterCommit) {
        return runLocked(_ -> runOnce(body, afterCommit), deadline);
    }

    <T> T executeInterruptibly(final TxBody<T> body, final Deadline deadline, final Runnable afterCommit)
            throws InterruptedException {
        try {
            return withLockInterruptibly(deadline, _ -> runOnce(body, afterCommit));
        } catch (SQLException e) {
            throw new SmqStorageException("sqlite operation failed", e);
        }
    }

    void close() {
        lock.lock();
        try {
            connection.close();
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING, "failed to close SQLite connection", e);
        } finally {
            lock.unlock();
        }
    }

    private <T> T runOnce(final TxBody<T> body, final Runnable afterCommit) throws SQLException {
        final Captured<T> attempt;
        final Throwable primary;
        final Captured<Boolean> hook;
        final Throwable hookFailure;
        try (Statement s = connection.createStatement()) {
            s.execute("BEGIN IMMEDIATE");
        }

        attempt = Captured.of(() -> {
            final T result;
            result = body.apply(connection);
            try (Statement s = connection.createStatement()) {
                s.execute("COMMIT");
            }
            return result;
        });
        primary = attempt.failure();
        if (primary != null) {
            final Captured<Boolean> rollback;
            final Throwable rollbackFailure;
            rollback = Captured.of(() -> {
                rollback();
                return Boolean.TRUE;
            });
            rollbackFailure = rollback.failure();
            if (rollbackFailure != null) {
                failure = primary;
                primary.addSuppressed(rollbackFailure);
            }
            Captured.rethrowFailure(primary);
        }

        hook = Captured.of(() -> {
            afterCommit.run();
            return Boolean.TRUE;
        });
        hookFailure = hook.failure();
        if (hookFailure != null) {
            if (hookFailure instanceof RuntimeException) {
                LOG.log(
                        System.Logger.Level.ERROR,
                        "after-commit hook failed; in-memory state may lag the database",
                        hookFailure);
            } else {
                Captured.rethrowUnchecked(hookFailure);
            }
        }
        checkpointIfWalIsLarge();
        return Objects.requireNonNull(attempt.value());
    }

    private void checkpointIfWalIsLarge() {
        final Captured<Boolean> checkpoint;
        final Throwable checkpointFailure;
        commits++;
        if (commits % CHECKPOINT_CHECK_EVERY_COMMITS != 0) {
            return;
        }
        checkpoint = Captured.of(() -> {
            checkWalSizeAndRewind();
            return Boolean.TRUE;
        });
        checkpointFailure = checkpoint.failure();
        if (checkpointFailure != null) {
            walSizeAtRestart = 0;
            logCheckpointFailure(
                    checkpointFailure,
                    () -> LOG.log(System.Logger.Level.WARNING, CHECKPOINT_UNEXPECTED, checkpointFailure));
        }
    }

    static void logCheckpointFailure(final Throwable failure, final Runnable log) {
        final Captured<Boolean> logging;
        final Throwable loggingFailure;
        logging = Captured.of(() -> {
            log.run();
            return Boolean.TRUE;
        });
        loggingFailure = logging.failure();
        if (loggingFailure != null && Captured.differentFailures(loggingFailure, failure)) {
            failure.addSuppressed(loggingFailure);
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
            if (failure instanceof SQLException || failure instanceof RuntimeException) {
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
        final Captured<Long> measured;
        final Throwable failure;
        measured = Captured.of(() -> walSizeReader.size(walFile));
        failure = measured.failure();
        if (failure == null) {
            return Objects.requireNonNull(measured.value());
        }
        if (failure instanceof NoSuchFileException) {
            return 0L;
        }
        if (failure instanceof IOException || failure instanceof RuntimeException) {
            checkpointFailed(WAL_SIZE_UNREADABLE, failure);
            return null;
        }
        Captured.rethrowUnchecked(failure);
        return null;
    }

    private void rewindFailed(final @Nullable Exception cause) {
        walSizeAtRestart = 0;
        checkpointFailed(CHECKPOINT_INCOMPLETE, cause);
    }

    private void rememberSizeAfterRestart() {
        final Captured<Long> size;
        final Throwable sizeFailure;
        size = Captured.of(() -> walSizeReader.size(walFile));
        sizeFailure = size.failure();
        if (sizeFailure != null) {
            if (sizeFailure instanceof IOException || sizeFailure instanceof RuntimeException) {
                walSizeAtRestart = 0;
                LOG.log(
                        System.Logger.Level.WARNING,
                        "sqlite checkpoint rewound the WAL but its size could not be read; the next check may rewind again",
                        sizeFailure);
                return;
            }
            Captured.rethrowUnchecked(sizeFailure);
            return;
        }
        walSizeAtRestart = Math.min(Objects.requireNonNull(size.value()), WAL_FILE_KEEP_BYTES);
    }

    private static final String CHECKPOINT_INCOMPLETE =
            "sqlite checkpoint did not complete after commit; the next check will retry";
    private static final String WAL_LOCATE_FAILED =
            "sqlite WAL file could not be located, so the checkpoint check was skipped; the next check will retry";
    private static final String WAL_SIZE_UNREADABLE =
            "sqlite WAL size could not be read, so the checkpoint check was skipped; the next check will retry";
    private static final String CHECKPOINT_UNEXPECTED =
            "sqlite checkpoint check failed unexpectedly after commit (not rate-limited); the next check will retry";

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

    private void rollback() throws SQLException {
        try (Statement s = connection.createStatement()) {
            s.execute("ROLLBACK");
        }
    }

    private void checkFailure() {
        if (failure != null) {
            throw new SmqStorageException("sqlite executor is unusable after rollback failure", failure);
        }
    }

    <T> T executeOutsideTransaction(final SqlAction<T> action) {
        return runLocked(action, Deadline.NONE);
    }

    private <T> T runLocked(final SqlAction<T> action, final Deadline deadline) {
        try {
            return withLock(deadline, c -> {
                checkFailure();
                return action.run(c);
            });
        } catch (SQLException e) {
            throw new SmqStorageException("sqlite operation failed", e);
        }
    }

    private <T> T withLock(final Deadline deadline, final SqlAction<T> action) throws SQLException {
        if (!deadline.bounded()) {
            lock.lock();
        } else {
            try {
                if (!lock.tryLock(deadline.lockWaitNanos(), TimeUnit.NANOSECONDS)) {
                    throw new Deadline.Expired();
                }
            } catch (InterruptedException e) {
                throw new Deadline.Interrupted(e);
            }
        }
        try {
            return action.run(connection);
        } finally {
            lock.unlock();
        }
    }

    private <T> T withLockInterruptibly(final Deadline deadline, final SqlAction<T> action)
            throws SQLException, InterruptedException {
        if (!deadline.bounded()) {
            lock.lock();
        } else if (!lock.tryLock(deadline.lockWaitNanos(), TimeUnit.NANOSECONDS)) {
            throw new Deadline.Expired();
        }
        try {
            return action.run(connection);
        } finally {
            lock.unlock();
        }
    }

    static boolean isBusy(final SQLException e) {

        return (e.getErrorCode() & 0xFF) == SQLITE_BUSY;
    }
}
