package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import org.jspecify.annotations.Nullable;
import org.sqlite.ProgressHandler;
import org.sqlite.SQLiteConnection;
import org.sqlite.core.Codes;
import org.sqlite.core.DB;

final class SqliteSnapshot {

    private static final System.Logger LOG = System.getLogger(SqliteSnapshot.class.getName());

    private static final int PAGES_PER_STEP = 1024;

    static final int MAX_STEPS_PER_TURN = 8;

    private static final int INSTRUCTIONS_PER_CHECK = 10;
    private static final long BYTES_PER_SYNC = 4L * 1024 * 1024;

    private SqliteSnapshot() {}

    static void write(final TransactionExecutor executor, final Path livePath, final Path target) {
        try {
            final Path parent;
            validateTarget(livePath, target);
            parent = target.toAbsolutePath().getParent();
            if (parent == null) {
                throw new IllegalArgumentException("not a file path: " + target);
            }
            try (SnapshotTempFile temp = new SnapshotTempFile(parent)) {
                try (SnapshotTempFile raw = new SnapshotTempFile(parent);
                        RandomAccessFile rawFile =
                                new RandomAccessFile(raw.path().toFile(), "rw");
                        RandomAccessFile file = new RandomAccessFile(temp.path().toFile(), "rw")) {
                    copy(executor, raw.path(), rawFile.getFD());
                    compact(raw.path(), temp.path(), file);
                }
                Files.createLink(target, temp.path());
                temp.linked();
            }
        } catch (IOException e) {
            throw new SmqStorageException("cannot snapshot to " + target, e);
        }
    }

    static void copy(final TransactionExecutor executor, final Path copy, final FileDescriptor descriptor) {
        final StepObserver observer;
        observer = new StepObserver(executor::runWaitingOperations, descriptor);
        executor.executeOutsideTransaction(c -> {
            final int result;
            result = c.unwrap(SQLiteConnection.class)
                    .getDatabase()
                    .backup("main", copy.toString(), observer, 0, 0, PAGES_PER_STEP);
            observer.rethrowFailure();
            if (result != Codes.SQLITE_OK) {
                throw DB.newSQLException(result, "cannot copy the database");
            }
            return Boolean.TRUE;
        });
    }

    static void compact(final Path raw, final Path compacted, final RandomAccessFile file) {
        try (Connection c = SqliteStorage.connect(raw);
                PreparedStatement s = c.prepareStatement("VACUUM INTO ?")) {
            ProgressHandler.setHandler(c, INSTRUCTIONS_PER_CHECK, new GrowthSync(file));
            s.setString(1, compacted.toString());
            s.execute();
        } catch (SQLException e) {
            throw new SmqStorageException("cannot compact the snapshot", e);
        }
    }

    private static final class GrowthSync extends ProgressHandler {

        private final RandomAccessFile file;
        private long syncedBytes;

        GrowthSync(final RandomAccessFile file) {
            super();
            this.file = file;
        }

        @Override
        protected int progress() throws SQLException {
            try {
                if (file.length() - syncedBytes >= BYTES_PER_SYNC) {
                    file.getFD().sync();
                    syncedBytes = file.length();
                }
                return 0;
            } catch (IOException e) {
                throw new SQLException("cannot sync the snapshot", e);
            }
        }
    }

    static final class StepObserver implements DB.ProgressObserver {

        private final Runnable turn;
        private final FileDescriptor copy;
        private int remainingTurns = -1;
        private int remainingAtLastTurn = Integer.MAX_VALUE;
        private int stepsSinceTurn;
        private @Nullable Throwable failure;

        StepObserver(final Runnable turn, final FileDescriptor copy) {
            this.turn = turn;
            this.copy = copy;
        }

        @Override
        public void progress(final int remainingPages, final int pageCount) {
            if (remainingTurns < 0) {
                remainingTurns = 2 * Math.ceilDiv(pageCount, PAGES_PER_STEP);
            }
            if (remainingPages == 0 || remainingTurns == 0 || failure != null) {
                return;
            }
            stepsSinceTurn++;
            failure = Captured.of(() -> {
                        copy.sync();
                        if (remainingPages <= remainingAtLastTurn - PAGES_PER_STEP / 2
                                || stepsSinceTurn == MAX_STEPS_PER_TURN) {
                            remainingAtLastTurn = remainingPages;
                            stepsSinceTurn = 0;
                            remainingTurns--;
                            turn.run();
                        }
                        return Boolean.TRUE;
                    })
                    .failure();
        }

        void rethrowFailure() throws SQLException {
            if (failure != null) {
                Captured.rethrowFailure(failure);
            }
        }
    }

    private static void validateTarget(final Path livePath, final Path target) throws IOException {
        final Path realTarget;
        final Path realDb;
        realTarget = realPathOf(target);
        realDb = realPathOf(livePath);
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
}
