package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;

final class SqliteSnapshot {

    private static final System.Logger LOG = System.getLogger(SqliteSnapshot.class.getName());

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
