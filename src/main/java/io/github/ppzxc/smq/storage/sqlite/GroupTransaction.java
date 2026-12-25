package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.jspecify.annotations.Nullable;

final class GroupTransaction {

    private static final long OTHERS_NANOS = 20_000_000L;
    private static final long PUBLISH_NANOS = 5_000_000L;

    private final Connection connection;
    private final OperationLanes lanes;
    private @Nullable Throwable failure;

    GroupTransaction(final Connection connection, final OperationLanes lanes) {
        this.connection = connection;
        this.lanes = lanes;
    }

    boolean run(final List<Operation<?>> group) {
        final Operation<?> first;
        final long start;
        final Throwable beginFailure;
        final Throwable primary;
        first = group.getFirst();
        beginFailure = Captured.failureOf(() -> {
            requireUsable();
            runSql("BEGIN IMMEDIATE");
        });
        if (beginFailure != null) {
            first.fail(beginFailure);
            return false;
        }
        start = System.nanoTime();
        first.run(connection);
        primary =
                first.failure() == null ? Captured.failureOf(() -> commitWithFollowers(group, start)) : first.failure();
        if (primary != null) {
            rollbackAfter(primary);
            for (final Operation<?> operation : group) {
                operation.fail(
                        group.size() == 1 ? primary : new SmqStorageException("sqlite operation failed", primary));
            }
            return false;
        }
        return true;
    }

    private void commitWithFollowers(final List<Operation<?>> group, final long start) throws SQLException {
        final long othersStart;
        boolean publishing;
        long publishStart;
        othersStart = System.nanoTime();
        publishing = group.getFirst().kind() == Operation.Kind.PUBLISH;
        publishStart = start;
        while (lanes.claimNext(
                group,
                System.nanoTime() - othersStart < OTHERS_NANOS,
                !publishing || System.nanoTime() - publishStart < PUBLISH_NANOS)) {
            final Operation<?> next;
            next = group.getLast();
            if (!publishing && next.kind() == Operation.Kind.PUBLISH) {
                publishing = true;
                publishStart = System.nanoTime();
            }
            runInSavepoint(next);
        }
        runSql("COMMIT");
    }

    private void runInSavepoint(final Operation<?> operation) throws SQLException {
        final Throwable operationFailure;
        final Throwable undoFailure;
        runCachedSql("SAVEPOINT operation");
        operation.run(connection);
        operationFailure = operation.failure();
        if (operationFailure == null) {
            runCachedSql("RELEASE operation");
            return;
        }
        undoFailure = Captured.failureOf(() -> {
            runCachedSql("ROLLBACK TO operation");
            runCachedSql("RELEASE operation");
        });
        if (undoFailure != null) {
            Captured.suppress(operationFailure, undoFailure);
            Captured.rethrowFailure(operationFailure);
        }
    }

    private void rollbackAfter(final Throwable primary) {
        final Throwable rollbackFailure;
        rollbackFailure = Captured.failureOf(() -> runSql("ROLLBACK"));
        if (rollbackFailure != null) {
            failure = primary;
            Captured.suppress(primary, rollbackFailure);
            clearFailureIfNoTransactionIsOpen();
        }
    }

    private void runSql(final String sql) throws SQLException {
        try (Statement s = connection.createStatement()) {
            s.execute(sql);
        }
    }

    private void runCachedSql(final String sql) throws SQLException {
        try (PreparedStatement s = connection.prepareStatement(sql)) {
            s.execute();
        }
    }

    private void clearFailureIfNoTransactionIsOpen() {
        final Throwable probeFailure;
        probeFailure = Captured.failureOf(() -> {
            runSql("BEGIN");
            runSql("ROLLBACK");
        });
        if (probeFailure == null) {
            failure = null;
        }
    }

    void requireUsable() {
        if (failure != null) {
            throw new SmqStorageException("sqlite executor is unusable after rollback failure", failure);
        }
    }
}
