package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

final class Operation<T> {

    enum Kind {
        WRITE,
        PUBLISH,
        READ,
        ALONE;

        boolean startsTransaction() {
            return this == WRITE || this == PUBLISH;
        }
    }

    private enum State {
        PENDING,
        SUCCEEDED,
        FAILED
    }

    private final Kind kind;
    private final TransactionExecutor.TxBody<T> body;
    private final Runnable afterCommit;
    private final Deadline deadline;
    private final Thread caller = Thread.currentThread();
    private @Nullable T value;
    private @Nullable Throwable failure;
    private volatile State state = State.PENDING;

    Operation(
            final Kind kind,
            final TransactionExecutor.TxBody<T> body,
            final Runnable afterCommit,
            final Deadline deadline) {
        this.kind = kind;
        this.body = body;
        this.afterCommit = afterCommit;
        this.deadline = deadline;
    }

    Kind kind() {
        return kind;
    }

    Runnable afterCommit() {
        return afterCommit;
    }

    Deadline deadline() {
        return deadline;
    }

    @Nullable
    Throwable failure() {
        return failure;
    }

    boolean isDone() {
        return state != State.PENDING;
    }

    void run(final Connection connection) {
        final Captured<T> attempt;
        attempt = Captured.of(() -> body.apply(connection));
        value = attempt.value();
        failure = attempt.failure();
    }

    void fail(final Throwable cause) {
        if (failure != null) {
            Captured.suppress(cause, failure);
        }
        failure = cause;
    }

    void complete(final boolean succeeded) {
        state = succeeded ? State.SUCCEEDED : State.FAILED;
        wake();
    }

    void wake() {
        LockSupport.unpark(caller);
    }

    T result() {
        final Throwable cause;
        cause = failure == null && state == State.FAILED
                ? new SQLException("transaction ended without a commit")
                : failure;
        if (cause instanceof SQLException) {
            throw new SmqStorageException("sqlite operation failed", cause);
        }
        if (cause != null) {
            Captured.rethrowUnchecked(cause);
        }
        return Objects.requireNonNull(value);
    }
}
