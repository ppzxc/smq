package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.Serial;
import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.FutureTask;
import org.jspecify.annotations.Nullable;

record Captured<T>(@Nullable T value, @Nullable Throwable failure) {

    static <T> Captured<T> of(final Callable<T> action) {
        final FutureTask<T> task;
        task = new FutureTask<>(action);
        task.run();
        try {
            return new Captured<>(task.get(), null);
        } catch (ExecutionException e) {
            return new Captured<>(null, Objects.requireNonNull(e.getCause()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Captured<>(null, e);
        }
    }

    @FunctionalInterface
    interface Step {
        void run() throws SQLException;
    }

    static @Nullable Throwable failureOf(final Step step) {
        return of(() -> {
                    step.run();
                    return Boolean.TRUE;
                })
                .failure();
    }

    static void suppress(final Throwable primary, final Throwable other) {
        if (differentFailures(primary, other)) {
            primary.addSuppressed(other);
        }
    }

    static boolean differentFailures(final Throwable first, final Throwable second) {
        final Set<Throwable> identity;
        identity = Collections.newSetFromMap(new IdentityHashMap<>());
        identity.add(first);
        return !identity.contains(second);
    }

    static void rethrowFailure(final Throwable failure) throws SQLException {
        if (failure instanceof SQLException sql) {
            throw sql;
        }
        if (failure instanceof RuntimeException || failure instanceof Error) {
            rethrowUnchecked(failure);
        }
        throw new SmqStorageException("sqlite operation failed", failure);
    }

    static void rethrowUnchecked(final Throwable failure) {
        if (failure instanceof RuntimeException || failure instanceof Error) {
            final ForkJoinTask<@Nullable Void> task;
            task = new RethrowTask();
            task.completeExceptionally(failure);
            task.join();
        }
        throw new SmqStorageException("sqlite operation failed", failure);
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
}
