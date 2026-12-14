package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.NewMessage;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;

final class SqliteJdbcProxies {

    private SqliteJdbcProxies() {}

    static QueueLookupCheckResult exerciseQueueLookupWithoutWriteTransaction(final Path dir) {
        final AtomicInteger begins;
        begins = new AtomicInteger();
        try (SqliteStorage s = SqliteStorage.open(
                dir.resolve("read.db"),
                Durability.POWER_LOSS,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                (path, durability) -> countingImmediateBeginsConnection(path, durability, begins))) {
            final int before;
            s.declare("q", QueueOptions.defaults());
            before = begins.get();
            return new QueueLookupCheckResult(
                    s.exists("q"),
                    s.options("q").isPresent(),
                    s.exists("missing"),
                    s.options("missing").isEmpty(),
                    before,
                    begins.get());
        }
    }

    static SingleActiveLeaseCheckResult exerciseSingleActiveLeasePullWithoutWriteTransaction(final Path dir) {
        final AtomicInteger begins;
        begins = new AtomicInteger();
        try (SqliteStorage s = SqliteStorage.open(
                dir.resolve("single-active-pull.db"),
                Durability.POWER_LOSS,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                (path, durability) -> countingImmediateBeginsConnection(path, durability, begins))) {
            final NewMessage message;
            final int firstPullSize;
            final int beforeBlockedPull;
            final boolean secondPullEmpty;
            s.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
            message = new NewMessage(new byte[0], Map.of());
            s.publish("q", List.of(message, message), InstantSource.fixed(Instant.EPOCH));
            firstPullSize = s.pull("q", 1, Duration.ofSeconds(30L), InstantSource.fixed(Instant.EPOCH))
                    .messages()
                    .size();
            beforeBlockedPull = begins.get();
            secondPullEmpty = s.pull("q", 1, Duration.ofSeconds(30L), InstantSource.fixed(Instant.EPOCH))
                    .messages()
                    .isEmpty();
            return new SingleActiveLeaseCheckResult(firstPullSize, secondPullEmpty, beforeBlockedPull, begins.get());
        }
    }

    static QueueCounts pullWithLargePromotedCount(final Path dir, final long promoted) {
        try (SqliteStorage s = SqliteStorage.open(
                dir.resolve("large-count.db"),
                Durability.POWER_LOSS,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                (path, durability) -> promotedCountConnection(path, durability, promoted))) {
            s.declare("q", QueueOptions.defaults());
            s.publish("q", List.of(new NewMessage(new byte[] {1}, Map.of())), InstantSource.fixed(Instant.EPOCH));
            s.pull("q", 1, Duration.ofSeconds(1L), InstantSource.fixed(Instant.EPOCH));
            return s.counts("q");
        }
    }

    private static Connection countingImmediateBeginsConnection(
            final Path path, final Durability durability, final AtomicInteger begins) throws SQLException {
        final Connection real;
        real = SqliteStorage.connect(path, durability);
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (p, m, a) -> interceptCreateStatement(real, m, a, begins));
    }

    private static Connection promotedCountConnection(final Path path, final Durability durability, final long promoted)
            throws SQLException {
        final Connection real;
        real = SqliteStorage.connect(path, durability);
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (p, m, a) -> interceptPromoteStatement(real, m, a, promoted));
    }

    private static @Nullable Object interceptCreateStatement(
            final Connection real,
            final Method method,
            final @Nullable Object @Nullable [] args,
            final AtomicInteger begins)
            throws SQLException {
        final Object result;
        result = invokeTarget(real, method, args);
        if (!method.getName().equals("createStatement")) {
            return result;
        }
        return countingImmediateBeginsStatement((Statement) Objects.requireNonNull(result), begins);
    }

    private static Statement countingImmediateBeginsStatement(final Statement st, final AtomicInteger begins) {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(), new Class<?>[] {Statement.class}, (p, m, a) -> {
                    if (isBeginImmediateExecute(m, a)) {
                        begins.incrementAndGet();
                    }
                    return invokeTarget(st, m, a);
                });
    }

    private static boolean isBeginImmediateExecute(final Method method, final @Nullable Object @Nullable [] args) {
        return method.getName().equals("execute")
                && args != null
                && args.length > 0
                && "BEGIN IMMEDIATE".equals(args[0]);
    }

    private static @Nullable Object interceptPromoteStatement(
            final Connection real, final Method method, final @Nullable Object @Nullable [] args, final long promoted)
            throws SQLException {
        final Object result;
        result = invokeTarget(real, method, args);
        if (isPromoteAvailableStatement(method, args)) {
            return promotedCountStatement((PreparedStatement) Objects.requireNonNull(result), promoted);
        }
        return result;
    }

    private static boolean isPromoteAvailableStatement(final Method method, final @Nullable Object @Nullable [] args) {
        return method.getName().equals("prepareStatement")
                && args != null
                && args.length > 0
                && "UPDATE message SET available_at = NULL WHERE queue_id = ? AND available_at <= ?".equals(args[0]);
    }

    private static PreparedStatement promotedCountStatement(final PreparedStatement statement, final long promoted) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (p, m, a) -> invokePromotedCountStatement(statement, m, a, promoted));
    }

    private static @Nullable Object invokePromotedCountStatement(
            final PreparedStatement statement,
            final Method method,
            final @Nullable Object @Nullable [] args,
            final long promoted)
            throws SQLException {
        if (method.getName().equals("executeLargeUpdate")) {
            statement.executeLargeUpdate();
            return promoted;
        }
        if (method.getName().equals("executeUpdate")) {
            statement.executeUpdate();
            return (int) promoted;
        }
        return invokeTarget(statement, method, args);
    }

    private static @Nullable Object invokeTarget(
            final Object target, final Method method, final @Nullable Object @Nullable [] args) throws SQLException {
        try {
            return method.invoke(target, args);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        } catch (InvocationTargetException e) {
            rethrow(Objects.requireNonNull(e.getCause()));
            return null;
        }
    }

    static void rethrow(final Throwable failure) throws SQLException {
        switch (failure) {
            case SQLException sqlException -> throw sqlException;
            case Error error -> throw error;
            case IllegalArgumentException illegalArgumentException -> throw illegalArgumentException;
            case IllegalStateException illegalStateException -> throw illegalStateException;
            case SecurityException securityException -> throw securityException;
            case UnsupportedOperationException unsupportedOperationException -> throw unsupportedOperationException;
            default -> throw new SQLException(failure);
        }
    }

    record QueueLookupCheckResult(
            boolean existsQ,
            boolean optionsQPresent,
            boolean existsMissing,
            boolean optionsMissingEmpty,
            int beginsBefore,
            int beginsAfter) {}

    record SingleActiveLeaseCheckResult(
            int firstPullSize, boolean secondPullEmpty, int beginsBeforeBlockedPull, int beginsAfterBlockedPull) {}
}
