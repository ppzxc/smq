package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.TypeCasts.proxyOf;
import static io.github.ppzxc.smq.TypeCasts.requireType;

import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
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
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                path -> intercepting(SqliteStorage.connect(path), sql -> {
                    if ("BEGIN IMMEDIATE".equals(sql)) {
                        begins.incrementAndGet();
                    }
                }))) {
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

    static QueueCounts pullWithLargePromotedCount(final Path dir, final long promoted) {
        try (SqliteStorage s = SqliteStorage.open(
                dir.resolve("large-count.db"),
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                path -> promotedCountConnection(path, promoted))) {
            s.declare("q", QueueOptions.defaults());
            s.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())),
                    InstantSource.fixed(Instant.EPOCH));
            s.pull("q", 1, Duration.ofSeconds(1L), InstantSource.fixed(Instant.EPOCH));
            return s.counts("q");
        }
    }

    static Connection intercepting(final Connection real, final SqlHook hook) {
        return proxyOf(Connection.class, (p, m, a) -> {
            final Object result;
            result = invokeTarget(real, m, a);
            return switch (m.getName()) {
                case "createStatement" -> interceptingStatement(Statement.class, result, hook, "");
                case "prepareStatement" ->
                    interceptingStatement(
                            PreparedStatement.class,
                            result,
                            hook,
                            requireType(Objects.requireNonNull(a)[0], String.class));
                default -> result;
            };
        });
    }

    private static <T> T interceptingStatement(
            final Class<T> type, final @Nullable Object statement, final SqlHook hook, final String prepared) {
        return proxyOf(type, (p, m, a) -> {
            if (m.getName().startsWith("execute")) {
                hook.before(a == null || a.length == 0 ? prepared : requireType(a[0], String.class));
            }
            return invokeTarget(Objects.requireNonNull(statement), m, a);
        });
    }

    @FunctionalInterface
    interface SqlHook {
        void before(String sql) throws SQLException;
    }

    private static Connection promotedCountConnection(final Path path, final long promoted) throws SQLException {
        return promotedCountConnection(SqliteStorage.connect(path), promoted);
    }

    private static Connection promotedCountConnection(final Connection real, final long promoted) {
        return proxyOf(Connection.class, (p, m, a) -> interceptPromoteStatement(real, m, a, promoted));
    }

    private static @Nullable Object interceptPromoteStatement(
            final Connection real, final Method method, final @Nullable Object @Nullable [] args, final long promoted)
            throws SQLException {
        final Object result;
        result = invokeTarget(real, method, args);
        if (isPromoteAvailableStatement(method, args)) {
            return promotedCountStatement(
                    requireType(Objects.requireNonNull(result), PreparedStatement.class), promoted);
        }
        return result;
    }

    private static boolean isPromoteAvailableStatement(final Method method, final @Nullable Object @Nullable ... args) {
        return "prepareStatement".equals(method.getName())
                && args != null
                && args.length > 0
                && "UPDATE message SET available_at = NULL WHERE queue_id = ? AND available_at <= ?".equals(args[0]);
    }

    private static PreparedStatement promotedCountStatement(final PreparedStatement statement, final long promoted) {
        return proxyOf(PreparedStatement.class, (p, m, a) -> invokePromotedCountStatement(statement, m, a, promoted));
    }

    private static @Nullable Object invokePromotedCountStatement(
            final PreparedStatement statement,
            final Method method,
            final @Nullable Object @Nullable [] args,
            final long promoted)
            throws SQLException {
        if ("executeLargeUpdate".equals(method.getName())) {
            statement.executeLargeUpdate();
            return promoted;
        }
        if ("executeUpdate".equals(method.getName())) {
            statement.executeUpdate();
            return (int) promoted;
        }
        return invokeTarget(statement, method, args);
    }

    private static @Nullable Object invokeTarget(
            final Object target, final Method method, final @Nullable Object @Nullable ... args) throws SQLException {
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
}
