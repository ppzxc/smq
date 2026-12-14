package io.github.ppzxc.smq.storage.sqlite;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class StatementCachingConnectionTest {

    private static final Logger CACHE_LOGGER = Logger.getLogger(StatementCachingConnection.class.getName());

    @Test
    void reusedStatementClearsBoundParameters() throws Exception {
        final String secondValue;
        try (Connection raw = DriverManager.getConnection("jdbc:sqlite::memory:");
                Connection wrapped = StatementCachingConnection.wrap(raw)) {
            try (PreparedStatement first = wrapped.prepareStatement("SELECT ?")) {
                first.setString(1, "stale");
                try (ResultSet rs = first.executeQuery()) {
                    if (!rs.next()) {
                        throw new AssertionError("Expected first query row");
                    }
                }
            }
            try (PreparedStatement second = wrapped.prepareStatement("SELECT ?");
                    ResultSet rs = second.executeQuery()) {
                if (!rs.next()) {
                    throw new AssertionError("Expected second query row");
                }
                secondValue = rs.getString(1);
            }
        }
        Assertions.assertNull(secondValue, "Reused statement should clear previous bound parameters.");
    }

    @Test
    void twoArgGeneratedKeysPrepareStatementReusesCachedStatement() throws Exception {
        final AtomicInteger prepares;
        prepares = new AtomicInteger();
        try (Connection wrapped = StatementCachingConnection.wrap(stubConnection(prepares, null))) {
            try (PreparedStatement first = wrapped.prepareStatement("SELECT 1", Statement.RETURN_GENERATED_KEYS)) {
                evaluate(first);
            }
            try (PreparedStatement second = wrapped.prepareStatement("SELECT 1", Statement.RETURN_GENERATED_KEYS)) {
                evaluate(second);
            }
        }
        Assertions.assertEquals(1, prepares.get(), "Generated-keys prepared statement should be cached.");
    }

    @Test
    void twoArgNonIntegerPrepareStatementBypassesCache() throws Exception {
        final AtomicInteger prepares;
        prepares = new AtomicInteger();
        try (Connection wrapped = StatementCachingConnection.wrap(stubConnection(prepares, null))) {
            try (PreparedStatement first = wrapped.prepareStatement("SELECT 1", new String[] {"id"})) {
                evaluate(first);
            }
            try (PreparedStatement second = wrapped.prepareStatement("SELECT 1", new String[] {"id"})) {
                evaluate(second);
            }
        }
        Assertions.assertEquals(2, prepares.get(), "Non-integer two-arg prepareStatement should bypass cache.");
    }

    @Test
    void threeArgPrepareStatementBypassesCache() throws Exception {
        final AtomicInteger prepares;
        prepares = new AtomicInteger();
        try (Connection wrapped = StatementCachingConnection.wrap(stubConnection(prepares, null))) {
            try (PreparedStatement first =
                    wrapped.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                evaluate(first);
            }
            try (PreparedStatement second =
                    wrapped.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                evaluate(second);
            }
        }
        Assertions.assertEquals(2, prepares.get(), "Three-arg prepareStatement should bypass cache.");
    }

    @Test
    void closeLogsWarningWhenCachedStatementCloseFails() throws Exception {
        final List<LogRecord> warnings;
        final Handler handler;
        final AtomicInteger prepares;
        warnings = new ArrayList<>();
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        CACHE_LOGGER.addHandler(handler);
        prepares = new AtomicInteger();
        try {
            try (Connection wrapped =
                    StatementCachingConnection.wrap(stubConnection(prepares, new SQLException("close boom")))) {
                try (PreparedStatement ps = wrapped.prepareStatement("SELECT 1")) {
                    evaluate(ps);
                }
            }
            Assertions.assertEquals(1, warnings.size(), "Close failure on cached statement should log one warning.");
        } finally {
            CACHE_LOGGER.removeHandler(handler);
        }
    }

    @Test
    void closeAttemptsEveryCachedStatementWhenOneCloseFails() throws Exception {
        final AtomicInteger closes;
        final AtomicInteger failures;
        closes = new AtomicInteger();
        failures = new AtomicInteger();
        try (Connection wrapped = StatementCachingConnection.wrap(closeTrackingConnection(closes, failures))) {
            try (PreparedStatement first = wrapped.prepareStatement("SELECT 1");
                    PreparedStatement second = wrapped.prepareStatement("SELECT 2")) {
                evaluate(first);
                evaluate(second);
            }
        }
        Assertions.assertEquals(2, closes.get(), "Both cached statements should be closed.");
        Assertions.assertEquals(1, failures.get(), "The failing statement close should be attempted once.");
    }

    @Test
    void invokePropagatesOriginalTargetFailures() throws Exception {
        final SQLException sql;
        final IllegalStateException runtime;
        final AssertionError error;
        sql = new SQLException("sql");
        runtime = new IllegalStateException("runtime");
        error = new AssertionError("error");
        try (Connection wrapped = StatementCachingConnection.wrap(failingConnection(sql))) {
            Assertions.assertSame(
                    sql,
                    Assertions.assertThrows(SQLException.class, () -> prepareAndClose(wrapped)),
                    "The target SQLException should escape unchanged.");
        }
        try (Connection wrapped = StatementCachingConnection.wrap(failingConnection(runtime))) {
            Assertions.assertSame(
                    runtime,
                    Assertions.assertThrows(IllegalStateException.class, () -> prepareAndClose(wrapped)),
                    "The target RuntimeException should escape unchanged.");
        }
        try (Connection wrapped = StatementCachingConnection.wrap(failingConnection(error))) {
            Assertions.assertSame(
                    error,
                    Assertions.assertThrows(AssertionError.class, () -> prepareAndClose(wrapped)),
                    "The target Error should escape unchanged.");
        }
    }

    @Test
    void preparedStatementInvocationPropagatesOriginalFailure() throws Exception {
        final SQLException failure;
        failure = new SQLException("execute");
        try (Connection wrapped = StatementCachingConnection.wrap(failingStatementConnection(failure));
                PreparedStatement statement = wrapped.prepareStatement("SELECT 1")) {
            Assertions.assertSame(
                    failure,
                    Assertions.assertThrows(SQLException.class, statement::executeQuery),
                    "The prepared statement SQLException should escape unchanged.");
        }
    }

    private static void prepareAndClose(final Connection wrapped) throws SQLException {
        try (PreparedStatement statement = wrapped.prepareStatement("SELECT 1")) {
            evaluate(statement);
        }
    }

    private static Connection closeTrackingConnection(final AtomicInteger closes, final AtomicInteger failures) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName())) {
                        return closeTrackingStatement("SELECT 1".equals(args[0]), closes, failures);
                    }
                    return null;
                });
    }

    private static PreparedStatement closeTrackingStatement(
            final boolean fail, final AtomicInteger closes, final AtomicInteger failures) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        closes.incrementAndGet();
                        if (fail) {
                            failures.incrementAndGet();
                            throw new SQLException("close boom");
                        }
                    }
                    return null;
                });
    }

    private static Connection failingConnection(final Throwable failure) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName())) {
                        throw failure;
                    }
                    return null;
                });
    }

    private static Connection failingStatementConnection(final SQLException failure) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName())) {
                        return Proxy.newProxyInstance(
                                PreparedStatement.class.getClassLoader(),
                                new Class<?>[] {PreparedStatement.class},
                                (p, m, a) -> {
                                    if ("executeQuery".equals(m.getName())) {
                                        throw failure;
                                    }
                                    return null;
                                });
                    }
                    return null;
                });
    }

    private static Connection stubConnection(
            final AtomicInteger prepares, final @Nullable SQLException closeStatementFailure) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName())) {
                        prepares.incrementAndGet();
                        return stubPreparedStatement(closeStatementFailure);
                    }
                    return null;
                });
    }

    private static PreparedStatement stubPreparedStatement(final @Nullable SQLException closeFailure) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) -> {
                    if ("close".equals(method.getName()) && closeFailure != null) {
                        throw closeFailure;
                    }
                    return null;
                });
    }

    private static @Nullable Object evaluate(final @Nullable Object value) {
        return value;
    }
}
