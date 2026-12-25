package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;
import static io.github.ppzxc.smq.TypeCasts.proxyOf;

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
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class StatementCachingConnectionTest {

    private static final Logger CACHE_LOGGER = Logger.getLogger(StatementCachingConnection.class.getName());

    @Test
    void reusedStatementClearsBoundParameters() throws SQLException {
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
    void statementFinalizedByFullDatabaseIsPreparedAgain() throws SQLException {
        try (Connection raw = DriverManager.getConnection("jdbc:sqlite::memory:");
                Connection wrapped = StatementCachingConnection.wrap(raw);
                Statement s = raw.createStatement()) {
            s.execute("CREATE TABLE t (b BLOB)");
            s.execute("PRAGMA max_page_count = 1");
            evaluate(captureThrowable(() -> insertBlob(wrapped, 200_000)));
            s.execute("PRAGMA max_page_count = 1000000");
            Assertions.assertEquals(
                    1, insertBlob(wrapped, 1), "The same SQL should work again once the database has space.");
        }
    }

    @Test
    void twoArgGeneratedKeysPrepareStatementReusesCachedStatement() throws SQLException {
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
    void twoArgNonIntegerPrepareStatementBypassesCache() throws SQLException {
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
    void threeArgPrepareStatementBypassesCache() throws SQLException {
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
    void closeLogsWarningWhenCachedStatementCloseFails() throws SQLException {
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
    void closeAttemptsEveryCachedStatementWhenOneCloseFails() throws SQLException {
        final AtomicInteger closes;
        closes = new AtomicInteger();
        closeTwoCachedStatements(closes, new AtomicInteger());
        Assertions.assertEquals(2, closes.get(), "Both cached statements should be closed.");
    }

    @Test
    void closeAttemptsFailingCachedStatementOnce() throws SQLException {
        final AtomicInteger failures;
        failures = new AtomicInteger();
        closeTwoCachedStatements(new AtomicInteger(), failures);
        Assertions.assertEquals(1, failures.get(), "The failing statement close should be attempted once.");
    }

    @ParameterizedTest
    @MethodSource("targetFailures")
    void invokePropagatesOriginalTargetFailures(final Throwable failure, final String message) throws SQLException {
        try (Connection wrapped = StatementCachingConnection.wrap(failingConnection(failure))) {
            Assertions.assertSame(failure, captureThrowable(() -> prepareAndClose(wrapped)), message);
        }
    }

    @Test
    void preparedStatementInvocationPropagatesOriginalFailure() throws SQLException {
        final SQLException failure;
        failure = new SQLException("execute");
        try (Connection wrapped = StatementCachingConnection.wrap(failingStatementConnection(failure));
                PreparedStatement statement = wrapped.prepareStatement("SELECT 1")) {
            Assertions.assertSame(
                    failure,
                    captureThrowable(statement::executeQuery),
                    "The prepared statement SQLException should escape unchanged.");
        }
    }

    private static Stream<Arguments> targetFailures() {
        return Stream.of(
                Arguments.of(new SQLException("sql"), "The target SQLException should escape unchanged."),
                Arguments.of(
                        new IllegalStateException("runtime"), "The target RuntimeException should escape unchanged."),
                Arguments.of(new AssertionError("error"), "The target Error should escape unchanged."));
    }

    private static int insertBlob(final Connection connection, final int size) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("INSERT INTO t VALUES (?)")) {
            ps.setBytes(1, new byte[size]);
            return ps.executeUpdate();
        }
    }

    private static void closeTwoCachedStatements(final AtomicInteger closes, final AtomicInteger failures)
            throws SQLException {
        try (Connection wrapped = StatementCachingConnection.wrap(closeTrackingConnection(closes, failures))) {
            try (PreparedStatement first = wrapped.prepareStatement("SELECT 1");
                    PreparedStatement second = wrapped.prepareStatement("SELECT 2")) {
                evaluate(first);
                evaluate(second);
            }
        }
    }

    private static void prepareAndClose(final Connection wrapped) throws SQLException {
        try (PreparedStatement statement = wrapped.prepareStatement("SELECT 1")) {
            evaluate(statement);
        }
    }

    private static Connection closeTrackingConnection(final AtomicInteger closes, final AtomicInteger failures) {
        return proxyOf(Connection.class, (proxy, method, args) -> {
            if ("prepareStatement".equals(method.getName())) {
                return closeTrackingStatement("SELECT 1".equals(args[0]), closes, failures);
            }
            return null;
        });
    }

    private static PreparedStatement closeTrackingStatement(
            final boolean fail, final AtomicInteger closes, final AtomicInteger failures) {
        return proxyOf(PreparedStatement.class, (proxy, method, args) -> {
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
        return proxyOf(Connection.class, (proxy, method, args) -> {
            if ("prepareStatement".equals(method.getName())) {
                throw failure;
            }
            return null;
        });
    }

    private static Connection failingStatementConnection(final SQLException failure) {
        return proxyOf(Connection.class, (proxy, method, args) -> {
            if ("prepareStatement".equals(method.getName())) {
                return proxyOf(PreparedStatement.class, (p, m, a) -> {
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
        return proxyOf(Connection.class, (proxy, method, args) -> {
            if ("prepareStatement".equals(method.getName())) {
                prepares.incrementAndGet();
                return stubPreparedStatement(closeStatementFailure);
            }
            return null;
        });
    }

    private static PreparedStatement stubPreparedStatement(final @Nullable SQLException closeFailure) {
        return proxyOf(PreparedStatement.class, (proxy, method, args) -> {
            if ("close".equals(method.getName()) && closeFailure != null) {
                throw closeFailure;
            }
            return null;
        });
    }
}
