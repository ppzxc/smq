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
