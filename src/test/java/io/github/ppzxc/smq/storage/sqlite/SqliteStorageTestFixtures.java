package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.TypeCasts.proxyOf;
import static io.github.ppzxc.smq.TypeCasts.requireType;

import io.github.ppzxc.smq.Durability;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;

final class SqliteStorageTestFixtures {

    private SqliteStorageTestFixtures() {}

    static SqliteStorage openFailingOnSecondInsert(final Path directory) {
        final AtomicInteger inserts;
        inserts = new AtomicInteger();
        return SqliteStorage.open(
                directory.resolve("atomic.db"),
                Durability.POWER_LOSS,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                (path, durability) -> failingConnection(path, durability, inserts));
    }

    private static Connection failingConnection(
            final Path path, final Durability durability, final AtomicInteger inserts) throws SQLException {
        return failingConnection(SqliteStorage.connect(path, durability), inserts);
    }

    private static Connection failingConnection(final Connection real, final AtomicInteger inserts) {
        return proxyOf(Connection.class, (proxy, method, args) -> {
            if ("close".equals(method.getName())) {
                real.close();
                return null;
            }
            try {
                final Object result;
                result = method.invoke(real, args);
                if (isMessageInsert(method, args)) {
                    return failingStatement(requireType(result, PreparedStatement.class), inserts);
                }
                return result;
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    private static boolean isMessageInsert(final Method method, final @Nullable Object @Nullable ... args) {
        return "prepareStatement".equals(method.getName())
                && args != null
                && args[0] instanceof String sql
                && sql.contains("INSERT INTO message");
    }

    private static PreparedStatement failingStatement(final PreparedStatement statement, final AtomicInteger inserts) {
        return proxyOf(PreparedStatement.class, (proxy, method, args) -> {
            if ("executeUpdate".equals(method.getName()) && inserts.incrementAndGet() == 2) {
                throw new SQLException("injected insert failure");
            }
            try {
                return method.invoke(statement, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }
}
