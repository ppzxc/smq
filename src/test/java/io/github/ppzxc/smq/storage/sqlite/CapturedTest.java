package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.IOException;
import java.sql.SQLException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class CapturedTest {

    @Test
    void capturesSuccessfulValue() {
        final Captured<Integer> captured;
        captured = Captured.of(() -> 42);
        Assertions.assertEquals(42, captured.value(), "Value should match the expected value.");
        Assertions.assertNull(captured.failure(), "Failure should be absent.");
    }

    @Test
    void capturesCheckedFailure() {
        final IOException failure;
        final Captured<Object> captured;
        failure = new IOException("boom");
        captured = Captured.of(() -> {
            throw failure;
        });
        Assertions.assertNull(captured.value(), "Value should be absent.");
        Assertions.assertSame(failure, captured.failure(), "Failure should match the expected instance.");
    }

    @Test
    void comparesFailureIdentity() {
        final Throwable first;
        final Throwable second;
        first = new IllegalStateException("first");
        second = new IllegalStateException("second");
        Assertions.assertFalse(
                Captured.differentFailures(first, first), "The same failure instance should be identical.");
        Assertions.assertTrue(
                Captured.differentFailures(first, second), "Distinct failure instances should be different.");
    }

    @Test
    void rethrowsRuntimeFailureUnchanged() {
        final IllegalStateException failure;
        failure = new IllegalStateException("runtime");
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(IllegalStateException.class, () -> Captured.rethrowUnchecked(failure)),
                "Runtime failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsErrorUnchanged() {
        final AssertionError failure;
        failure = new AssertionError("error");
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(AssertionError.class, () -> Captured.rethrowUnchecked(failure)),
                "Error should be rethrown unchanged.");
    }

    @Test
    void rethrowsSqlFailure() throws SQLException {
        final SQLException failure;
        failure = new SQLException("sql");
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(SQLException.class, () -> Captured.rethrowFailure(failure)),
                "SQL failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsRuntimeFailureThroughFailurePath() {
        final IllegalStateException failure;
        failure = new IllegalStateException("runtime");
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(IllegalStateException.class, () -> Captured.rethrowFailure(failure)),
                "Runtime failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsErrorThroughFailurePath() {
        final AssertionError failure;
        failure = new AssertionError("error");
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(AssertionError.class, () -> Captured.rethrowFailure(failure)),
                "Error should be rethrown unchanged.");
    }

    @Test
    void wrapsCheckedFailureFromFailurePath() {
        final IOException failure;
        final SmqStorageException thrown;
        failure = new IOException("checked");
        thrown = Assertions.assertThrows(
                SmqStorageException.class,
                () -> Captured.rethrowFailure(failure),
                "Checked failure should be wrapped.");
        Assertions.assertSame(failure, thrown.getCause(), "Wrapped failure should retain its cause.");
    }

    @Test
    void wrapsOtherFailures() {
        final IOException failure;
        final SmqStorageException thrown;
        failure = new IOException("checked");
        thrown = Assertions.assertThrows(
                SmqStorageException.class,
                () -> Captured.rethrowUnchecked(failure),
                "Checked failure should be wrapped.");
        Assertions.assertSame(failure, thrown.getCause(), "Wrapped failure should retain its cause.");
    }
}
