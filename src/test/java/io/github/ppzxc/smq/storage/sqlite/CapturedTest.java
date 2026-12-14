package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.SmqStorageException;
import java.io.IOException;
import java.sql.SQLException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

class CapturedTest {

    @Test
    void capturesSuccessfulValue() {
        final Captured<Integer> captured;
        captured = Captured.of(() -> 42);
        Assertions.assertEquals(
                new Captured<>(42, null),
                captured,
                "Value should match the expected value and failure should be absent.");
    }

    @Test
    void capturesCheckedFailure() {
        final IOException failure;
        final Captured<Object> captured;
        failure = new IOException("boom");
        captured = Captured.of(() -> {
            throw failure;
        });
        Assertions.assertEquals(
                new Captured<>(null, failure),
                captured,
                "Value should be absent and failure should match the expected instance.");
    }

    @Test
    void treatsSameFailureInstanceAsIdentical() {
        final Throwable first;
        first = new IllegalStateException("first");
        Assertions.assertFalse(
                Captured.differentFailures(first, first), "The same failure instance should be identical.");
    }

    @Test
    void treatsDistinctFailureInstancesAsDifferent() {
        final Throwable first;
        final Throwable second;
        first = new IllegalStateException("first");
        second = new IllegalStateException("second");
        Assertions.assertTrue(
                Captured.differentFailures(first, second), "Distinct failure instances should be different.");
    }

    @Test
    void rethrowsRuntimeFailureUnchanged() {
        final IllegalStateException failure;
        failure = new IllegalStateException("runtime");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowUnchecked(failure)),
                "Runtime failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsErrorUnchanged() {
        final AssertionError failure;
        failure = new AssertionError("error");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowUnchecked(failure)),
                "Error should be rethrown unchanged.");
    }

    @Test
    void rethrowsSqlFailure() throws SQLException {
        final SQLException failure;
        failure = new SQLException("sql");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowFailure(failure)),
                "SQL failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsRuntimeFailureThroughFailurePath() {
        final IllegalStateException failure;
        failure = new IllegalStateException("runtime");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowFailure(failure)),
                "Runtime failure should be rethrown unchanged.");
    }

    @Test
    void rethrowsErrorThroughFailurePath() {
        final AssertionError failure;
        failure = new AssertionError("error");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowFailure(failure)),
                "Error should be rethrown unchanged.");
    }

    @Test
    void wrapsCheckedFailureFromFailurePath() {
        final IOException failure;
        failure = new IOException("checked");
        Assertions.assertThrows(
                SmqStorageException.class,
                () -> Captured.rethrowFailure(failure),
                "Checked failure should be wrapped.");
    }

    @Test
    void wrappedCheckedFailureFromFailurePathRetainsCause() {
        final IOException failure;
        failure = new IOException("checked");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowFailure(failure)).getCause(),
                "Wrapped failure should retain its cause.");
    }

    @Test
    void wrapsOtherFailures() {
        final IOException failure;
        failure = new IOException("checked");
        Assertions.assertThrows(
                SmqStorageException.class,
                () -> Captured.rethrowUnchecked(failure),
                "Checked failure should be wrapped.");
    }

    @Test
    void wrappedOtherFailureRetainsCause() {
        final IOException failure;
        failure = new IOException("checked");
        Assertions.assertSame(
                failure,
                captureThrowable(() -> Captured.rethrowUnchecked(failure)).getCause(),
                "Wrapped failure should retain its cause.");
    }

    private static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }
}
