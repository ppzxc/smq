package io.github.ppzxc.smq.storage.sqlite;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class CheckpointFailuresTest {

    @Test
    void classifiesFailureKinds() {
        Assertions.assertTrue(
                CheckpointFailures.isSqlOrRuntime(new SQLException("sql")), "SQL failure should be retryable.");
        Assertions.assertTrue(
                CheckpointFailures.isSqlOrRuntime(new IllegalStateException("runtime")),
                "Runtime failure should be retryable.");
        Assertions.assertFalse(
                CheckpointFailures.isSqlOrRuntime(new AssertionError("error")), "Error should not be retryable.");
        Assertions.assertTrue(
                CheckpointFailures.isIoOrRuntime(new IOException("io")), "I/O failure should be retryable.");
        Assertions.assertTrue(
                CheckpointFailures.isIoOrRuntime(new IllegalStateException("runtime")),
                "Runtime failure should be retryable.");
        Assertions.assertFalse(
                CheckpointFailures.isIoOrRuntime(new AssertionError("error")), "Error should not be retryable.");
        Assertions.assertTrue(
                CheckpointFailures.isMissingFile(new NoSuchFileException("missing")),
                "Missing file should be recognized.");
    }

    @Test
    void readsSizeAndMissingFile() {
        final Path file;
        file = Path.of("test.db-wal");
        Assertions.assertEquals(
                42L,
                CheckpointFailures.readSize(ignored -> 42L, file, failure -> Assertions.fail("unexpected")),
                "Size should match the reader result.");
        Assertions.assertEquals(
                0L,
                CheckpointFailures.readSize(
                        ignored -> {
                            throw new NoSuchFileException("missing");
                        },
                        file,
                        failure -> Assertions.fail("unexpected")),
                "Missing WAL should have size zero.");
    }

    @Test
    void reportsIoAndRuntimeSizeFailures() {
        final AtomicReference<Throwable> reported;
        final Path file;
        reported = new AtomicReference<>();
        file = Path.of("test.db-wal");
        Assertions.assertNull(
                CheckpointFailures.readSize(
                        ignored -> {
                            throw new IOException("io");
                        },
                        file,
                        reported::set),
                "I/O failure should produce no size.");
        Assertions.assertInstanceOf(IOException.class, reported.get(), "I/O failure should be reported.");
        Assertions.assertNull(
                CheckpointFailures.readSize(
                        ignored -> {
                            throw new IllegalStateException("runtime");
                        },
                        file,
                        reported::set),
                "Runtime failure should produce no size.");
        Assertions.assertInstanceOf(IllegalStateException.class, reported.get(), "Runtime failure should be reported.");
        Assertions.assertThrows(
                AssertionError.class,
                () -> CheckpointFailures.readSize(
                        ignored -> {
                            throw new AssertionError("error");
                        },
                        file,
                        reported::set),
                "Error should escape unchanged.");
    }

    @Test
    void readsSizeAfterRestart() {
        final AtomicLong size;
        final AtomicReference<Throwable> reported;
        final Path file;
        size = new AtomicLong();
        reported = new AtomicReference<>();
        file = Path.of("test.db-wal");
        CheckpointFailures.readSizeAfterRestart(ignored -> 100L, file, 40L, size::set, reported::set);
        Assertions.assertEquals(40L, size.get(), "Size should be capped at the keep threshold.");
        CheckpointFailures.readSizeAfterRestart(
                ignored -> {
                    throw new IOException("io");
                },
                file,
                40L,
                size::set,
                reported::set);
        Assertions.assertInstanceOf(IOException.class, reported.get(), "I/O failure should be reported.");
        Assertions.assertThrows(
                AssertionError.class,
                () -> CheckpointFailures.readSizeAfterRestart(
                        ignored -> {
                            throw new AssertionError("error");
                        },
                        file,
                        40L,
                        size::set,
                        reported::set),
                "Error should escape unchanged.");
    }
}
