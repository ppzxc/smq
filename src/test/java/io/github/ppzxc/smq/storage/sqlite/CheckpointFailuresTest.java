package io.github.ppzxc.smq.storage.sqlite;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CheckpointFailuresTest {

    private static final Path FILE = Path.of("test.db-wal");

    private final AtomicLong size = new AtomicLong();

    private final AtomicReference<Throwable> reported = new AtomicReference<>();

    @ParameterizedTest
    @MethodSource("sqlOrRuntimeCases")
    void classifiesSqlOrRuntimeFailures(final Throwable failure, final boolean expected, final String message) {
        Assertions.assertEquals(expected, CheckpointFailures.isSqlOrRuntime(failure), message);
    }

    @ParameterizedTest
    @MethodSource("ioOrRuntimeCases")
    void classifiesIoOrRuntimeFailures(final Throwable failure, final boolean expected, final String message) {
        Assertions.assertEquals(expected, CheckpointFailures.isIoOrRuntime(failure), message);
    }

    @Test
    void recognizesMissingFile() {
        Assertions.assertTrue(
                CheckpointFailures.isMissingFile(new NoSuchFileException("missing")),
                "Missing file should be recognized.");
    }

    @Test
    void readsSizeFromReader() {
        Assertions.assertEquals(
                42L,
                CheckpointFailures.readSize(ignored -> 42L, FILE, CheckpointFailuresTest::unexpectedReport),
                "Size should match the reader result.");
    }

    @Test
    void readsMissingFileAsZeroSize() {
        Assertions.assertEquals(
                0L,
                CheckpointFailures.readSize(
                        ignored -> {
                            throw new NoSuchFileException("missing");
                        },
                        FILE,
                        CheckpointFailuresTest::unexpectedReport),
                "Missing WAL should have size zero.");
    }

    @Test
    void ioSizeFailureProducesNoSize() {
        Assertions.assertNull(
                CheckpointFailures.readSize(CheckpointFailuresTest::throwIo, FILE, this.reported::set),
                "I/O failure should produce no size.");
    }

    @Test
    void reportsIoSizeFailure() {
        CheckpointFailures.readSize(CheckpointFailuresTest::throwIo, FILE, this.reported::set);
        Assertions.assertInstanceOf(IOException.class, this.reported.get(), "I/O failure should be reported.");
    }

    @Test
    void runtimeSizeFailureProducesNoSize() {
        Assertions.assertNull(
                CheckpointFailures.readSize(CheckpointFailuresTest::throwRuntime, FILE, this.reported::set),
                "Runtime failure should produce no size.");
    }

    @Test
    void reportsRuntimeSizeFailure() {
        CheckpointFailures.readSize(CheckpointFailuresTest::throwRuntime, FILE, this.reported::set);
        Assertions.assertInstanceOf(
                IllegalStateException.class, this.reported.get(), "Runtime failure should be reported.");
    }

    @Test
    void errorEscapesSizeRead() {
        Assertions.assertThrows(
                AssertionError.class,
                () -> CheckpointFailures.readSize(CheckpointFailuresTest::throwError, FILE, this.reported::set),
                "Error should escape unchanged.");
    }

    @Test
    void capsSizeAfterRestartAtKeepThreshold() {
        CheckpointFailures.readSizeAfterRestart(ignored -> 100L, FILE, 40L, this.size::set, this.reported::set);
        Assertions.assertEquals(40L, this.size.get(), "Size should be capped at the keep threshold.");
    }

    @Test
    void reportsIoFailureAfterRestart() {
        CheckpointFailures.readSizeAfterRestart(
                CheckpointFailuresTest::throwIo, FILE, 40L, this.size::set, this.reported::set);
        Assertions.assertInstanceOf(IOException.class, this.reported.get(), "I/O failure should be reported.");
    }

    @Test
    void errorEscapesSizeReadAfterRestart() {
        Assertions.assertThrows(
                AssertionError.class,
                () -> CheckpointFailures.readSizeAfterRestart(
                        CheckpointFailuresTest::throwError, FILE, 40L, this.size::set, this.reported::set),
                "Error should escape unchanged.");
    }

    private static Stream<Arguments> sqlOrRuntimeCases() {
        return Stream.of(
                Arguments.of(new SQLException("sql"), true, "SQL failure should be retryable."),
                Arguments.of(new IllegalStateException("runtime"), true, "Runtime failure should be retryable."),
                Arguments.of(new AssertionError("error"), false, "Error should not be retryable."));
    }

    private static Stream<Arguments> ioOrRuntimeCases() {
        return Stream.of(
                Arguments.of(new IOException("io"), true, "I/O failure should be retryable."),
                Arguments.of(new IllegalStateException("runtime"), true, "Runtime failure should be retryable."),
                Arguments.of(new AssertionError("error"), false, "Error should not be retryable."));
    }

    private static void unexpectedReport(final Throwable ignored) {
        Assertions.fail("unexpected");
    }

    private static long throwIo(final Path ignored) throws IOException {
        throw new IOException("io");
    }

    private static long throwRuntime(final Path ignored) {
        throw new IllegalStateException("runtime");
    }

    private static long throwError(final Path ignored) {
        throw new AssertionError("error");
    }
}
