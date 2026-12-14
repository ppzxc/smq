package io.github.ppzxc.smq;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class SqliteCrossProcessLockTest {

    @TempDir
    Path dir;

    @Test
    @Timeout(60L)
    @DisplayName("다른 JVM이 쥔 파일은 열 수 없고 그 JVM이 죽으면 다시 열 수 있다 — check 1")
    void filesHeldByAnotherJVMCannotBeOpenedButTheyCanBeOpenedAgainOnceThatJVMTerminatesCheck1()
            throws IOException, InterruptedException {
        final Path db;
        final Process child;
        db = this.dir.resolve("smq.db");
        child = this.startHolder(db);
        try {
            final Throwable assertionValue1;
            assertionValue1 = captureThrowable(() -> Smq.sqlite(db).open());
            Assertions.assertInstanceOf(
                    StorageLockedException.class, assertionValue1, "Open should throw StorageLockedException.");
        } finally {
            child.destroyForcibly();
            evaluate(child.waitFor(30L, TimeUnit.SECONDS));
        }
        try (Smq reopenedResource = Smq.sqlite(db).open()) {
            evaluate(reopenedResource != null);
        }
    }

    @Test
    @Timeout(60L)
    @DisplayName("다른 JVM이 쥔 파일은 열 수 없고 그 JVM이 죽으면 다시 열 수 있다 — check 2")
    void filesHeldByAnotherJVMCannotBeOpenedButTheyCanBeOpenedAgainOnceThatJVMTerminatesCheck2()
            throws IOException, InterruptedException {
        final Path db;
        final Process child;
        db = this.dir.resolve("smq.db");
        child = this.startHolder(db);
        try {
            evaluate(captureThrowable(() -> Smq.sqlite(db).open()));
        } finally {
            final boolean assertionValue2Argument1;
            child.destroyForcibly();
            assertionValue2Argument1 = child.waitFor(30L, TimeUnit.SECONDS);
            Assertions.assertTrue(assertionValue2Argument1, "The child process should exit before the timeout.");
        }
        try (Smq reopenedResource = Smq.sqlite(db).open()) {
            evaluate(reopenedResource != null);
        }
    }

    @Test
    @Timeout(60L)
    @DisplayName("다른 JVM이 쥔 파일은 열 수 없고 그 JVM이 죽으면 다시 열 수 있다 — check 3")
    void filesHeldByAnotherJVMCannotBeOpenedButTheyCanBeOpenedAgainOnceThatJVMTerminatesCheck3()
            throws IOException, InterruptedException {
        final Path db;
        final Process child;
        db = this.dir.resolve("smq.db");
        child = this.startHolder(db);
        try {
            evaluate(captureThrowable(() -> Smq.sqlite(db).open()));
        } finally {
            child.destroyForcibly();
            evaluate(child.waitFor(30L, TimeUnit.SECONDS));
        }
        try (Smq reopened = Smq.sqlite(db).open()) {
            Assertions.assertNotNull(reopened, "Reopened should be present.");
        }
    }

    private Process startHolder(final Path db) throws IOException {
        final String java;
        final Process p;
        java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        p = new ProcessBuilder(
                        java,
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        LockHolderMain.class.getName(),
                        db.toString())
                .redirectError(Redirect.INHERIT)
                .start();
        try (BufferedReader in =
                new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
            Assertions.assertEquals("READY", in.readLine(), "Read line should match the expected value.");
        }
        return p;
    }

    private static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }

    private static @Nullable Object evaluate(final @Nullable Object value) {
        return value;
    }
}
