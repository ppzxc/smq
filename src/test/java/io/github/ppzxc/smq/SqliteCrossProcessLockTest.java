package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;
import static java.util.Objects.requireNonNull;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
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
        child = startHolder(db);
        try {
            final Throwable assertionValue1;
            assertionValue1 = captureThrowable(() -> Smq.sqlite(db).open());
            Assertions.assertInstanceOf(
                    StorageLockedException.class, assertionValue1, "Open should throw StorageLockedException.");
        } finally {
            child.destroyForcibly();
            evaluate(child.waitFor(Duration.ofSeconds(30L)));
        }
        try (Smq reopenedResource = Smq.sqlite(db).open()) {
            evaluate(reopenedResource);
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
        child = startHolder(db);
        try {
            evaluate(captureThrowable(() -> Smq.sqlite(db).open()));
        } finally {
            final boolean assertionValue2Argument1;
            child.destroyForcibly();
            assertionValue2Argument1 = child.waitFor(Duration.ofSeconds(30L));
            Assertions.assertTrue(assertionValue2Argument1, "The child process should exit before the timeout.");
        }
        try (Smq reopenedResource = Smq.sqlite(db).open()) {
            evaluate(reopenedResource);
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
        child = startHolder(db);
        try {
            evaluate(captureThrowable(() -> Smq.sqlite(db).open()));
        } finally {
            child.destroyForcibly();
            evaluate(child.waitFor(Duration.ofSeconds(30L)));
        }
        try (Smq reopened = Smq.sqlite(db).open()) {
            Assertions.assertNotNull(reopened, "Reopened should be present.");
        }
    }

    @Test
    @Timeout(60L)
    @DisplayName("같은 JVM의 둘째 열기를 거부해도 다른 프로세스는 닫을 때까지 락 파일을 잠글 수 없다")
    void rejectedSecondOpenKeepsTheOsLockUntilClose() throws IOException, InterruptedException {
        final Path db;
        final List<Object> whileOpen;
        db = this.dir.resolve("smq.db");
        try (Smq first = Smq.sqlite(db).open()) {
            evaluate(first);
            whileOpen = reopenAndProbe(db, db);
        }
        Assertions.assertEquals(
                List.of(List.of(StorageLockedException.class, "HELD"), "FREE"),
                List.of(whileOpen, probe(db)),
                "Another process should lock the file only after the storage closes.");
    }

    @Test
    @Timeout(60L)
    @DisplayName("심볼릭 링크 디렉터리로 다시 열어도 거부하고 OS 락을 유지한다")
    void openThroughASymbolicLinkIsRejectedAndKeepsTheOsLock() throws IOException, InterruptedException {
        final Path real;
        final Path link;
        final Path db;
        real = Files.createDirectory(this.dir.resolve("real"));
        link = SqliteSnapshotTest.symlink(this.dir.resolve("link"), real);
        db = real.resolve("smq.db");
        try (Smq first = Smq.sqlite(db).open()) {
            evaluate(first);
            Assertions.assertEquals(
                    List.of(StorageLockedException.class, "HELD"),
                    reopenAndProbe(link.resolve("smq.db"), db),
                    "Opening through a link should be rejected without dropping the lock.");
        }
    }

    @Test
    @Timeout(60L)
    @DisplayName("이미 닫은 저장소를 다시 닫아도 새로 연 저장소의 OS 락을 유지한다")
    void closingAClosedStorageAgainKeepsTheOsLockOfANewerOne() throws IOException, InterruptedException {
        final Path db;
        db = this.dir.resolve("smq.db");
        try (Smq old = Smq.sqlite(db).open()) {
            old.close();
            try (Smq newer = Smq.sqlite(db).open()) {
                evaluate(newer);
                old.close();
                Assertions.assertEquals(
                        List.of(StorageLockedException.class, "HELD"),
                        reopenAndProbe(db, db),
                        "A repeated close should not release the lock of a newer storage.");
            }
        }
    }

    private static List<Object> reopenAndProbe(final Path reopened, final Path db)
            throws IOException, InterruptedException {
        final Throwable rejection;
        rejection = captureThrowable(() -> Smq.sqlite(reopened).open());
        return List.of(rejection.getClass(), probe(db));
    }

    private static String probe(final Path db) throws IOException, InterruptedException {
        final Process p;
        final String state;
        p = start(LockProbeMain.class, Path.of(db + ".lock"));
        try (BufferedReader in = p.inputReader(StandardCharsets.UTF_8)) {
            state = requireNonNull(in.readLine());
        }
        evaluate(p.waitFor(Duration.ofSeconds(30L)));
        return state;
    }

    private static Process startHolder(final Path db) throws IOException {
        final Process p;
        p = start(LockHolderMain.class, db);
        try (BufferedReader in =
                new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
            Assertions.assertEquals("READY", in.readLine(), "Read line should match the expected value.");
        }
        return p;
    }

    private static Process start(final Class<?> main, final Path argument) throws IOException {
        final String java;
        java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new ProcessBuilder(
                        java,
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        main.getName(),
                        argument.toString())
                .redirectError(Redirect.INHERIT)
                .start();
    }
}
