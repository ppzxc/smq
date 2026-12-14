package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class SqliteSigkillTest {

    private static final int RECEIVED_BEFORE_KILL = 200;

    @TempDir
    Path dir;

    @Test
    @Timeout(120)
    @DisplayName("쓰기 도중 SIGKILL 뒤 다시 열면 락이 풀려 있고 응답받은 발행이 남고 wal이 복구되며 shm이 없다")
    void recoversAcknowledgedPublishesAfterSigkill() throws IOException, InterruptedException {
        final Path db;
        final Path wal;
        final Path shm;
        final Path out;
        final LineCounter counter;
        final long received;
        db = dir.resolve("smq.db");
        wal = Path.of(db + "-wal");
        shm = Path.of(db + "-shm");
        out = dir.resolve("child.out");
        counter = new LineCounter(out);
        received = awaitAcknowledgedWritesThenKill(startWriter(db, out), counter);
        assertRecoveryState(received, db, wal, shm);
    }

    private static void assertRecoveryState(final long received, final Path db, final Path wal, final Path shm)
            throws IOException {
        assertTrue(received >= RECEIVED_BEFORE_KILL, "Received should be at least RECEIVED_BEFORE_KILL.");
        assertWalSurvivedCrash(wal, shm);
        assertRecoveredMessages(db, shm, received);
    }

    private static long awaitAcknowledgedWritesThenKill(final Process child, final LineCounter counter)
            throws IOException, InterruptedException {
        try {
            final long deadline;
            deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (counter.count() < RECEIVED_BEFORE_KILL + 1) {
                assertTrue(child.isAlive(), "자식이 발행 중에 끝났다");
                assertTrue(System.nanoTime() - deadline < 0, "자식이 제때 발행하지 못했다");
                Thread.sleep(5);
            }
            assertTrue(child.isAlive(), "자식이 강제 종료 전에 끝났다");
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(30, TimeUnit.SECONDS), "The child process should exit before the timeout.");
        }
        return counter.count() - 1;
    }

    private static void assertWalSurvivedCrash(final Path wal, final Path shm) throws IOException {
        assertTrue(Files.exists(wal) && Files.size(wal) > 0, "죽은 뒤 복구할 -wal이 남아 있어야 이 테스트가 복구를 본다");
        assertFalse(Files.exists(shm), "처음부터 -shm 없이 열었으므로 죽은 뒤에도 없다");
    }

    private static void assertRecoveredMessages(final Path db, final Path shm, final long received) {
        try (Smq reopened = Smq.sqlite(db).open()) {
            final long remaining;
            final String counts;
            remaining = reopened.declare("q", QueueOptions.defaults()).counts().ready();
            counts = "remaining=" + remaining + " received=" + received;
            assertTrue(remaining >= received, counts);
            assertTrue(remaining <= received + 1, counts);
            assertFalse(Files.exists(shm), "복구한 뒤에도 -shm이 생기지 않는다");
        }
        assertFalse(Files.exists(shm), "Shared memory file should not exist.");
    }

    private static final class LineCounter {

        private final Path file;

        private long offset;

        private long lines;

        LineCounter(final Path file) {
            this.file = file;
        }

        long count() throws IOException {
            try (SeekableByteChannel ch = Files.newByteChannel(file)) {
                final ByteBuffer buf;
                int n;
                ch.position(offset);
                buf = ByteBuffer.allocate(8192);
                n = ch.read(buf);
                while (n > 0) {
                    for (int i = 0; i < n; i++) {
                        if (buf.get(i) == '\n') {
                            lines++;
                        }
                    }
                    offset += n;
                    buf.clear();
                    n = ch.read(buf);
                }
            }
            return lines;
        }
    }

    private Process startWriter(final Path db, final Path out) throws IOException {
        final String java;
        java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new ProcessBuilder(
                        java,
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        SigkillWriterMain.class.getName(),
                        db.toString())
                .redirectOutput(out.toFile())
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
    }
}
