package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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

    @Test
    @Timeout(60)
    @DisplayName("ACK한 정산은 SIGKILL 뒤 다시 열어도 메시지가 남아 있지 않다")
    void acknowledgedAckSurvivesSigkill() throws IOException, InterruptedException {
        final Path db;
        final Path out;
        final long acknowledged;
        db = dir.resolve("ack.db");
        out = dir.resolve("ack-child.out");
        acknowledged = awaitAcknowledgedSettlementThenKill(startWriter(db, out, "ack"), new LineCounter(out));
        try (Smq reopened = Smq.sqlite(db).open()) {
            assertEquals(
                    List.of(1L, new QueueCounts(0L, 0L, 0L)),
                    List.of(acknowledged, reopened.queue("q").counts()),
                    "Acknowledged settlements and counts should match the expected value.");
        }
    }

    @Test
    @Timeout(60)
    @DisplayName("NACK한 정산은 SIGKILL 뒤 다시 열어도 메시지가 준비 상태로 남는다")
    void acknowledgedNackSurvivesSigkill() throws IOException, InterruptedException {
        final Path db;
        final Path out;
        final long acknowledged;
        db = dir.resolve("nack.db");
        out = dir.resolve("nack-child.out");
        acknowledged = awaitAcknowledgedSettlementThenKill(startWriter(db, out, "nack"), new LineCounter(out));
        try (Smq reopened = Smq.sqlite(db).open()) {
            final Chunk chunk;
            chunk = reopened.queue("q").pull(1, Duration.ZERO);
            assertEquals(
                    List.of(1L, 1, "nack"),
                    List.of(
                            acknowledged,
                            chunk.messages().size(),
                            new String(chunk.messages().getFirst().payload().toByteArray(), StandardCharsets.UTF_8)),
                    "Acknowledged settlements and the redelivered message should match the expected value.");
        }
    }

    @Test
    @Timeout(60)
    @DisplayName("reject한 정산은 SIGKILL 뒤 다시 열어도 메시지가 dead letter 큐에 있다")
    void acknowledgedRejectSurvivesSigkill() throws IOException, InterruptedException {
        final Path db;
        final Path out;
        final long acknowledged;
        db = dir.resolve("reject.db");
        out = dir.resolve("reject-child.out");
        acknowledged = awaitAcknowledgedSettlementThenKill(startWriter(db, out, "reject"), new LineCounter(out));
        try (Smq reopened = Smq.sqlite(db).open()) {
            final Chunk chunk;
            chunk = reopened.queue("q.dead").pull(1, Duration.ZERO);
            assertEquals(
                    List.of(1L, new QueueCounts(0L, 0L, 0L), 1, "reject"),
                    List.of(
                            acknowledged,
                            reopened.queue("q").counts(),
                            chunk.messages().size(),
                            new String(chunk.messages().getFirst().payload().toByteArray(), StandardCharsets.UTF_8)),
                    "Acknowledged settlements, counts, and the dead letter should match the expected value.");
        }
    }

    private static void assertRecoveryState(final long received, final Path db, final Path wal, final Path shm)
            throws IOException {
        assertTrue(received >= RECEIVED_BEFORE_KILL, "Received should be at least RECEIVED_BEFORE_KILL.");
        assertWalSurvivedCrash(wal, shm);
        assertRecoveredMessages(db, shm, received);
    }

    private static long awaitAcknowledgedWritesThenKill(final Process child, final LineCounter counter)
            throws IOException, InterruptedException {
        return awaitLinesThenKill(child, counter, RECEIVED_BEFORE_KILL + 1) - 1;
    }

    private static long awaitAcknowledgedSettlementThenKill(final Process child, final LineCounter counter)
            throws IOException, InterruptedException {
        return awaitLinesThenKill(child, counter, 2L) - 1;
    }

    private static long awaitLinesThenKill(final Process child, final LineCounter counter, final long lines)
            throws IOException, InterruptedException {
        try {
            final long deadline;
            deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (counter.count() < lines) {
                assertTrue(child.isAlive(), "자식이 응답을 쓰기 전에 끝났다");
                assertTrue(System.nanoTime() - deadline < 0, "자식이 제때 응답을 쓰지 못했다");
                Thread.sleep(Duration.ofMillis(5));
            }
            assertTrue(child.isAlive(), "자식이 강제 종료 전에 끝났다");
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(Duration.ofSeconds(30)), "The child process should exit before the timeout.");
        }
        return counter.count();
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

    private static Process startWriter(final Path db, final Path out, final String... modes) throws IOException {
        final String java;
        final List<String> command;
        java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        command = new ArrayList<>();
        command.add(java);
        command.add("--enable-native-access=ALL-UNNAMED");
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(SigkillWriterMain.class.getName());
        command.add(db.toString());
        command.addAll(List.of(modes));
        return new ProcessBuilder(command)
                .redirectOutput(out.toFile())
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
    }
}
