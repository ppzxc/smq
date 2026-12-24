package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Order(1)
class ProcessOutputTest {

    @TempDir
    Path dir;

    private static final class RecordingOutputStream extends OutputStream {

        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final List<String> flushedSnapshots = new ArrayList<>();
        private int unflushedBytes;

        @Override
        public void write(final int b) {
            buffer.write(b);
            unflushedBytes++;
        }

        @Override
        public void write(final byte[] b, final int off, final int len) {
            buffer.write(b, off, len);
            unflushedBytes += len;
        }

        @Override
        public void flush() throws IOException {
            buffer.flush();
            flushedSnapshots.add(buffer.toString(StandardCharsets.UTF_8));
            unflushedBytes = 0;
        }

        @Override
        public void close() throws IOException {
            buffer.close();
        }

        List<String> flushedSnapshots() {
            return List.copyOf(flushedSnapshots);
        }

        int unflushedBytes() {
            return unflushedBytes;
        }

        String utf8() {
            return buffer.toString(StandardCharsets.UTF_8);
        }
    }

    private record LockObservation(String written, List<String> flushedSnapshots, boolean locked) {}

    private static final class ObservationInputStream extends InputStream {

        private final Path db;
        private final RecordingOutputStream out;
        private String written = "";
        private List<String> flushedSnapshots = List.of();
        private boolean locked;

        ObservationInputStream(final Path db, final RecordingOutputStream out) {
            super();
            this.db = db;
            this.out = out;
        }

        @Override
        public int read() {
            record();
            return -1;
        }

        @Override
        public int read(final byte[] b, final int off, final int len) {
            record();
            return -1;
        }

        private void record() {
            written = out.utf8();
            flushedSnapshots = out.flushedSnapshots();
            try (Smq ignored = Smq.sqlite(db).open()) {
                locked = false;
            } catch (final StorageLockedException expected) {
                locked = true;
            }
        }

        LockObservation observation() {
            return new LockObservation(written, flushedSnapshots, locked);
        }
    }

    private LockObservation observeLockHolderBeforeInputEnds() throws IOException {
        final Path db;
        db = dir.resolve("lock.db");
        try (RecordingOutputStream out = new RecordingOutputStream();
                ObservationInputStream in = new ObservationInputStream(db, out)) {
            LockHolderMain.run(db, in, out);
            return in.observation();
        }
    }

    private static String runSchemaSampleGeneratorProcess(final Path target) throws IOException, InterruptedException {
        final String java;
        final Process process;
        final String stdout;
        final String stderr;
        final boolean exited;
        java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        process = new ProcessBuilder(
                        java,
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        SchemaSampleGenerator.class.getName(),
                        target.toString())
                .start();
        try {
            try (InputStream out = process.getInputStream();
                    InputStream err = process.getErrorStream()) {
                stdout = new String(out.readAllBytes(), StandardCharsets.UTF_8);
                stderr = new String(err.readAllBytes(), StandardCharsets.UTF_8);
            }
            exited = process.waitFor(Duration.ofSeconds(30L));
            if (!exited) {
                throw new AssertionError("SchemaSampleGenerator process timed out.");
            }
            if (process.exitValue() != 0 || !stderr.isEmpty()) {
                throw new AssertionError(
                        "SchemaSampleGenerator failed with exit=" + process.exitValue() + " stderr=" + stderr);
            }
            return stdout;
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    @DisplayName("writeLine은 UTF-8 바이트와 줄바꿈을 대상 스트림에 쓴다")
    void writeLineWritesUtf8BytesWithLineSeparator() throws IOException {
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            ProcessOutput.writeLine(out, "준비-READY");
            assertEquals(
                    "준비-READY" + System.lineSeparator(),
                    out.utf8(),
                    "writeLine should write UTF-8 encoded text followed by the system line separator.");
        }
    }

    @Test
    @DisplayName("writeLine은 줄을 쓴 직후 대상 스트림을 flush한다")
    void writeLineFlushesWrittenLine() throws IOException {
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            ProcessOutput.writeLine(out, "READY");
            assertEquals(
                    List.of("READY" + System.lineSeparator()),
                    out.flushedSnapshots(),
                    "writeLine should flush the target stream immediately after writing the line.");
        }
    }

    @Test
    @DisplayName("writeLine은 flush되지 않은 바이트를 남기지 않는다")
    void writeLineLeavesNoUnflushedBytes() throws IOException {
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            ProcessOutput.writeLine(out, "READY");
            assertEquals(0, out.unflushedBytes(), "writeLine should leave no unflushed bytes behind.");
        }
    }

    @Test
    @DisplayName("writeLine은 null 출력 스트림을 거부한다")
    void writeLineRejectsNullStream() {
        assertThrows(
                NullPointerException.class,
                () -> ProcessOutput.writeLine(nullOf(OutputStream.class), "READY"),
                "writeLine should reject a null output stream.");
    }

    @Test
    @DisplayName("writeLine은 null 줄 문자열을 거부한다")
    void writeLineRejectsNullLine() throws IOException {
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            assertThrows(
                    NullPointerException.class,
                    () -> ProcessOutput.writeLine(out, nullOf(String.class)),
                    "writeLine should reject a null line.");
        }
    }

    @Test
    @DisplayName("LockHolderMain은 표준 입력을 읽기 전에 READY 줄을 출력한다")
    void lockHolderMainWritesReadyBeforeReadingInput() throws IOException {
        assertEquals(
                "READY" + System.lineSeparator(),
                observeLockHolderBeforeInputEnds().written(),
                "LockHolderMain should write READY before waiting on standard input.");
    }

    @Test
    @DisplayName("LockHolderMain은 표준 입력을 읽기 전에 READY 줄을 flush한다")
    void lockHolderMainFlushesReadyBeforeReadingInput() throws IOException {
        assertEquals(
                List.of("READY" + System.lineSeparator()),
                observeLockHolderBeforeInputEnds().flushedSnapshots(),
                "LockHolderMain should flush READY before waiting on standard input.");
    }

    @Test
    @DisplayName("LockHolderMain은 입력이 끝날 때까지 저장소 락을 유지한다")
    void lockHolderMainHoldsLockUntilInputEnds() throws IOException {
        assertTrue(
                observeLockHolderBeforeInputEnds().locked(),
                "LockHolderMain should hold the SQLite lock while waiting on input.");
    }

    @Test
    @DisplayName("LockHolderMain은 입력이 끝나면 저장소 락을 해제한다")
    void lockHolderMainReleasesLockAfterInputEnds() throws IOException {
        final Path db;
        db = dir.resolve("released.db");
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            LockHolderMain.run(db, InputStream.nullInputStream(), out);
        }
        try (Smq reopened = Smq.sqlite(db).open()) {
            assertNotNull(reopened, "LockHolderMain should release the SQLite lock once input closes.");
        }
    }

    @Test
    @DisplayName("SigkillWriterMain은 READY 줄을 출력하고 flush한다")
    void sigkillWriterMainWritesReadyLineAndFlushes() throws IOException {
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            SigkillWriterMain.writeReady(out);
            assertEquals(
                    List.of("READY" + System.lineSeparator()),
                    out.flushedSnapshots(),
                    "SigkillWriterMain should write and flush the READY line.");
        }
    }

    @Test
    @DisplayName("SigkillWriterMain은 발행마다 메시지 id 줄을 출력하고 즉시 flush한다")
    void sigkillWriterMainWritesAndFlushesCommittedMessageIdsPerIteration() throws IOException {
        final Path db;
        final String sep;
        final MessageId first;
        final MessageId second;
        db = dir.resolve("sigkill-writer.db");
        sep = System.lineSeparator();
        try (Smq smq = Smq.sqlite(db).durability(Durability.PROCESS_CRASH).open();
                RecordingOutputStream out = new RecordingOutputStream()) {
            final Queue queue;
            queue = smq.declare("q", QueueOptions.defaults());
            SigkillWriterMain.writeReady(out);
            first = SigkillWriterMain.publishNext(queue, 0L, out);
            second = SigkillWriterMain.publishNext(queue, 1L, out);
            assertEquals(
                    List.of(
                            "READY" + sep,
                            "READY" + sep + first.value() + sep,
                            "READY" + sep + first.value() + sep + second.value() + sep),
                    out.flushedSnapshots(),
                    "SigkillWriterMain should flush after READY and after each committed message id.");
        }
    }

    @Test
    @DisplayName("SigkillWriterMain은 발행 루프 반복 후 flush되지 않은 바이트를 남기지 않는다")
    void sigkillWriterMainLeavesNoUnflushedBytesAfterPublishing() throws IOException {
        final Path db;
        db = dir.resolve("sigkill-unflushed.db");
        try (Smq smq = Smq.sqlite(db).durability(Durability.PROCESS_CRASH).open();
                RecordingOutputStream out = new RecordingOutputStream()) {
            final Queue queue;
            queue = smq.declare("q", QueueOptions.defaults());
            SigkillWriterMain.writeReady(out);
            SigkillWriterMain.publishNext(queue, 0L, out);
            assertEquals(0, out.unflushedBytes(), "SigkillWriterMain should leave no unflushed bytes.");
        }
    }

    @Test
    @DisplayName("SchemaSampleGenerator는 생성 파일 경로와 바이트 크기 줄을 출력하고 flush한다")
    void schemaSampleGeneratorWritesReportLineAndFlushes() throws IOException, InterruptedException {
        final Path target;
        target = dir.resolve("nested/schema-sample.db");
        try (RecordingOutputStream out = new RecordingOutputStream()) {
            SchemaSampleGenerator.run(target, out);
            assertEquals(
                    List.of("wrote " + target.toAbsolutePath() + " (" + Files.size(target) + " bytes)"
                            + System.lineSeparator()),
                    out.flushedSnapshots(),
                    "SchemaSampleGenerator should write and flush the expected report line.");
        }
    }

    @Test
    @DisplayName("SchemaSampleGenerator main은 표준 출력으로 보고 줄을 내보낸다")
    void schemaSampleGeneratorMainWritesReportLineToStandardOutput() throws IOException, InterruptedException {
        final Path target;
        final String stdout;
        target = dir.resolve("cli/schema-sample.db");
        stdout = runSchemaSampleGeneratorProcess(target);
        assertEquals(
                "wrote " + target.toAbsolutePath() + " (" + Files.size(target) + " bytes)" + System.lineSeparator(),
                stdout,
                "SchemaSampleGenerator.main should write the expected report line to standard output.");
    }
}
