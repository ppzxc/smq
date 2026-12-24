package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqStorageException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class SqliteStorageEdgeTest {

    private static final Logger SQLITE_LOGGER = Logger.getLogger(SqliteStorage.class.getPackageName());

    private static final InstantSource CLOCK = InstantSource.fixed(Instant.EPOCH);

    @TempDir
    Path dir;

    @Test
    @DisplayName("counts를 close 후 호출하면 IllegalStateException이다")
    void countsThrowsAfterClose() {
        try (SqliteStorage storage =
                SqliteStorage.open(this.dir.resolve("closed-counts.db"), Durability.PROCESS_CRASH)) {
            storage.declare("q", QueueOptions.defaults());
            storage.close();
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> storage.counts("q"),
                    "Counts should throw IllegalStateException after close.");
        }
    }

    @Test
    @DisplayName("lockWaitFloor가 음수면 IllegalArgumentException이다")
    void negativeLockWaitFloorThrows() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> SqliteStorage.open(
                        this.dir.resolve("negative-floor.db"),
                        Durability.PROCESS_CRASH,
                        Duration.ofMillis(-1),
                        (path, durability) -> SqliteStorage.connect(path, durability)),
                "Open should throw IllegalArgumentException for negative lockWaitFloor.");
    }

    @Test
    @DisplayName("realPathOf는 정상적인 스냅샷 경로를 처리한다")
    void realPathOfHandlesValidSnapshotPath() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("realpath.db"), Durability.PROCESS_CRASH)) {
            final Path target;
            s.declare("q", QueueOptions.defaults());
            target = this.dir.resolve("snapshot-realpath.db");
            s.snapshot(target);
            Assertions.assertTrue(Files.exists(target), "Snapshot file should exist.");
        }
    }

    @Test
    @DisplayName("releaseStatements는 프록시가 아닌 연결을 거부한다")
    void releaseStatementsRejectsNonProxyConnection() throws SQLException {
        try (Connection raw = SqliteStorage.connect(this.dir.resolve("raw.db"), Durability.PROCESS_CRASH)) {
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> StatementCachingConnection.releaseStatements(raw),
                    "Release statements should throw IllegalStateException for non-proxy connection.");
        }
    }

    @Test
    @DisplayName("저장소를 두 번 닫아도 경고를 남기지 않는다")
    void closingTwiceLogsNoWarning() {
        final List<LogRecord> warnings;
        final Handler handler;
        warnings = new ArrayList<>();
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        SQLITE_LOGGER.addHandler(handler);
        try {
            try (SqliteStorage storage =
                    SqliteStorage.open(this.dir.resolve("closed-twice.db"), Durability.PROCESS_CRASH)) {
                storage.close();
            }
            Assertions.assertEquals(
                    List.of(),
                    warnings.stream().map(LogRecord::getMessage).toList(),
                    "Closing the storage twice should not log a warning.");
        } finally {
            SQLITE_LOGGER.removeHandler(handler);
        }
    }

    @Test
    @DisplayName("DB가 가득 차 발행이 실패해도 공간이 생기면 다시 열지 않고 커밋된 메시지를 모두 꺼낸다")
    void storageDeliversCommittedMessagesAfterTheDatabaseWasFull() throws SQLException {
        Assertions.assertEquals(
                List.of((byte) 1, (byte) 2),
                this.publishAroundFullDatabase().payloads(),
                "Only the messages published before and after the full database should be pulled.");
    }

    @Test
    @DisplayName("DB가 가득 차 발행이 실패해도 공간이 생기면 다시 열지 않고 커밋된 메시지만 센다")
    void storageCountsOnlyCommittedMessagesAfterTheDatabaseWasFull() throws SQLException {
        Assertions.assertEquals(
                new QueueCounts(2L, 0L, 0L),
                this.publishAroundFullDatabase().counts(),
                "Only the messages published before and after the full database should be counted.");
    }

    private AfterFullDatabase publishAroundFullDatabase() throws SQLException {
        final List<Connection> opened;
        opened = new ArrayList<>();
        try (SqliteStorage storage = SqliteStorage.open(
                this.dir.resolve("full.db"),
                Durability.PROCESS_CRASH,
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                (path, durability) -> {
                    opened.add(SqliteStorage.connect(path, durability));
                    return opened.getFirst();
                })) {
            final QueueCounts counts;
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", List.of(OutgoingMessage.of(new byte[] {1})), CLOCK);
            try (Statement s = opened.getFirst().createStatement()) {
                s.execute("PRAGMA max_page_count = 1");
                Assertions.assertThrows(
                        SmqStorageException.class,
                        () -> storage.publish("q", List.of(OutgoingMessage.of(new byte[200_000])), CLOCK),
                        "Publishing to a full database should fail.");
                s.execute("PRAGMA max_page_count = 1000000");
            }
            storage.publish("q", List.of(OutgoingMessage.of(new byte[] {2})), CLOCK);
            counts = storage.counts("q");
            return new AfterFullDatabase(
                    counts,
                    storage.pull("q", 3, Duration.ofSeconds(10L), CLOCK).messages().stream()
                            .map(m -> m.payload().toByteArray()[0])
                            .toList());
        }
    }

    private record AfterFullDatabase(QueueCounts counts, List<Byte> payloads) {}
}
