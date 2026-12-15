package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.QueueOptions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class SqliteStorageEdgeTest {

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
}
