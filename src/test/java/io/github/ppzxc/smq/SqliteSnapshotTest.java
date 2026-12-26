package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;
import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60L)
class SqliteSnapshotTest {

    @TempDir
    Path dir;

    private Smq open() {
        return Smq.sqlite(this.dir.resolve("smq.db")).open();
    }

    private static OutgoingMessage msg(final String s) {
        return OutgoingMessage.of(s.getBytes(StandardCharsets.UTF_8));
    }

    private static Connection external(final Path file) throws SQLException {
        return DriverManager.getConnection("jdbc:sqlite:" + file);
    }

    private static String scalar(final Connection c, final String sql) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet r = s.executeQuery(sql)) {
            if (r.next()) {
                return r.getString(1);
            }
            throw new AssertionError("Expected a query result row");
        }
    }

    private static List<String> payloads(final Connection c) throws SQLException {
        final List<String> out;
        out = new ArrayList<>();
        try (Statement s = c.createStatement();
                ResultSet r = s.executeQuery("SELECT payload FROM message ORDER BY id")) {
            while (r.next()) {
                out.add(new String(r.getBytes(1), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    @Test
    @DisplayName("작은따옴표가 있는 경로에 스냅샷을 만들고 기존 파일을 보존한다 — check 1")
    void createASnapshotInAPathWithSingleQuotesAndPreserveTheExistingFileCheck1() throws IOException, SQLException {
        final Path quotedDir;
        final Path target;
        quotedDir = Files.createDirectory(this.dir.resolve("consumer's snapshots"));
        target = quotedDir.resolve("snapshot.db");
        try (Smq smq = this.open()) {
            final Throwable assertionValue1;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
            evaluate(Files.readAllBytes(target));
            assertionValue1 = captureThrowable(() -> smq.snapshot(target));
            Assertions.assertInstanceOf(
                    SmqStorageException.class, assertionValue1, "Snapshot should throw SmqStorageException.");
            evaluate(Files.readAllBytes(target));
        }
        try (Connection c = external(target)) {
            evaluate(payloads(c));
        }
    }

    @Test
    @DisplayName("작은따옴표가 있는 경로에 스냅샷을 만들고 기존 파일을 보존한다 — check 2")
    void createASnapshotInAPathWithSingleQuotesAndPreserveTheExistingFileCheck2() throws IOException, SQLException {
        final Path quotedDir;
        final Path target;
        quotedDir = Files.createDirectory(this.dir.resolve("consumer's snapshots"));
        target = quotedDir.resolve("snapshot.db");
        try (Smq smq = this.open()) {
            final byte[] snapshot;
            final byte[] assertionValue2Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
            snapshot = Files.readAllBytes(target);
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            assertionValue2Argument2 = Files.readAllBytes(target);
            Assertions.assertArrayEquals(
                    snapshot, assertionValue2Argument2, "Read all bytes should match the expected value.");
        }
        try (Connection c = external(target)) {
            evaluate(payloads(c));
        }
    }

    @Test
    @DisplayName("작은따옴표가 있는 경로에 스냅샷을 만들고 기존 파일을 보존한다 — check 3")
    void createASnapshotInAPathWithSingleQuotesAndPreserveTheExistingFileCheck3() throws IOException, SQLException {
        final Path quotedDir;
        final Path target;
        quotedDir = Files.createDirectory(this.dir.resolve("consumer's snapshots"));
        target = quotedDir.resolve("snapshot.db");
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
            evaluate(Files.readAllBytes(target));
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            evaluate(Files.readAllBytes(target));
        }
        try (Connection c = external(target)) {
            final List<String> assertionValue3Argument1;
            final List<String> assertionValue3Argument2;
            assertionValue3Argument1 = List.of("a");
            assertionValue3Argument2 = payloads(c);
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Payloads should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷은 외부 SQLite로 열어 원본과 같은 메시지를 보여 준다 — external Snapshot Passes Integrity Check")
    void externalSnapshotPassesIntegrityCheck() throws SQLException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final Queue q;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(List.of(msg("a"), msg("b"), msg("c")));
            smq.snapshot(target);
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(
                    "ok", scalar(c, "PRAGMA integrity_check"), "Scalar should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷은 외부 SQLite로 열어 원본과 같은 메시지를 보여 준다 — external Snapshot Preserves Messages")
    void externalSnapshotPreservesMessages() throws SQLException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final Queue q;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(List.of(msg("a"), msg("b"), msg("c")));
            smq.snapshot(target);
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(List.of("a", "b", "c"), payloads(c), "Payloads should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷은 외부 SQLite로 열어 원본과 같은 메시지를 보여 준다 — external Snapshot Preserves Queue Name")
    void externalSnapshotPreservesQueueName() throws SQLException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final Queue q;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(List.of(msg("a"), msg("b"), msg("c")));
            smq.snapshot(target);
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(
                    "orders", scalar(c, "SELECT name FROM queue"), "Scalar should match the expected value.");
        }
    }

    @Test
    @DisplayName("POSIX에서 스냅샷 파일 권한은 소유자 읽기쓰기만이다")
    void snapshotHasOwnerOnlyPermissionsOnPosix() throws IOException {
        final Path target;
        if (!this.dir.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Assumptions.abort("POSIX file permissions are not supported");
        }
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
        }
        Assertions.assertEquals(
                PosixFilePermissions.fromString("rw-------"),
                Files.getPosixFilePermissions(target),
                "POSIX permissions should match the expected value.");
    }

    static Path symlink(final Path link, final Path target) {
        try {
            return Files.createSymbolicLink(link, target);
        } catch (UnsupportedOperationException | IOException | SecurityException e) {
            Assumptions.abort("symbolic links are not available: " + e);
            throw new AssertionError(e);
        }
    }

    private static Set<String> names(final Path directory) throws IOException {
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.<String>map(e -> requireNonNull(e.getFileName()).toString())
                    .collect(Collectors.toSet());
        }
    }

    @Test
    @DisplayName("대상이 이미 있으면 예외를 던지고 기존 파일과 디렉터리를 그대로 둔다 — check 1")
    void ifTheTargetAlreadyExistsAnExceptionIsThrownAndTheExistingFilesAndDirectoriesAreLeftAsTheyAreCheck1()
            throws IOException {
        final Path target;
        final byte[] existing;
        target = this.dir.resolve("snap.db");
        existing = "not touched".getBytes(StandardCharsets.UTF_8);
        Files.write(target, existing);
        try (Smq smq = this.open()) {
            final Throwable assertionValue1;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            assertionValue1 = captureThrowable(() -> smq.snapshot(target));
            Assertions.assertInstanceOf(
                    SmqStorageException.class, assertionValue1, "Snapshot should throw SmqStorageException.");
            evaluate(Files.readAllBytes(target));
            evaluate(names(this.dir));
        }
    }

    @Test
    @DisplayName("대상이 이미 있으면 예외를 던지고 기존 파일과 디렉터리를 그대로 둔다 — check 2")
    void ifTheTargetAlreadyExistsAnExceptionIsThrownAndTheExistingFilesAndDirectoriesAreLeftAsTheyAreCheck2()
            throws IOException {
        final Path target;
        final byte[] existing;
        target = this.dir.resolve("snap.db");
        existing = "not touched".getBytes(StandardCharsets.UTF_8);
        Files.write(target, existing);
        try (Smq smq = this.open()) {
            final byte[] assertionValue2Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            assertionValue2Argument2 = Files.readAllBytes(target);
            Assertions.assertArrayEquals(
                    existing, assertionValue2Argument2, "Read all bytes should match the expected value.");
            evaluate(names(this.dir));
        }
    }

    @Test
    @DisplayName("대상이 이미 있으면 예외를 던지고 기존 파일과 디렉터리를 그대로 둔다 — check 3")
    void ifTheTargetAlreadyExistsAnExceptionIsThrownAndTheExistingFilesAndDirectoriesAreLeftAsTheyAreCheck3()
            throws IOException {
        final Path target;
        final byte[] existing;
        target = this.dir.resolve("snap.db");
        existing = "not touched".getBytes(StandardCharsets.UTF_8);
        Files.write(target, existing);
        try (Smq smq = this.open()) {
            final Set<String> before;
            final Set<String> assertionValue3Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            before = names(this.dir);
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            evaluate(Files.readAllBytes(target));
            assertionValue3Argument2 = names(this.dir);
            Assertions.assertEquals(before, assertionValue3Argument2, "Names should match the expected value.");
        }
    }

    @Test
    @DisplayName("대상이 실행 중인 DB와 WAL과 락 파일과 겹치면 어떤 경로로 가리켜도 거부한다 — check 1")
    void ifTheTargetOverlapsWithTheRunningDBWALAndLockFileItIsRejectedRegardlessOfThePathItPointsToCheck1()
            throws IOException {
        final Path alias;
        alias = symlink(this.dir.resolveSibling(this.dir.getFileName() + "-alias"), this.dir);
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            for (final String name : List.of("smq.db", "smq.db-wal", "smq.db.lock")) {
                final Throwable assertionValue1;
                assertionValue1 = captureThrowable(() -> smq.snapshot(this.dir.resolve(name)));
                Assertions.assertInstanceOf(IllegalArgumentException.class, assertionValue1, name);
                evaluate(captureThrowable(() -> smq.snapshot(alias.resolve(name))));
            }
            evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve("./smq.db"))));
            evaluate(names(this.dir));
        } finally {
            Files.delete(alias);
        }
    }

    @Test
    @DisplayName("대상이 실행 중인 DB와 WAL과 락 파일과 겹치면 어떤 경로로 가리켜도 거부한다 — check 2")
    void ifTheTargetOverlapsWithTheRunningDBWALAndLockFileItIsRejectedRegardlessOfThePathItPointsToCheck2()
            throws IOException {
        final Path alias;
        alias = symlink(this.dir.resolveSibling(this.dir.getFileName() + "-alias"), this.dir);
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            for (final String name : List.of("smq.db", "smq.db-wal", "smq.db.lock")) {
                final Throwable assertionValue2;
                evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve(name))));
                assertionValue2 = captureThrowable(() -> smq.snapshot(alias.resolve(name)));
                Assertions.assertInstanceOf(IllegalArgumentException.class, assertionValue2, name);
            }
            evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve("./smq.db"))));
            evaluate(names(this.dir));
        } finally {
            Files.delete(alias);
        }
    }

    @Test
    @DisplayName("대상이 실행 중인 DB와 WAL과 락 파일과 겹치면 어떤 경로로 가리켜도 거부한다 — check 3")
    void ifTheTargetOverlapsWithTheRunningDBWALAndLockFileItIsRejectedRegardlessOfThePathItPointsToCheck3()
            throws IOException {
        final Path alias;
        alias = symlink(this.dir.resolveSibling(this.dir.getFileName() + "-alias"), this.dir);
        try (Smq smq = this.open()) {
            final Throwable assertionValue3;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            for (final String name : List.of("smq.db", "smq.db-wal", "smq.db.lock")) {
                evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve(name))));
                evaluate(captureThrowable(() -> smq.snapshot(alias.resolve(name))));
            }
            assertionValue3 = captureThrowable(() -> smq.snapshot(this.dir.resolve("./smq.db")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue3, "Snapshot should throw IllegalArgumentException.");
            evaluate(names(this.dir));
        } finally {
            Files.delete(alias);
        }
    }

    @Test
    @DisplayName("대상이 실행 중인 DB와 WAL과 락 파일과 겹치면 어떤 경로로 가리켜도 거부한다 — check 4")
    void ifTheTargetOverlapsWithTheRunningDBWALAndLockFileItIsRejectedRegardlessOfThePathItPointsToCheck4()
            throws IOException {
        final Path alias;
        alias = symlink(this.dir.resolveSibling(this.dir.getFileName() + "-alias"), this.dir);
        try (Smq smq = this.open()) {
            final Set<String> before;
            final Set<String> assertionValue4Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            before = names(this.dir);
            for (final String name : List.of("smq.db", "smq.db-wal", "smq.db.lock")) {
                evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve(name))));
                evaluate(captureThrowable(() -> smq.snapshot(alias.resolve(name))));
            }
            evaluate(captureThrowable(() -> smq.snapshot(this.dir.resolve("./smq.db"))));
            assertionValue4Argument2 = names(this.dir);
            Assertions.assertEquals(before, assertionValue4Argument2, "Names should match the expected value.");
        } finally {
            Files.delete(alias);
        }
    }

    @Test
    @DisplayName("대상의 부모 디렉터리가 없으면 예외를 던지고 디렉터리를 만들지 않는다 — check 1")
    void ifTheTargetSParentDirectoryDoesNotExistAnExceptionIsThrownAndTheDirectoryIsNotCreatedCheck1() {
        final Path missing;
        missing = this.dir.resolve("no-such-dir");
        try (Smq smq = this.open()) {
            final Throwable assertionValue1;
            smq.declare("orders", QueueOptions.defaults());
            assertionValue1 = captureThrowable(() -> smq.snapshot(missing.resolve("snap.db")));
            Assertions.assertInstanceOf(
                    SmqStorageException.class, assertionValue1, "Snapshot should throw SmqStorageException.");
            evaluate(Files.exists(missing));
        }
    }

    @Test
    @DisplayName("대상의 부모 디렉터리가 없으면 예외를 던지고 디렉터리를 만들지 않는다 — check 2")
    void ifTheTargetSParentDirectoryDoesNotExistAnExceptionIsThrownAndTheDirectoryIsNotCreatedCheck2() {
        final Path missing;
        missing = this.dir.resolve("no-such-dir");
        try (Smq smq = this.open()) {
            final boolean assertionValue2Argument1;
            smq.declare("orders", QueueOptions.defaults());
            evaluate(captureThrowable(() -> smq.snapshot(missing.resolve("snap.db"))));
            assertionValue2Argument1 = Files.exists(missing);
            Assertions.assertFalse(assertionValue2Argument1, "Missing should not exist.");
        }
    }

    @Test
    @DisplayName("대상 경로의 부모가 파일이면 I/O 실패를 저장소 예외로 변환한다")
    void ifTheTargetParentIsAFileTheIoFailureBecomesAStorageException() throws IOException {
        final Path parent;
        parent = this.dir.resolve("parent-file");
        Files.writeString(parent, "not a directory");
        try (Smq smq = this.open()) {
            final Throwable failure;
            failure = captureThrowable(() -> smq.snapshot(parent.resolve("snap.db")));
            Assertions.assertInstanceOf(
                    SmqStorageException.class, failure, "Snapshot should wrap the filesystem failure.");
        }
    }

    @Test
    @DisplayName("루트 디렉터리는 스냅샷 파일 경로로 거부한다")
    void rootDirectoryIsRejectedAsASnapshotFilePath() {
        try (Smq smq = this.open()) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> smq.snapshot(this.dir.getRoot()),
                    "A directory root cannot name a snapshot file.");
        }
    }

    @Test
    @DisplayName("임시 파일을 만든 뒤 연결에 실패하면 임시 파일을 남기지 않는다 — check 1")
    void ifTheConnectionFailsAfterCreatingATemporaryFileTheTemporaryFileIsNotLeftBehindCheck1() throws IOException {
        final Path dangling;
        dangling = symlink(this.dir.resolve("snap.db"), this.dir.resolve("nowhere"));
        try (Smq smq = this.open()) {
            final Throwable assertionValue1;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            assertionValue1 = captureThrowable(() -> smq.snapshot(dangling));
            Assertions.assertInstanceOf(
                    SmqStorageException.class, assertionValue1, "Snapshot should throw SmqStorageException.");
            evaluate(names(this.dir));
            evaluate(this.dir.resolve("nowhere"));
            evaluate(Files.readSymbolicLink(dangling));
        }
    }

    @Test
    @DisplayName("임시 파일을 만든 뒤 연결에 실패하면 임시 파일을 남기지 않는다 — check 2")
    void ifTheConnectionFailsAfterCreatingATemporaryFileTheTemporaryFileIsNotLeftBehindCheck2() throws IOException {
        final Path dangling;
        dangling = symlink(this.dir.resolve("snap.db"), this.dir.resolve("nowhere"));
        try (Smq smq = this.open()) {
            final Set<String> before;
            final Set<String> assertionValue2Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            before = names(this.dir);
            evaluate(captureThrowable(() -> smq.snapshot(dangling)));
            assertionValue2Argument2 = names(this.dir);
            Assertions.assertEquals(before, assertionValue2Argument2, "Names should match the expected value.");
            evaluate(this.dir.resolve("nowhere"));
            evaluate(Files.readSymbolicLink(dangling));
        }
    }

    @Test
    @DisplayName("임시 파일을 만든 뒤 연결에 실패하면 임시 파일을 남기지 않는다 — check 3")
    void ifTheConnectionFailsAfterCreatingATemporaryFileTheTemporaryFileIsNotLeftBehindCheck3() throws IOException {
        final Path dangling;
        dangling = symlink(this.dir.resolve("snap.db"), this.dir.resolve("nowhere"));
        try (Smq smq = this.open()) {
            final Path assertionValue3Argument1;
            final Path assertionValue3Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            evaluate(names(this.dir));
            evaluate(captureThrowable(() -> smq.snapshot(dangling)));
            evaluate(names(this.dir));
            assertionValue3Argument1 = this.dir.resolve("nowhere");
            assertionValue3Argument2 = Files.readSymbolicLink(dangling);
            Assertions.assertEquals(
                    assertionValue3Argument1,
                    assertionValue3Argument2,
                    "Read symbolic link should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷을 뜬 뒤에도 같은 Smq로 발행하고 꺼내고 정산할 수 있다 — check 1")
    void evenAfterTakingASnapshotYouCanPublishRetrieveAndSettleWithTheSameSmqCheck1() throws InterruptedException {
        try (Smq smq = this.open()) {
            final Queue q;
            final Chunk chunk;
            final int assertionValue1Argument2;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(msg("a"));
            smq.snapshot(this.dir.resolve("snap.db"));
            q.publish(msg("b"));
            chunk = q.pull(2, Duration.ZERO);
            assertionValue1Argument2 = chunk.messages().size();
            Assertions.assertEquals(2, assertionValue1Argument2, "Size should match the expected value.");
            evaluate(q.settle(chunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("스냅샷을 뜬 뒤에도 같은 Smq로 발행하고 꺼내고 정산할 수 있다 — check 2")
    void evenAfterTakingASnapshotYouCanPublishRetrieveAndSettleWithTheSameSmqCheck2() throws InterruptedException {
        try (Smq smq = this.open()) {
            final Queue q;
            final Chunk chunk;
            final boolean assertionValue2Argument1;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(msg("a"));
            smq.snapshot(this.dir.resolve("snap.db"));
            q.publish(msg("b"));
            chunk = q.pull(2, Duration.ZERO);
            assertionValue2Argument1 = q.settle(chunk.ackAll()).allOk();
            Assertions.assertTrue(assertionValue2Argument1, "Outcomes should succeed.");
        }
    }

    @Test
    @DisplayName("스냅샷을 뜬 뒤에도 같은 Smq로 발행하고 꺼내고 정산할 수 있다 — check 3")
    void evenAfterTakingASnapshotYouCanPublishRetrieveAndSettleWithTheSameSmqCheck3() throws InterruptedException {
        try (Smq smq = this.open()) {
            final Queue q;
            final Chunk chunk;
            final long assertionValue3Argument2;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(msg("a"));
            smq.snapshot(this.dir.resolve("snap.db"));
            q.publish(msg("b"));
            chunk = q.pull(2, Duration.ZERO);
            evaluate(q.settle(chunk.ackAll()).allOk());
            assertionValue3Argument2 = q.counts().ready();
            Assertions.assertEquals(0L, assertionValue3Argument2, "Ready should match the expected value.");
        }
    }

    @Test
    @DisplayName("대상 디렉터리 이름에 작은따옴표가 있어도 스냅샷을 만든다")
    void aSnapshotIsCreatedEvenIfTheTargetDirectoryNameContainsSingleQuotes() throws IOException, SQLException {
        final Path quoted;
        final Path target;
        quoted = Files.createDirectory(this.dir.resolve("it's here"));
        target = quoted.resolve("snap's.db");
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(List.of("a"), payloads(c), "Payloads should match the expected value.");
        }
    }

    @Test
    @DisplayName("닫힌 뒤 스냅샷은 예외가 나고 대상 파일도 임시 파일도 남지 않는다 — check 1")
    void afterClosingTheSnapshotThrowsAnExceptionAndNeitherTheTargetFileNorTheTemporaryFileRemainsCheck1()
            throws IOException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final Throwable assertionValue1;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.close();
            evaluate(names(this.dir));
            assertionValue1 = captureThrowable(() -> smq.snapshot(target));
            Assertions.assertInstanceOf(
                    IllegalStateException.class, assertionValue1, "Snapshot should throw IllegalStateException.");
            evaluate(Files.exists(target));
            evaluate(names(this.dir));
        }
    }

    @Test
    @DisplayName("닫힌 뒤 스냅샷은 예외가 나고 대상 파일도 임시 파일도 남지 않는다 — check 2")
    void afterClosingTheSnapshotThrowsAnExceptionAndNeitherTheTargetFileNorTheTemporaryFileRemainsCheck2()
            throws IOException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final boolean assertionValue2Argument1;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.close();
            evaluate(names(this.dir));
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            assertionValue2Argument1 = Files.exists(target);
            Assertions.assertFalse(assertionValue2Argument1, "Target should not exist.");
            evaluate(names(this.dir));
        }
    }

    @Test
    @DisplayName("닫힌 뒤 스냅샷은 예외가 나고 대상 파일도 임시 파일도 남지 않는다 — check 3")
    void afterClosingTheSnapshotThrowsAnExceptionAndNeitherTheTargetFileNorTheTemporaryFileRemainsCheck3()
            throws IOException {
        final Path target;
        target = this.dir.resolve("snap.db");
        try (Smq smq = this.open()) {
            final Set<String> before;
            final Set<String> assertionValue3Argument2;
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.close();
            before = names(this.dir);
            evaluate(captureThrowable(() -> smq.snapshot(target)));
            evaluate(Files.exists(target));
            assertionValue3Argument2 = names(this.dir);
            Assertions.assertEquals(before, assertionValue3Argument2, "Names should match the expected value.");
        }
    }

    @Test
    @DisplayName("사본은 WAL이 아닌 파일 하나라서 읽기만 해도 옆에 파일이 생기지 않는다")
    void theSnapshotDoesNotUseAWal() throws SQLException {
        final Path target;
        target = this.dir.resolve("snapshot.db");
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults()).publish(msg("a"));
            smq.snapshot(target);
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(
                    "delete", scalar(c, "PRAGMA journal_mode"), "The snapshot should be a single plain file.");
        }
    }

    @Test
    @DisplayName("ACK한 메시지의 내용은 사본에 남지 않고 임시 파일도 남지 않는다")
    void theSnapshotHoldsNoDeletedPayload() throws IOException, InterruptedException {
        final Path target;
        final Path live;
        final String copied;
        final Set<String> added;
        target = this.dir.resolve("snapshot.db");
        live = this.dir.resolve("live.db");
        try (Smq smq = Smq.sqlite(live).autoVacuum(false).open()) {
            final Queue queue;
            final Set<String> before;
            queue = smq.declare("orders", QueueOptions.defaults());
            queue.publish(Collections.nCopies(100, msg("deleted-payload")));
            queue.settle(queue.pull(100, Duration.ZERO).ackAll());
            queue.publish(msg("kept-payload"));
            before = names(this.dir);
            smq.snapshot(target);
            added = names(this.dir);
            added.removeAll(before);
        }
        copied = Files.readString(target, StandardCharsets.ISO_8859_1);
        Assertions.assertEquals(
                List.of(false, true, Set.of("snapshot.db")),
                List.of(copied.contains("deleted-payload"), copied.contains("kept-payload"), added),
                "The snapshot should hold live messages only and leave no other file.");
    }

    @Test
    @DisplayName("인터럽트된 스레드도 스냅샷을 만들고 인터럽트 상태는 남는다")
    void anInterruptedCallerCanTakeASnapshot() throws SQLException {
        final Path target;
        final boolean interrupted;
        target = this.dir.resolve("snapshot.db");
        try (Smq smq = this.open()) {
            smq.declare("orders", QueueOptions.defaults())
                    .publish(Collections.nCopies(100, OutgoingMessage.of(new byte[102_400])));
            Thread.currentThread().interrupt();
            smq.snapshot(target);
            interrupted = Thread.interrupted();
        }
        try (Connection c = external(target)) {
            Assertions.assertEquals(
                    List.of(true, "100"),
                    List.of(interrupted, scalar(c, "SELECT count(*) FROM message")),
                    "The interrupt should neither stop the copy nor be lost.");
        }
    }
}
