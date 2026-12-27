package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;
import static io.github.ppzxc.smq.CallResults.evaluatePmdArgument;
import static io.github.ppzxc.smq.TypeCasts.proxyOf;
import static io.github.ppzxc.smq.TypeCasts.requireType;

import io.github.ppzxc.smq.IncompatibleStorageException;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.sqlite.SqliteJdbcProxies.QueueLookupCheckResult;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class SqliteStorageTest {

    private static final Map<String, SqlQuery> PRAGMAS = Map.of(
            "application_id", s -> s.executeQuery("PRAGMA application_id"),
            "auto_vacuum", s -> s.executeQuery("PRAGMA auto_vacuum"),
            "journal_mode", s -> s.executeQuery("PRAGMA journal_mode"),
            "locking_mode", s -> s.executeQuery("PRAGMA locking_mode"),
            "synchronous", s -> s.executeQuery("PRAGMA synchronous"),
            "user_version", s -> s.executeQuery("PRAGMA user_version"));

    @TempDir
    Path dir;

    private static String pragma(final Connection c, final String name) throws SQLException {
        return queryPragma(c, Objects.requireNonNull(PRAGMAS.get(name), () -> "Unsupported pragma: " + name));
    }

    private static String queryPragma(final Connection c, final SqlQuery query) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet rs = query.execute(s)) {
            return rs.getString(1);
        }
    }

    @FunctionalInterface
    private interface SqlQuery {
        ResultSet execute(Statement statement) throws SQLException;
    }

    private Path createExistingNoneDatabase() throws SQLException {
        final Path existing;
        existing = this.dir.resolve("existing.db");
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + existing);
                Statement s = c.createStatement()) {
            s.execute("PRAGMA auto_vacuum = NONE");
            SqliteSchema.configureNewDatabase(c, true);
            s.execute("BEGIN IMMEDIATE");
            new SqliteSchema(2, Map.of(1, SqliteSchema::upgradeV1ToV2)).establish(c);
            s.execute("COMMIT");
        }
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + existing);
                Statement s = c.createStatement()) {
            s.execute("PRAGMA auto_vacuum = NONE");
            s.execute("VACUUM");
        }
        return existing;
    }

    @Test
    @DisplayName("새 DB를 열면 저장소를 반환한다")
    void openingNewDatabaseReturnsStorage() {
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("fresh.db"))) {
            Assertions.assertNotNull(storage, "Opening a new database should return storage.");
        }
    }

    @Test
    @DisplayName("새 DB는 FULL 자동 vacuum을 사용한다")
    void newDatabaseUsesFullAutoVacuum() throws SQLException {
        final Path fresh;
        fresh = this.dir.resolve("fresh.db");
        SqliteStorage.open(fresh).close();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + fresh)) {
            Assertions.assertEquals("1", pragma(c, "auto_vacuum"), "The new database should use FULL auto vacuum.");
        }
    }

    @Test
    @DisplayName("기존 NONE DB를 열면 저장소를 반환한다")
    void openingExistingNoneDatabaseReturnsStorage() throws SQLException {
        try (SqliteStorage storage = SqliteStorage.open(this.createExistingNoneDatabase())) {
            Assertions.assertNotNull(storage, "Opening an existing database should return storage.");
        }
    }

    @Test
    @DisplayName("기존 DB의 NONE 자동 vacuum을 유지한다")
    void existingDatabaseRetainsNoneAutoVacuum() throws SQLException {
        final Path existing;
        existing = this.createExistingNoneDatabase();
        SqliteStorage.open(existing).close();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + existing)) {
            Assertions.assertEquals(
                    "0", pragma(c, "auto_vacuum"), "The existing database should retain NONE auto vacuum.");
        }
    }

    @Test
    @DisplayName("두 dead letter 이동 경로가 커밋된 목적지를 알린다 — check 1")
    void theTwoDeadLetterMigrationPathsIndicateTheCommittedDestinationCheck1() throws InterruptedException {
        final InstantSource clock;
        final Duration wait;
        final List<Optional<String>> destinations;
        clock = InstantSource.fixed(Instant.EPOCH);
        wait = Duration.ofSeconds(1L);
        destinations = new ArrayList<>();
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("dead-notice.db"))) {
            final OutgoingMessage message;
            final List<MessageId> ids;
            final PullResult chunk;
            final List<Optional<String>> assertionValue1Argument1;
            storage.declare("dead", QueueOptions.defaults());
            storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            message = new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of());
            ids = storage.publish("q", List.of(message, message), clock);
            chunk = storage.pull("q", 2, wait, clock);
            storage.settle(
                    Objects.requireNonNull(chunk.token()),
                    List.of(new Disposition(ids.get(0), Kind.REJECT), new Disposition(ids.get(1), Kind.NACK)),
                    clock,
                    destinations::add);
            assertionValue1Argument1 = List.of(Optional.of("dead"));
            Assertions.assertEquals(
                    assertionValue1Argument1, destinations, "Destinations should match the expected value.");
            storage.pull("q", 1, wait, clock, wait, destinations::add);
            evaluate(storage.pull("dead", 2, wait, clock).messages().size());
        }
    }

    @Test
    @DisplayName("두 dead letter 이동 경로가 커밋된 목적지를 알린다 — check 2")
    void theTwoDeadLetterMigrationPathsIndicateTheCommittedDestinationCheck2() throws InterruptedException {
        final InstantSource clock;
        final Duration wait;
        final List<Optional<String>> destinations;
        clock = InstantSource.fixed(Instant.EPOCH);
        wait = Duration.ofSeconds(1L);
        destinations = new ArrayList<>();
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("dead-notice.db"))) {
            final OutgoingMessage message;
            final List<MessageId> ids;
            final PullResult chunk;
            final List<Optional<String>> assertionValue2Argument1;
            storage.declare("dead", QueueOptions.defaults());
            storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            message = new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of());
            ids = storage.publish("q", List.of(message, message), clock);
            chunk = storage.pull("q", 2, wait, clock);
            storage.settle(
                    Objects.requireNonNull(chunk.token()),
                    List.of(new Disposition(ids.get(0), Kind.REJECT), new Disposition(ids.get(1), Kind.NACK)),
                    clock,
                    destinations::add);
            storage.pull("q", 1, wait, clock, wait, destinations::add);
            assertionValue2Argument1 = List.of(Optional.of("dead"), Optional.of("dead"));
            Assertions.assertEquals(
                    assertionValue2Argument1, destinations, "Destinations should match the expected value.");
            evaluate(storage.pull("dead", 2, wait, clock).messages().size());
        }
    }

    @Test
    @DisplayName("두 dead letter 이동 경로가 커밋된 목적지를 알린다 — check 3")
    void theTwoDeadLetterMigrationPathsIndicateTheCommittedDestinationCheck3() throws InterruptedException {
        final InstantSource clock;
        final Duration wait;
        final List<Optional<String>> destinations;
        clock = InstantSource.fixed(Instant.EPOCH);
        wait = Duration.ofSeconds(1L);
        destinations = new ArrayList<>();
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("dead-notice.db"))) {
            final OutgoingMessage message;
            final List<MessageId> ids;
            final PullResult chunk;
            final int assertionValue3Argument2;
            storage.declare("dead", QueueOptions.defaults());
            storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            message = new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of());
            ids = storage.publish("q", List.of(message, message), clock);
            chunk = storage.pull("q", 2, wait, clock);
            storage.settle(
                    Objects.requireNonNull(chunk.token()),
                    List.of(new Disposition(ids.get(0), Kind.REJECT), new Disposition(ids.get(1), Kind.NACK)),
                    clock,
                    destinations::add);
            storage.pull("q", 1, wait, clock, wait, destinations::add);
            assertionValue3Argument2 =
                    storage.pull("dead", 2, wait, clock).messages().size();
            Assertions.assertEquals(2, assertionValue3Argument2, "Size should match the expected value.");
        }
    }

    @Test
    @DisplayName("단일 활성 큐는 앞선 지연 메시지 뒤에서도 소진된 메시지를 먼저 옮긴다")
    void aSingleActiveQueueMovesDepletedMessagesFirstEvenAfterPrecedingDelayedMessages() throws InterruptedException {
        final InstantSource clock;
        clock = InstantSource.fixed(Instant.EPOCH);
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("serial-ready.db"))) {
            final OutgoingMessage message;
            final List<MessageId> ids;
            final PullResult chunk;
            storage.declare("dead", QueueOptions.defaults());
            storage.declare(
                    "q", QueueOptions.defaults().singleActiveConsumer(true).maxDeliveries(1, "dead"));
            message = new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of());
            ids = storage.publish("q", List.of(message, message), clock);
            chunk = storage.pull("q", 2, Duration.ofSeconds(30L), clock);
            storage.settle(
                    Objects.requireNonNull(chunk.token()),
                    List.of(
                            new Disposition(ids.get(0), Kind.NACK, Duration.ofSeconds(10L)),
                            new Disposition(ids.get(1), Kind.NACK, Duration.ofSeconds(2L))),
                    clock);
            Assertions.assertEquals(
                    Instant.EPOCH.plusSeconds(2L),
                    storage.nextReadyAt("q", clock, Duration.ofSeconds(1L)).orElseThrow(),
                    "Next ready at should match the expected value.");
        }
    }

    @Test
    @DisplayName("다음 준비 시각은 지연 종료와 리스 만료 중 이른 쪽이다 — next Ready Time Prefers Delay End")
    void nextReadyTimePrefersDelayEnd() throws InterruptedException {
        final Instant now;
        final InstantSource clock;
        final Duration wait;
        now = Instant.EPOCH;
        clock = InstantSource.fixed(now);
        wait = Duration.ofSeconds(1L);
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("ready-at.db"))) {
            storage.declare("q", QueueOptions.defaults());
            storage.publish(
                    "q", List.of(new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of(), Duration.ZERO)), clock);
            storage.pull("q", 1, Duration.ofSeconds(3L), clock);
            storage.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of(), Duration.ofSeconds(2L))),
                    clock);
            Assertions.assertEquals(
                    now.plusSeconds(2L),
                    storage.nextReadyAt("q", clock, wait).orElseThrow(),
                    "Next ready at should match the expected value.");
        }
    }

    @Test
    @DisplayName("다음 준비 시각은 지연 종료와 리스 만료 중 이른 쪽이다 — next Ready Time Uses Lease Expiry After Delay End")
    void nextReadyTimeUsesLeaseExpiryAfterDelayEnd() throws InterruptedException {
        final Instant now;
        final InstantSource clock;
        final Duration wait;
        now = Instant.EPOCH;
        clock = InstantSource.fixed(now);
        wait = Duration.ofSeconds(1L);
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("ready-at.db"))) {
            storage.declare("q", QueueOptions.defaults());
            storage.publish(
                    "q", List.of(new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of(), Duration.ZERO)), clock);
            storage.pull("q", 1, Duration.ofSeconds(3L), clock);
            storage.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of(), Duration.ofSeconds(2L))),
                    clock);
            Assertions.assertEquals(
                    now.plusSeconds(3L),
                    storage.nextReadyAt("q", InstantSource.fixed(now.plusSeconds(2L)), wait)
                            .orElseThrow(),
                    "Next ready at should match the expected value.");
        }
    }

    @Test
    @DisplayName("열기에서 SQL 실패의 원인을 보존한다 — check 1")
    void preserveTheCauseOfTheSQLFailureDuringTheOpeningProcess() {
        final SQLException failure;
        final SmqStorageException thrown;
        failure = new SQLException("injected");
        final var assertionValue2 = captureThrowable(
                () -> SqliteStorage.open(this.dir.resolve("sql-error.db"), Deadline.DEFAULT_LOCK_WAIT_FLOOR, p -> {
                    throw failure;
                }));
        Assertions.assertInstanceOf(
                SmqStorageException.class, assertionValue2, "Open should throw SmqStorageException.");
        thrown = requireType(assertionValue2, SmqStorageException.class);
        final var assertionValue1Argument2 = thrown.getCause();
        evaluatePmdArgument(assertionValue1Argument2);
    }

    @Test
    @DisplayName("열기에서 SQL 실패의 원인을 보존한다 — check 2")
    void preserveTheCauseOfTheSQLFailureDuringTheOpeningProcessCheck2() {
        final SQLException failure;
        failure = new SQLException("injected");
        final var assertionValue2 = captureThrowable(
                () -> SqliteStorage.open(this.dir.resolve("sql-error.db"), Deadline.DEFAULT_LOCK_WAIT_FLOOR, p -> {
                    throw failure;
                }));
        final var assertionValue1Argument2 = assertionValue2.getCause();
        Assertions.assertSame(failure, assertionValue1Argument2, "Exception cause should be the same instance.");
    }

    @Test
    @DisplayName("열기의 JDBC 프록시는 원래 RuntimeException을 전달한다 — check 1")
    void theJDBCProxyForOpeningPassesThroughTheOriginalRuntimeException() {
        final IllegalStateException failure;
        failure = new IllegalStateException("injected");
        final var assertionValue2 = captureThrowable(() -> SqliteStorage.open(
                this.dir.resolve("proxy-error.db"),
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                p -> proxyOf(Connection.class, (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        return null;
                    } else {
                        throw failure;
                    }
                })));
        Assertions.assertInstanceOf(
                IllegalStateException.class, assertionValue2, "Open should throw IllegalStateException.");
    }

    @Test
    @DisplayName("열기의 JDBC 프록시는 원래 RuntimeException을 전달한다 — check 2")
    void theJDBCProxyForOpeningPassesThroughTheOriginalRuntimeExceptionCheck2() {
        final IllegalStateException failure;
        final IllegalStateException thrown;
        failure = new IllegalStateException("injected");
        final var assertionValue2 = captureThrowable(() -> SqliteStorage.open(
                this.dir.resolve("proxy-error.db"),
                Deadline.DEFAULT_LOCK_WAIT_FLOOR,
                p -> proxyOf(Connection.class, (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        return null;
                    } else {
                        throw failure;
                    }
                })));
        thrown = requireType(assertionValue2, IllegalStateException.class);
        Assertions.assertSame(failure, thrown, "Thrown should be the same instance.");
    }

    @Test
    @DisplayName("열기에서 Error가 나면 락을 놓고 같은 파일을 다시 연다 — check 1")
    void ifAnErrorOccursDuringOpeningReleaseTheLockAndReopenTheSameFile() {
        final Path db;
        final Error failure;
        db = this.dir.resolve("error.db");
        failure = new LinkageError("injected");
        final var assertionValue2 =
                captureThrowable(() -> SqliteStorage.open(db, Deadline.DEFAULT_LOCK_WAIT_FLOOR, p -> {
                    throw failure;
                }));
        Assertions.assertInstanceOf(LinkageError.class, assertionValue2, "Open should throw LinkageError.");
        final var assertionValue3Argument2 = requireType(assertionValue2, LinkageError.class);
        evaluatePmdArgument(assertionValue3Argument2);
        try (SqliteStorage ignored = SqliteStorage.open(db)) {}
    }

    @Test
    @DisplayName("열기에서 Error가 나면 락을 놓고 같은 파일을 다시 연다 — check 2")
    void ifAnErrorOccursDuringOpeningReleaseTheLockAndReopenTheSameFileCheck2() {
        final Path db;
        final Error failure;
        db = this.dir.resolve("error.db");
        failure = new LinkageError("injected");
        final var assertionValue2 =
                captureThrowable(() -> SqliteStorage.open(db, Deadline.DEFAULT_LOCK_WAIT_FLOOR, p -> {
                    throw failure;
                }));
        final var assertionValue3Argument2 = requireType(assertionValue2, LinkageError.class);
        Assertions.assertSame(failure, assertionValue3Argument2, "Assert throws should be the same instance.");
        try (SqliteStorage ignored = SqliteStorage.open(db)) {}
    }

    @Test
    @DisplayName("열기에서 Error가 나면 락을 놓고 같은 파일을 다시 연다 — check 3")
    void ifAnErrorOccursDuringOpeningReleaseTheLockAndReopenTheSameFileCheck3() {
        final Path db;
        final Error failure;
        db = this.dir.resolve("error.db");
        failure = new LinkageError("injected");
        final var assertionValue2 =
                captureThrowable(() -> SqliteStorage.open(db, Deadline.DEFAULT_LOCK_WAIT_FLOOR, p -> {
                    throw failure;
                }));
        final var assertionValue3Argument2 = requireType(assertionValue2, LinkageError.class);
        evaluatePmdArgument(assertionValue3Argument2);
        try (SqliteStorage ignored = SqliteStorage.open(db)) {
            Assertions.assertNotNull(ignored, "Ignored should be present.");
        }
    }

    @Test
    @DisplayName("새 파일에 스키마 v3과 표식을 기록한다 — new File Has Application Id")
    void newFileHasApplicationId() throws SQLException {
        final Path db;
        db = this.dir.resolve("smq.db");
        SqliteStorage.open(db).close();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db)) {
            Assertions.assertEquals(
                    String.valueOf(1_397_575_985),
                    pragma(c, "application_id"),
                    "Pragma should match the expected value.");
        }
    }

    @Test
    @DisplayName("새 파일에 스키마 v3과 표식을 기록한다 — new File Has Schema Version Three")
    void newFileHasSchemaVersionThree() throws SQLException {
        final Path db;
        db = this.dir.resolve("smq.db");
        SqliteStorage.open(db).close();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db)) {
            Assertions.assertEquals("3", pragma(c, "user_version"), "Pragma should match the expected value.");
        }
    }

    @Test
    @DisplayName("새 파일에 스키마 v3과 표식을 기록한다 — new File Uses Wal Journal")
    void newFileUsesWalJournal() throws SQLException {
        final Path db;
        db = this.dir.resolve("smq.db");
        SqliteStorage.open(db).close();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db)) {
            Assertions.assertEquals("wal", pragma(c, "journal_mode"), "Pragma should match the expected value.");
        }
    }

    @Test
    @DisplayName("다시 열어도 같은 파일로 열린다")
    void evenIfYouOpenItAgainItOpensAsTheSameFile() {
        final Path db;
        db = this.dir.resolve("smq.db");
        try (SqliteStorage s = SqliteStorage.open(db)) {
            s.declare("q", QueueOptions.defaults());
        }
        try (SqliteStorage s = SqliteStorage.open(db)) {
            Assertions.assertTrue(s.exists("q"), "Result should exist.");
        }
    }

    @Test
    @DisplayName("smq가 아닌 비어 있지 않은 파일은 열지 않는다")
    void nonEmptyFilesThatAreNotSmqFilesAreNotOpened() throws SQLException {
        final Path db;
        db = this.dir.resolve("other.db");
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
                Statement s = c.createStatement()) {
            s.execute("CREATE TABLE foreign_table(x)");
        }
        Assertions.assertThrows(
                IncompatibleStorageException.class,
                () -> SqliteStorage.open(db),
                "Open should throw IncompatibleStorageException.");
    }

    @Test
    @DisplayName("연결은 WAL synchronous NORMAL을 쓴다 — connection Uses Wal Journal")
    void connectionUsesWalJournal() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"))) {
            Assertions.assertEquals(
                    "wal",
                    s.inTransaction(c -> pragma(c, "journal_mode")),
                    "In transaction should match the expected value.");
        }
    }

    private Path copyV2SampleAfterIndexRollback() throws IOException, SQLException {
        final Path db;
        db = this.dir.resolve("v2.db");
        try (InputStream sample = Objects.requireNonNull(
                this.getClass().getResourceAsStream("/schema-samples/schema-v2-before-delayed-index.db"))) {
            Files.copy(sample, db);
        }
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db)) {
            c.setAutoCommit(false);
            SqliteSchema.ensureDelayedIdIndex(c);
            c.rollback();
        }
        return db;
    }

    @Test
    void v2SampleIsAvailable() throws IOException {
        try (InputStream sample =
                this.getClass().getResourceAsStream("/schema-samples/schema-v2-before-delayed-index.db")) {
            Assertions.assertNotNull(sample, "The version 2 sample should be available.");
        }
    }

    @Test
    void rolledBackDelayedIndexIsAbsent() throws IOException, SQLException {
        final Path db;
        db = this.copyV2SampleAfterIndexRollback();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
                Statement st = c.createStatement();
                ResultSet rs =
                        st.executeQuery("SELECT count(*) FROM sqlite_schema WHERE name = 'message_delayed_id'")) {
            if (!rs.next()) {
                throw new AssertionError("Expected a query result row");
            }
            Assertions.assertEquals(0, rs.getInt(1), "The rolled-back index should be absent.");
        }
    }

    @Test
    void reopeningV2SampleInstallsDelayedIndex() throws IOException, SQLException {
        final Path db;
        db = this.copyV2SampleAfterIndexRollback();
        try (SqliteStorage storage = SqliteStorage.open(db)) {
            assertSearchesIndex(
                    explain(
                            storage,
                            c -> c.prepareStatement(
                                    "EXPLAIN QUERY PLAN "
                                            + "SELECT MIN(id) FROM message INDEXED BY message_delayed_id WHERE queue_id = ? AND available_at IS NOT NULL"),
                            1L),
                    "message_delayed_id",
                    "(queue_id=?)",
                    false);
        }
    }

    @Test
    void reopeningV2SampleUpgradesTheSchemaVersion() throws IOException, SQLException {
        final Path db;
        db = this.copyV2SampleAfterIndexRollback();
        try (SqliteStorage storage = SqliteStorage.open(db)) {
            Assertions.assertEquals(
                    "3", storage.inTransaction(c -> pragma(c, "user_version")), "The schema version should be 3.");
        }
    }

    private static Stream<Arguments> pullQueryPlans() {
        final List<Object> pullBindings;
        pullBindings = List.of(1L, 3, Long.MAX_VALUE, 10);
        return Stream.of(
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "SELECT id FROM message WHERE queue_id = ? AND lease_deadline IS NULL AND available_at IS NULL AND delivery_count < ? AND id <= ? ORDER BY id LIMIT ?"),
                        pullBindings,
                        "message_stored_ready",
                        "(queue_id=? AND id<?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "SELECT lease_token IS NOT NULL FROM message WHERE queue_id = ? AND lease_deadline IS NULL AND available_at IS NULL AND delivery_count < ? AND id <= ? ORDER BY id LIMIT ?"),
                        pullBindings,
                        "message_stored_ready",
                        "(queue_id=? AND id<?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "SELECT id, payload, headers, delivery_count, lease_token IS NOT NULL FROM message WHERE queue_id = ? AND lease_deadline IS NULL AND available_at IS NULL AND delivery_count > 0 AND delivery_count >= ? ORDER BY delivery_count, id LIMIT ?"),
                        List.of(1L, 3, 10),
                        "message_redelivered_ready",
                        "(queue_id=? AND delivery_count>?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "SELECT MIN(id) FROM message INDEXED BY message_delayed_id WHERE queue_id = ? AND available_at IS NOT NULL"),
                        List.of(1L),
                        "message_delayed_id",
                        "(queue_id=?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement("EXPLAIN QUERY PLAN " + SqliteStorage.SELECT_OLDEST_READY),
                        List.of(1L),
                        "message_stored_ready",
                        "(queue_id=?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement("EXPLAIN QUERY PLAN " + SqliteRemoval.SELECT_LAST_MESSAGES),
                        List.of(1L, Long.MAX_VALUE, 10),
                        "message_ready",
                        "(queue_id=? AND id<?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery) c -> c.prepareStatement("EXPLAIN QUERY PLAN " + SqliteRemoval.DELETE_RANGE),
                        List.of(1L, 0L, Long.MAX_VALUE),
                        "message_ready",
                        "(queue_id=? AND id>? AND id<?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "SELECT 1 FROM message INDEXED BY message_lease_deadline WHERE queue_id = ? AND lease_deadline > ? LIMIT 1"),
                        List.of(1L, 0L),
                        "message_lease_deadline",
                        "(queue_id=? AND lease_deadline>?)",
                        true),
                Arguments.of(
                        (SqlPreparedQuery)
                                c -> c.prepareStatement(
                                        "EXPLAIN QUERY PLAN "
                                                + "UPDATE message SET lease_deadline = NULL WHERE queue_id = ? AND lease_deadline <= ?"),
                        List.of(1L, 0L),
                        "message_lease_deadline",
                        "(queue_id=? AND lease_deadline<?)",
                        false),
                Arguments.of(
                        (SqlPreparedQuery) c -> c.prepareStatement("EXPLAIN QUERY PLAN "
                                + "UPDATE message SET available_at = NULL WHERE queue_id = ? AND available_at <= ?"),
                        List.of(1L, 0L),
                        "message_available_at",
                        "(queue_id=? AND available_at<?)",
                        false));
    }

    @ParameterizedTest
    @MethodSource("pullQueryPlans")
    void pullQuerySeeksByStoredStateAndDeadline(
            final SqlPreparedQuery sql,
            final List<Object> bindings,
            final String index,
            final String constraints,
            final boolean covering) {
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("smq.db"))) {
            assertSearchesIndex(explain(storage, sql, bindings.toArray()), index, constraints, covering);
        }
    }

    private static String explain(final SqliteStorage storage, final SqlPreparedQuery query, final Object... bindings) {
        return storage.inTransaction(c -> {
            final List<String> rows;
            rows = new ArrayList<>();
            try (PreparedStatement ps = query.prepare(c)) {
                for (int i = 0; i < bindings.length; i++) {
                    ps.setObject(i + 1, bindings[i]);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(rs.getString("detail"));
                    }
                }
            }
            return String.join("\n", rows);
        });
    }

    @FunctionalInterface
    private interface SqlPreparedQuery {
        PreparedStatement prepare(Connection connection) throws SQLException;
    }

    private static void assertSearchesIndex(
            final String plan, final String index, final String constraints, final boolean covering) {
        Assertions.assertTrue(
                !plan.contains("SCAN message")
                        && !plan.contains("TEMP B-TREE")
                        && (!covering || plan.contains("USING COVERING INDEX"))
                        && plan.lines()
                                .anyMatch(row -> row.startsWith("SEARCH message USING ")
                                        && row.endsWith("INDEX " + index + " " + constraints)),
                plan);
    }

    @Test
    @DisplayName("파일이 생성된다")
    void aFileIsCreated() {
        final Path db;
        db = this.dir.resolve("smq.db");
        SqliteStorage.open(db).close();
        Assertions.assertTrue(Files.exists(db), "Database should exist.");
    }

    @Test
    @DisplayName("발행 배치 중간에 실패하면 저장소가 하나도 반영하지 않는다 — check 1")
    void ifThePublishBatchFailsInTheMiddleNoChangesAreReflectedInTheRepositoryCheck1() {
        try (SqliteStorage s = SqliteStorageTestFixtures.openFailingOnSecondInsert(this.dir)) {
            final OutgoingMessage ok;
            final OutgoingMessage bad;
            final Throwable assertionValue1;
            s.declare("q", QueueOptions.defaults());
            ok = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of());
            bad = new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of());
            assertionValue1 =
                    captureThrowable(() -> s.publish("q", List.of(ok, bad), InstantSource.fixed(Instant.EPOCH)));
            Assertions.assertInstanceOf(
                    RuntimeException.class, assertionValue1, "Publish should throw RuntimeException.");
        }
    }

    @Test
    @DisplayName("발행 배치 중간에 실패하면 저장소가 하나도 반영하지 않는다 — check 2")
    void ifThePublishBatchFailsInTheMiddleNoChangesAreReflectedInTheRepositoryCheck2() {
        try (SqliteStorage s = SqliteStorageTestFixtures.openFailingOnSecondInsert(this.dir)) {
            final OutgoingMessage ok;
            final OutgoingMessage bad;
            final long assertionValue2Argument2;
            s.declare("q", QueueOptions.defaults());
            ok = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of());
            bad = new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of());
            evaluate(captureThrowable(() -> s.publish("q", List.of(ok, bad), InstantSource.fixed(Instant.EPOCH))));
            assertionValue2Argument2 = s.counts("q").ready();
            Assertions.assertEquals(0L, assertionValue2Argument2, "Ready should match the expected value.");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("돌려줄 메시지가 없는 꺼내기는 WAL을 늘리지 않는다")
    void pullWithoutADeliverableMessageDoesNotGrowTheWal(final boolean singleActiveConsumer) throws IOException {
        final InstantSource clock;
        final long before;
        final List<Integer> pulled;
        clock = InstantSource.fixed(Instant.EPOCH);
        pulled = new ArrayList<>();
        try (SqliteStorage storage = SqliteStorage.open(this.dir.resolve("smq.db"))) {
            storage.declare("q", QueueOptions.defaults().singleActiveConsumer(singleActiveConsumer));
            if (singleActiveConsumer) {
                final OutgoingMessage message;
                message = new OutgoingMessage(Payload.copyOf(new byte[0]), Map.of());
                storage.publish("q", List.of(message, message), clock);
                storage.pull("q", 1, Duration.ofSeconds(30L), clock);
            }
            before = Files.size(this.dir.resolve("smq.db-wal"));
            for (int i = 0; i < 20; i++) {
                pulled.add(storage.pull("q", 1, Duration.ofSeconds(30L), clock)
                        .messages()
                        .size());
            }
            Assertions.assertEquals(
                    new EmptyPulls(before, Collections.nCopies(20, 0)),
                    new EmptyPulls(Files.size(this.dir.resolve("smq.db-wal")), pulled),
                    "Empty pulls should write no WAL frame.");
        }
    }

    private record EmptyPulls(long walBytes, List<Integer> pulled) {}

    @Test
    @DisplayName("큐 존재와 옵션 조회는 쓰기 트랜잭션을 열지 않는다 — check 1")
    void checkingTheExistenceOfAQueueAndQueryingOptionsDoesNotOpenAWriteTransaction() {
        final QueueLookupCheckResult result;
        result = SqliteJdbcProxies.exerciseQueueLookupWithoutWriteTransaction(this.dir);
        Assertions.assertTrue(result.existsQ(), "Result should exist.");
    }

    @Test
    @DisplayName("큐 존재와 옵션 조회는 쓰기 트랜잭션을 열지 않는다 — check 2")
    void checkingTheExistenceOfAQueueAndQueryingOptionsDoesNotOpenAWriteTransactionCheck2() {
        final QueueLookupCheckResult result;
        result = SqliteJdbcProxies.exerciseQueueLookupWithoutWriteTransaction(this.dir);
        Assertions.assertTrue(result.optionsQPresent(), "Options should be present.");
    }

    @Test
    @DisplayName("큐 존재와 옵션 조회는 쓰기 트랜잭션을 열지 않는다 — check 3")
    void checkingTheExistenceOfAQueueAndQueryingOptionsDoesNotOpenAWriteTransactionCheck3() {
        final QueueLookupCheckResult result;
        result = SqliteJdbcProxies.exerciseQueueLookupWithoutWriteTransaction(this.dir);
        Assertions.assertFalse(result.existsMissing(), "Result should not exist.");
    }

    @Test
    @DisplayName("큐 존재와 옵션 조회는 쓰기 트랜잭션을 열지 않는다 — check 4")
    void checkingTheExistenceOfAQueueAndQueryingOptionsDoesNotOpenAWriteTransactionCheck4() {
        final QueueLookupCheckResult result;
        result = SqliteJdbcProxies.exerciseQueueLookupWithoutWriteTransaction(this.dir);
        Assertions.assertTrue(result.optionsMissingEmpty(), "Options should be empty.");
    }

    @Test
    @DisplayName("큐 존재와 옵션 조회는 쓰기 트랜잭션을 열지 않는다 — check 5")
    void checkingTheExistenceOfAQueueAndQueryingOptionsDoesNotOpenAWriteTransactionCheck5() {
        final QueueLookupCheckResult result;
        result = SqliteJdbcProxies.exerciseQueueLookupWithoutWriteTransaction(this.dir);
        Assertions.assertEquals(result.beginsBefore(), result.beginsAfter(), "Begins should match the expected value.");
    }

    @Test
    void cachedStatementIsReusedAndClosedWithStorageCheck1() throws SQLException {
        final List<PreparedStatement> prepared;
        prepared = new ArrayList<>();
        try (SqliteStorage storage =
                SqliteStorage.open(this.dir.resolve("statement-cache.db"), Deadline.DEFAULT_LOCK_WAIT_FLOOR, path -> {
                    final Connection real;
                    real = SqliteStorage.connect(path);
                    return proxyOf(Connection.class, (p, m, a) -> {
                        try {
                            final Object result;
                            result = m.invoke(real, a);
                            if ("prepareStatement".equals(m.getName())
                                    && a != null
                                    && "SELECT id FROM queue WHERE name = ?".equals(a[0])) {
                                prepared.add(requireType(result, PreparedStatement.class));
                            }
                            return result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
                })) {
            final int assertionValue1Argument2;
            storage.declare("q", QueueOptions.defaults());
            storage.counts("q");
            storage.counts("q");
            assertionValue1Argument2 = prepared.size();
            Assertions.assertEquals(1, assertionValue1Argument2, "Size should match the expected value.");
            evaluate(prepared.get(0).isClosed());
        }
        evaluate(prepared.get(0).isClosed());
    }

    @Test
    void cachedStatementIsReusedAndClosedWithStorageCheck2() throws SQLException {
        final List<PreparedStatement> prepared;
        prepared = new ArrayList<>();
        try (SqliteStorage storage =
                SqliteStorage.open(this.dir.resolve("statement-cache.db"), Deadline.DEFAULT_LOCK_WAIT_FLOOR, path -> {
                    final Connection real;
                    real = SqliteStorage.connect(path);
                    return proxyOf(Connection.class, (p, m, a) -> {
                        try {
                            final Object result;
                            result = m.invoke(real, a);
                            if ("prepareStatement".equals(m.getName())
                                    && a != null
                                    && "SELECT id FROM queue WHERE name = ?".equals(a[0])) {
                                prepared.add(requireType(result, PreparedStatement.class));
                            }
                            return result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
                })) {
            final boolean assertionValue2Argument1;
            storage.declare("q", QueueOptions.defaults());
            storage.counts("q");
            storage.counts("q");
            assertionValue2Argument1 = prepared.get(0).isClosed();
            Assertions.assertFalse(assertionValue2Argument1, "Prepared should not be closed.");
        }
        evaluate(prepared.get(0).isClosed());
    }

    @Test
    void cachedStatementIsReusedAndClosedWithStorageCheck3() throws SQLException {
        final List<PreparedStatement> prepared;
        final boolean assertionValue3Argument1;
        prepared = new ArrayList<>();
        try (SqliteStorage storage =
                SqliteStorage.open(this.dir.resolve("statement-cache.db"), Deadline.DEFAULT_LOCK_WAIT_FLOOR, path -> {
                    final Connection real;
                    real = SqliteStorage.connect(path);
                    return proxyOf(Connection.class, (p, m, a) -> {
                        try {
                            final Object result;
                            result = m.invoke(real, a);
                            if ("prepareStatement".equals(m.getName())
                                    && a != null
                                    && "SELECT id FROM queue WHERE name = ?".equals(a[0])) {
                                prepared.add(requireType(result, PreparedStatement.class));
                            }
                            return result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
                })) {
            storage.declare("q", QueueOptions.defaults());
            storage.counts("q");
            storage.counts("q");
            evaluate(prepared.get(0).isClosed());
        }
        assertionValue3Argument1 = prepared.get(0).isClosed();
        Assertions.assertTrue(assertionValue3Argument1, "Prepared should be closed.");
    }

    @Test
    void pullTransfersLargeReadyCountWithoutOverflow() {
        final long promoted;
        promoted = 2_147_483_648L;
        Assertions.assertEquals(
                promoted,
                SqliteJdbcProxies.pullWithLargePromotedCount(this.dir, promoted).ready(),
                "Ready should match the expected value.");
    }

    @Test
    void pullTransfersLargeDelayedCountWithoutOverflow() {
        final long promoted;
        promoted = 2_147_483_648L;
        Assertions.assertEquals(
                -promoted,
                SqliteJdbcProxies.pullWithLargePromotedCount(this.dir, promoted).delayed(),
                "Delayed should match the expected value.");
    }

    @Test
    @DisplayName("손상된 헤더는 꺼내기에서 저장소 오류다")
    void aCorruptedHeaderIsAStorageErrorDuringDequeueing() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("bad.db"))) {
            s.declare("q", QueueOptions.defaults());
            s.publish("q", List.of(message()), InstantSource.fixed(Instant.EPOCH));
            Assertions.assertAll(List.<Executable>of(
                    () -> exerciseMalformedHeaders(s, "000000017fffffff"),
                    () -> exerciseMalformedHeaders(s, "ffffffff"),
                    () -> exerciseMalformedHeaders(s, "00000001ffffffff0000000000000000"),
                    () -> exerciseMalformedHeaders(s, "000000017fffffff0000000000000000")));
        }
    }

    private static void exerciseMalformedHeaders(final SqliteStorage storage, final String headers) {
        storage.inTransaction(c -> {
            try (PreparedStatement ps = c.prepareStatement("UPDATE message SET headers = ?")) {
                ps.setBytes(1, HexFormat.of().parseHex(headers));
                ps.executeUpdate();
            }
            return Boolean.TRUE;
        });
        Assertions.assertThrows(
                SmqStorageException.class,
                () -> storage.pull("q", 1, Duration.ofSeconds(1L), InstantSource.fixed(Instant.EPOCH)),
                "Pull should reject malformed message headers.");
    }

    @Test
    @DisplayName("연결은 WAL synchronous NORMAL을 쓴다 — connection Uses Normal Synchronous Mode")
    void connectionUsesNormalSynchronousMode() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"))) {
            Assertions.assertEquals(
                    "1",
                    s.inTransaction(c -> pragma(c, "synchronous")),
                    "In transaction should match the expected value.");
        }
    }

    @Test
    @DisplayName("다시 열어도 shm 없이 열리고 synchronous NORMAL이 걸린다 — check 1")
    void reopeningUsesNormalSynchronousModeWithoutShmCheck1() {
        final Path db;
        final Path shm;
        db = this.dir.resolve("smq.db");
        shm = Path.of(db + "-shm");
        try (SqliteStorage s = SqliteStorage.open(db)) {
            final String assertionValue1Argument2;
            s.declare("q", QueueOptions.defaults());
            assertionValue1Argument2 = s.inTransaction(c -> pragma(c, "journal_mode"));
            Assertions.assertEquals("wal", assertionValue1Argument2, "In transaction should match the expected value.");
        }
        try (SqliteStorage s = SqliteStorage.open(db)) {
            s.publish("q", List.of(message()), InstantSource.fixed(Instant.EPOCH));
            evaluate(Files.exists(shm));
            evaluate(s.inTransaction(c -> pragma(c, "synchronous")));
            evaluate(s.inTransaction(c -> pragma(c, "locking_mode")));
        }
    }

    @Test
    @DisplayName("다시 열어도 shm 없이 열리고 synchronous NORMAL이 걸린다 — check 2")
    void reopeningUsesNormalSynchronousModeWithoutShmCheck2() {
        final Path db;
        final Path shm;
        db = this.dir.resolve("smq.db");
        shm = Path.of(db + "-shm");
        try (SqliteStorage s = SqliteStorage.open(db)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.inTransaction(c -> pragma(c, "journal_mode")));
        }
        try (SqliteStorage s = SqliteStorage.open(db)) {
            final boolean assertionValue2Argument1;
            s.publish("q", List.of(message()), InstantSource.fixed(Instant.EPOCH));
            assertionValue2Argument1 = Files.exists(shm);
            Assertions.assertFalse(assertionValue2Argument1, "다시 열어도 -shm이 생기면 안 된다");
            evaluate(s.inTransaction(c -> pragma(c, "synchronous")));
            evaluate(s.inTransaction(c -> pragma(c, "locking_mode")));
        }
    }

    @Test
    @DisplayName("다시 열어도 shm 없이 열리고 synchronous NORMAL이 걸린다 — check 3")
    void reopeningUsesNormalSynchronousModeWithoutShmCheck3() {
        final Path db;
        final Path shm;
        db = this.dir.resolve("smq.db");
        shm = Path.of(db + "-shm");
        try (SqliteStorage s = SqliteStorage.open(db)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.inTransaction(c -> pragma(c, "journal_mode")));
        }
        try (SqliteStorage s = SqliteStorage.open(db)) {
            final String assertionValue3Argument2;
            s.publish("q", List.of(message()), InstantSource.fixed(Instant.EPOCH));
            evaluate(Files.exists(shm));
            assertionValue3Argument2 = s.inTransaction(c -> pragma(c, "synchronous"));
            Assertions.assertEquals("1", assertionValue3Argument2, "In transaction should match the expected value.");
            evaluate(s.inTransaction(c -> pragma(c, "locking_mode")));
        }
    }

    @Test
    @DisplayName("다시 열어도 shm 없이 열리고 synchronous NORMAL이 걸린다 — check 4")
    void reopeningUsesNormalSynchronousModeWithoutShmCheck4() {
        final Path db;
        final Path shm;
        db = this.dir.resolve("smq.db");
        shm = Path.of(db + "-shm");
        try (SqliteStorage s = SqliteStorage.open(db)) {
            s.declare("q", QueueOptions.defaults());
            evaluate(s.inTransaction(c -> pragma(c, "journal_mode")));
        }
        try (SqliteStorage s = SqliteStorage.open(db)) {
            final String assertionValue4Argument2;
            s.publish("q", List.of(message()), InstantSource.fixed(Instant.EPOCH));
            evaluate(Files.exists(shm));
            evaluate(s.inTransaction(c -> pragma(c, "synchronous")));
            assertionValue4Argument2 = s.inTransaction(c -> pragma(c, "locking_mode"));
            Assertions.assertEquals(
                    "exclusive", assertionValue4Argument2, "In transaction should match the expected value.");
        }
    }

    private static OutgoingMessage message() {
        return new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of());
    }

    @Test
    @DisplayName("locking mode 결과가 exclusive가 아니면 SQLException이다 — lockingModeAcceptsExclusive")
    void lockingModeAcceptsExclusive() {
        Assertions.assertDoesNotThrow(
                () -> SqliteStorage.requireExclusive("exclusive"),
                "Require exclusive should complete without an exception.");
    }

    @Test
    @DisplayName("locking mode 결과가 exclusive가 아니면 SQLException이다 — lockingModeAcceptsUppercaseExclusive")
    void lockingModeAcceptsUppercaseExclusive() {
        Assertions.assertDoesNotThrow(
                () -> SqliteStorage.requireExclusive("EXCLUSIVE"),
                "Require exclusive should complete without an exception.");
    }

    @Test
    @DisplayName("locking mode 결과가 exclusive가 아니면 SQLException이다 — lockingModeRejectsNormal")
    void lockingModeRejectsNormal() {
        Assertions.assertThrows(
                SQLException.class,
                () -> SqliteStorage.requireExclusive("normal"),
                "Require exclusive should throw SQLException.");
    }

    @Test
    @DisplayName("locking mode 결과가 exclusive가 아니면 SQLException이다 — lockingModeRejectsNull")
    void lockingModeRejectsNull() {
        Assertions.assertThrows(
                SQLException.class,
                () -> SqliteStorage.requireExclusive(null),
                "Require exclusive should throw SQLException.");
    }

    @Test
    @DisplayName("연결을 열면 locking mode가 exclusive다")
    void whenAConnectionIsOpenedTheLockingModeIsExclusive() throws SQLException {
        try (Connection c = SqliteStorage.connect(this.dir.resolve("x.db"));
                Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("PRAGMA locking_mode")) {
            if (!rs.next()) {
                throw new AssertionError("Expected a query result row");
            }
            Assertions.assertEquals("exclusive", rs.getString(1), "String should match the expected value.");
        }
    }
}
