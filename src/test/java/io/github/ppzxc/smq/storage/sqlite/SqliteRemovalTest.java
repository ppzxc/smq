package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.captureThrowable;

import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.LeaseToken;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.Result;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
class SqliteRemovalTest {

    private static final InstantSource CLOCK = InstantSource.fixed(Instant.EPOCH);
    private static final Duration LEASE = Duration.ofMinutes(1L);
    private static final int MESSAGES = 2 * SqliteRemoval.BATCH_MESSAGES + 1;
    private static final QueueCounts EMPTY = new QueueCounts(0L, 0L, 0L);
    private static final Logger LOGGER = Logger.getLogger(SqliteStorage.class.getPackageName());

    @TempDir
    Path dir;

    private volatile SqliteJdbcProxies.SqlHook hook = sql -> {};

    private SqliteStorage open() {
        return SqliteStorage.open(
                this.dir.resolve("smq.db"),
                Duration.ZERO,
                path -> SqliteJdbcProxies.intercepting(SqliteStorage.connect(path), this::beforeSql));
    }

    private void beforeSql(final String sql) throws SQLException {
        this.hook.before(sql);
    }

    private SqliteStorage openWithMessages(final QueueOptions options) {
        final SqliteStorage storage;
        storage = this.open();
        storage.declare("dead", QueueOptions.defaults());
        storage.declare("other", QueueOptions.defaults());
        storage.declare("q", options);
        storage.publish("other", messages(1), CLOCK);
        storage.publish("q", messages(MESSAGES), CLOCK);
        storage.publish("other", messages(1), CLOCK);
        return storage;
    }

    private static List<OutgoingMessage> messages(final int count) {
        return Collections.nCopies(count, OutgoingMessage.of(new byte[] {1}));
    }

    private void beforeBatch(final int number, final SqliteJdbcProxies.SqlHook action) {
        final AtomicInteger batches;
        batches = new AtomicInteger();
        this.hook = sql -> {
            if (SqliteRemoval.DELETE_RANGE.equals(sql) && batches.incrementAndGet() == number) {
                action.before(sql);
            }
        };
    }

    private void failFromBatch(final int number) {
        this.beforeBatch(number, sql -> {
            this.hook = later -> {
                if (SqliteRemoval.DELETE_RANGE.equals(later)) {
                    throw new SQLException("later batch");
                }
            };
            throw new SQLException("batch " + number);
        });
    }

    private record Rows(long queues, long messages) {

        static Rows of(final SqliteStorage storage) {
            return storage.inTransaction(c -> {
                try (Statement s = c.createStatement();
                        ResultSet rs =
                                s.executeQuery("SELECT (SELECT count(*) FROM queue), (SELECT count(*) FROM message)")) {
                    return new Rows(rs.getLong(1), rs.getLong(2));
                }
            });
        }
    }

    private static List<String> logged(final Runnable action) {
        final List<String> records;
        final Handler handler;
        records = Collections.synchronizedList(new ArrayList<>());
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    records.add(record.getLevel() + " " + record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        LOGGER.addHandler(handler);
        try {
            action.run();
        } finally {
            LOGGER.removeHandler(handler);
        }
        return records;
    }

    private record Stopped(boolean deleted, boolean exists, List<String> queues, long rows) {}

    @Test
    @DisplayName("삭제가 중간에 멈춰도 큐는 삭제된 상태이고 delete는 true를 돌려준다")
    void stoppedDeletionStillDeletesTheQueue() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            final boolean deleted;
            this.failFromBatch(2);
            deleted = storage.delete("q");
            Assertions.assertEquals(
                    new Stopped(true, false, List.of("dead", "other"), MESSAGES + 2L - SqliteRemoval.BATCH_MESSAGES),
                    new Stopped(
                            deleted,
                            storage.exists("q"),
                            storage.queues(),
                            Rows.of(storage).messages()),
                    "The queue should be gone although some of its messages remain in the file.");
        }
    }

    @Test
    @DisplayName("삭제가 중간에 멈추면 WARNING을 한 번 남긴다")
    void stoppedDeletionLogsOneWarning() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            this.failFromBatch(2);
            Assertions.assertEquals(
                    List.of("WARNING messages of a deleted queue remain in the file; the next open removes them"),
                    logged(() -> storage.delete("q")),
                    "The remaining messages should be reported once.");
        }
    }

    @Test
    @DisplayName("삭제가 중간에 멈춰도 삭제한 큐가 쓰던 dead letter 큐를 지울 수 있다")
    void stoppedDeletionReleasesTheDeadLetterQueue() {
        try (SqliteStorage storage =
                this.openWithMessages(QueueOptions.defaults().deadLetterQueue("dead"))) {
            this.failFromBatch(1);
            storage.delete("q");
            Assertions.assertTrue(storage.delete("dead"), "A deleted queue should not hold its dead letter queue.");
        }
    }

    private record Refused(List<Outcome> outcomes, QueueCounts dead, long rows, List<String> logged) {}

    private static Refused refused(final SqliteStorage storage, final Supplier<List<Outcome>> use) {
        final List<Outcome> outcomes;
        final List<String> records;
        final long rows;
        outcomes = new ArrayList<>();
        rows = Rows.of(storage).messages();
        records = logged(() -> outcomes.addAll(use.get()));
        return new Refused(outcomes, storage.counts("dead"), Rows.of(storage).messages() - rows, records);
    }

    private PullResult pullThenStopDeletion(final SqliteStorage storage) {
        final PullResult pulled;
        pulled = storage.pull("q", 1, LEASE, CLOCK);
        this.failFromBatch(1);
        storage.delete("q");
        return pulled;
    }

    @ParameterizedTest
    @EnumSource(Disposition.Kind.class)
    @DisplayName("삭제가 끝나기 전에도 삭제한 큐의 정산은 STALE이고 아무것도 바꾸지 않는다")
    void settlingDuringTheDeletionIsStale(final Disposition.Kind kind) {
        try (SqliteStorage storage =
                this.openWithMessages(QueueOptions.defaults().deadLetterQueue("dead"))) {
            final PullResult pulled;
            final MessageId id;
            final LeaseToken token;
            pulled = this.pullThenStopDeletion(storage);
            id = pulled.messages().getFirst().id();
            token = Objects.requireNonNull(pulled.token());
            Assertions.assertEquals(
                    new Refused(List.of(Outcome.STALE), EMPTY, 0L, List.of()),
                    refused(
                            storage,
                            () -> storage.settle(token, List.of(new Disposition(id, kind)), CLOCK).stream()
                                    .map(Result::outcome)
                                    .toList()),
                    "A lease of a deleted queue should not work, and nothing should be dead-lettered.");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("삭제가 끝나기 전에도 삭제한 큐의 리스 연장은 STALE이다")
    void extendingDuringTheDeletionIsStale(final boolean singleActiveConsumer) {
        try (SqliteStorage storage =
                this.openWithMessages(QueueOptions.defaults().singleActiveConsumer(singleActiveConsumer))) {
            final PullResult pulled;
            final MessageId id;
            final LeaseToken token;
            pulled = this.pullThenStopDeletion(storage);
            id = pulled.messages().getFirst().id();
            token = Objects.requireNonNull(pulled.token());
            Assertions.assertEquals(
                    new Refused(List.of(Outcome.STALE), EMPTY, 0L, List.of()),
                    refused(
                            storage,
                            () -> storage.extend(token, List.of(id), LEASE, CLOCK).results().stream()
                                    .map(Result::outcome)
                                    .toList()),
                    "A lease of a deleted queue should not be extended.");
        }
    }

    @Test
    @DisplayName("멈춘 삭제는 다음에 열 때 끝난다")
    void reopeningFinishesTheDeletion() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            this.failFromBatch(2);
            storage.delete("q");
        }
        this.hook = sql -> {};
        try (SqliteStorage storage = this.open()) {
            Assertions.assertEquals(
                    List.of(new Rows(2L, 2L), new QueueCounts(2L, 0L, 0L)),
                    List.of(Rows.of(storage), storage.counts("other")),
                    "Only the messages of the other queue should remain.");
        }
    }

    @Test
    @DisplayName("열 때 남은 메시지를 지우지 못해도 저장소는 열리고 다른 큐를 쓸 수 있다")
    void storageOpensWhenTheRemainingMessagesCannotBeRemoved() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            this.failFromBatch(1);
            storage.delete("q");
        }
        this.failFromBatch(1);
        try (SqliteStorage storage = this.open()) {
            storage.declare("q", QueueOptions.defaults());
            Assertions.assertEquals(
                    List.of(List.of("dead", "other", "q"), new QueueCounts(2L, 0L, 0L), EMPTY),
                    List.of(storage.queues(), storage.counts("other"), storage.counts("q")),
                    "The leftover should stay hidden, and the redeclared queue should start empty.");
        }
    }

    @Test
    @DisplayName("삭제의 첫 커밋이 실패하면 예외를 던지고 큐를 그대로 둔다")
    void failedFirstStepKeepsTheQueue() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            final Throwable failure;
            this.hook = sql -> {
                if (sql.startsWith("UPDATE queue SET name")) {
                    throw new SQLException("first step");
                }
            };
            failure = captureThrowable(() -> storage.delete("q"));
            Assertions.assertEquals(
                    List.of(SmqStorageException.class, new QueueCounts(MESSAGES, 0L, 0L)),
                    List.of(failure.getClass(), storage.counts("q")),
                    "The queue should keep its messages.");
        }
    }

    private static void enqueue(final QueuedCalls calls, final Callable<?> action) {
        try {
            calls.add(action);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    @DisplayName("삭제가 끝나기 전에 다른 큐에 발행하고 같은 이름으로 다시 선언할 수 있다")
    void otherOperationsRunBetweenTheBatchesOfADeletion() throws InterruptedException {
        final List<Object> seen;
        final QueuedCalls calls;
        seen = new ArrayList<>();
        calls = QueuedCalls.behind(Runnable::run);
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            this.beforeBatch(1, first -> {
                enqueue(calls, () -> storage.publish("other", messages(1), CLOCK));
                enqueue(calls, () -> {
                    storage.declare("q", QueueOptions.defaults());
                    return true;
                });
                this.beforeBatch(2, second -> {
                    seen.add(storage.counts("other"));
                    seen.add(storage.counts("q"));
                });
            });
            storage.delete("q");
            calls.finish();
            seen.add(storage.exists("q"));
            seen.add(Rows.of(storage).messages());
        }
        Assertions.assertEquals(
                List.of(new QueueCounts(3L, 0L, 0L), EMPTY, true, 3L),
                seen,
                "Both operations should commit before the last batch, and the new queue should survive the deletion.");
    }

    private record Counted(QueueCounts counted, QueueCounts stored) {

        static Counted of(final SqliteStorage storage) {
            return new Counted(storage.counts("q"), ExactCounts.stored(storage, "q"));
        }
    }

    @Test
    @DisplayName("purge가 중간에 실패하면 예외를 던지고 개수는 남은 메시지와 같다")
    void failedPurgeKeepsTheCountsExact() {
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            final Throwable failure;
            final QueueCounts left;
            storage.pull("q", 1, LEASE, CLOCK);
            this.failFromBatch(2);
            failure = captureThrowable(() -> storage.purge("q"));
            left = new QueueCounts(SqliteRemoval.BATCH_MESSAGES, 1L, 0L);
            Assertions.assertEquals(
                    List.of(SmqStorageException.class, new Counted(left, left)),
                    List.of(failure.getClass(), Counted.of(storage)),
                    "The first batch should stay removed and counted.");
        }
    }

    @Test
    @DisplayName("purge 중에 발행한 메시지는 남는다")
    void messagesPublishedDuringThePurgeRemain() throws InterruptedException {
        final QueuedCalls calls;
        calls = QueuedCalls.behind(Runnable::run);
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            final long removed;
            this.beforeBatch(1, sql -> enqueue(calls, () -> storage.publish("q", messages(1), CLOCK)));
            removed = storage.purge("q");
            calls.finish();
            Assertions.assertEquals(
                    List.of((long) MESSAGES, new QueueCounts(1L, 0L, 0L)),
                    List.of(removed, storage.counts("q")),
                    "Only the messages that were there at the start should be removed.");
        }
    }

    @Test
    @DisplayName("purge 중에 큐를 지우고 다시 선언하면 purge는 새 큐를 건드리지 않고 끝난다")
    void purgeStopsWhenTheQueueIsReplaced() throws InterruptedException {
        final QueuedCalls calls;
        calls = QueuedCalls.behind(Runnable::run);
        try (SqliteStorage storage = this.openWithMessages(QueueOptions.defaults())) {
            final long removed;
            this.beforeBatch(
                    1,
                    sql -> enqueue(calls, () -> {
                        storage.delete("q");
                        storage.declare("q", QueueOptions.defaults());
                        return storage.publish("q", messages(1), CLOCK);
                    }));
            removed = storage.purge("q");
            calls.finish();
            Assertions.assertEquals(
                    List.of((long) SqliteRemoval.BATCH_MESSAGES, new QueueCounts(1L, 0L, 0L), 3L),
                    List.of(removed, storage.counts("q"), Rows.of(storage).messages()),
                    "The purge should count only its own batch.");
        }
    }

    @Test
    @DisplayName("큰 메시지는 개수가 적어도 여러 번에 나눠 지운다")
    void largeMessagesAreRemovedInSeveralBatches() {
        final AtomicInteger batches;
        batches = new AtomicInteger();
        try (SqliteStorage storage = this.open()) {
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", Collections.nCopies(3, OutgoingMessage.of(new byte[1024 * 1024])), CLOCK);
            this.hook = sql -> {
                if ("COMMIT".equals(sql)) {
                    batches.incrementAndGet();
                }
            };
            storage.purge("q");
        }
        Assertions.assertTrue(batches.get() >= 3, "One commit should not carry all large messages: " + batches);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("나눠 지우는 동안 WAL을 조금씩 체크포인트한다")
    void removalCheckpointsTheWalInSmallSteps(final boolean purge) {
        final AtomicInteger checkpoints;
        checkpoints = new AtomicInteger();
        try (SqliteStorage storage = this.open()) {
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", messages(17 * SqliteRemoval.BATCH_MESSAGES), CLOCK);
            this.hook = sql -> {
                if (sql.startsWith("PRAGMA wal_checkpoint")) {
                    checkpoints.incrementAndGet();
                }
            };
            if (purge) {
                storage.purge("q");
            } else {
                storage.delete("q");
            }
        }
        Assertions.assertTrue(checkpoints.get() >= 2, "One large checkpoint would stall other queues: " + checkpoints);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("체크포인트가 실패해도 메시지를 모두 지운다")
    void failedCheckpointsDoNotStopTheRemoval(final boolean purge) {
        final int count;
        count = 17 * SqliteRemoval.BATCH_MESSAGES;
        try (SqliteStorage storage = this.open()) {
            final List<Object> removed;
            final List<String> warnings;
            removed = new ArrayList<>();
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", messages(count), CLOCK);
            this.hook = sql -> {
                if (sql.startsWith("PRAGMA wal_checkpoint")) {
                    throw new SQLException("checkpoint");
                }
            };
            warnings = logged(() -> removed.add(purge ? storage.purge("q") : storage.delete("q")));
            Assertions.assertEquals(
                    List.of(purge ? List.of((long) count) : List.of(true), new Rows(purge ? 1L : 0L, 0L), 1),
                    List.of(removed, Rows.of(storage), warnings.size()),
                    "A checkpoint failure should be logged once and should not reach the caller.");
        }
    }
}
