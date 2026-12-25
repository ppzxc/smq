package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;

import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.Uncheck;
import io.github.ppzxc.smq.storage.sqlite.QueuedCalls.Call;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
class TransactionExecutorGroupTest {

    private static final Logger EXECUTOR_LOGGER = Logger.getLogger(TransactionExecutor.class.getName());

    @TempDir
    Path dir;

    private Connection connection;
    private TransactionExecutor executor;

    private final AtomicInteger commits = new AtomicInteger();
    private final List<Integer> hooks = Collections.synchronizedList(new ArrayList<>());
    private volatile SqliteJdbcProxies.SqlHook hook = sql -> {};

    @BeforeEach
    void setUp() throws SQLException {
        this.connection = SqliteStorage.connect(this.dir.resolve("t.db"));
        try (Statement s = this.connection.createStatement()) {
            TransactionExecutor.configureWal(s);
            s.execute("CREATE TABLE t (v INTEGER)");
        }
        this.executor = new TransactionExecutor(SqliteJdbcProxies.intercepting(this.connection, sql -> {
            this.hook.before(sql);
            if ("COMMIT".equals(sql)) {
                this.commits.incrementAndGet();
            }
        }));
    }

    @AfterEach
    void tearDown() throws SQLException {
        this.connection.close();
    }

    private QueuedCalls behindRunningOperation() throws InterruptedException {
        return QueuedCalls.behind(block -> this.executor.execute(c -> {
            block.run();
            return true;
        }));
    }

    private static int insert(final Connection c, final int value) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("INSERT INTO t VALUES (?)")) {
            s.setInt(1, value);
            s.executeUpdate();
        }
        return value;
    }

    private int write(final int value) {
        return this.executor.execute(c -> insert(c, value), Deadline.NONE, () -> this.hooks.add(value));
    }

    private int publish(final int value) {
        return this.executor.executePublish(c -> insert(c, value), () -> this.hooks.add(value));
    }

    private int writeThenFail(final int value, final Throwable failure) {
        return this.executor.execute(
                c -> {
                    insert(c, value);
                    Captured.rethrowFailure(failure);
                    return value;
                },
                Deadline.NONE,
                () -> this.hooks.add(value));
    }

    private int writeThenFailAfterCommit(final int value, final Throwable failure) {
        return this.executor.execute(c -> insert(c, value), Deadline.NONE, () -> Captured.rethrowUnchecked(failure));
    }

    private static List<Integer> rows(final Connection c) throws SQLException {
        final List<Integer> values;
        values = new ArrayList<>();
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT v FROM t ORDER BY rowid")) {
            while (rs.next()) {
                values.add(rs.getInt(1));
            }
        }
        return values;
    }

    private static List<Object> outcomes(final Call<?>... calls) throws InterruptedException {
        final List<Object> outcomes;
        outcomes = new ArrayList<>();
        for (final Call<?> call : calls) {
            outcomes.add(call.outcome());
        }
        return outcomes;
    }

    private record Seen(List<?> outcomes, List<Integer> hooks, List<Integer> rows) {}

    private Seen seen(final Call<?>... calls) throws InterruptedException, SQLException {
        return new Seen(outcomes(calls), List.copyOf(this.hooks), rows(this.connection));
    }

    @Test
    @DisplayName("기다리던 연산은 한 커밋에 함께 실리고 저마다 자기 결과를 받는다")
    void waitingOperationsShareOneCommit() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final List<Integer> expected;
        final Call<?>[] calls;
        expected = List.of(1, 2, 3, 4, 5, 6, 7, 8);
        queued = this.behindRunningOperation();
        calls = new Call<?>[expected.size()];
        for (final int value : expected) {
            calls[value - 1] = queued.add(() -> this.write(value));
        }
        queued.finish();
        Assertions.assertEquals(
                List.of(1, new Seen(expected, expected, expected)),
                List.of(this.commits.get(), this.seen(calls)),
                "All waiting operations should be stored by one commit.");
    }

    @Test
    @DisplayName("발행과 다른 연산이 함께 기다리면 다른 연산이 먼저 돌고 같은 커밋에 실린다")
    void otherOperationsRunBeforeWaitingPublishes() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> publish;
        final Call<Integer> write;
        queued = this.behindRunningOperation();
        publish = queued.add(() -> this.publish(1));
        write = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                List.of(1, new Seen(List.of(1, 2), List.of(2, 1), List.of(2, 1))),
                List.of(this.commits.get(), this.seen(publish, write)),
                "The write should run first and share the commit with the publish.");
    }

    @Test
    @DisplayName("함께 기다리던 발행은 커밋을 나눠 쓴다")
    void waitingPublishesShareCommits() throws InterruptedException {
        final QueuedCalls queued;
        queued = this.behindRunningOperation();
        for (int i = 0; i < 20; i++) {
            final int value;
            value = i;
            queued.add(() -> this.publish(value));
        }
        queued.finish();
        Assertions.assertTrue(
                this.commits.get() < 10, () -> "20 waiting publishes needed " + this.commits.get() + " commits.");
    }

    @Test
    @DisplayName("한 트랜잭션은 발행에 정한 시간을 쓰면 커밋하고 나머지 발행은 다음 커밋에 싣는다")
    void publishesBeyondTheTimeBudgetGoToTheNextCommit() throws InterruptedException {
        final QueuedCalls queued;
        queued = this.behindRunningOperation();
        for (int i = 0; i < 3; i++) {
            queued.add(() -> this.executor.executePublish(c -> busyFor(Duration.ofMillis(6L)), () -> {}));
        }
        queued.finish();
        Assertions.assertEquals(3, this.commits.get(), "Each slow publish should use up the budget of its group.");
    }

    @Test
    @DisplayName("한 트랜잭션은 다른 연산에 정한 시간을 쓰면 발행을 돌리고 커밋한다")
    void otherOperationsBeyondTheTimeBudgetGoToTheNextCommit() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> slow;
        final Call<Integer> write;
        final Call<Integer> publish;
        queued = this.behindRunningOperation();
        slow = queued.add(() -> this.executor.execute(c -> {
            busyFor(Duration.ofMillis(25L));
            return insert(c, 1);
        }));
        write = queued.add(() -> this.write(2));
        publish = queued.add(() -> this.publish(3));
        queued.finish();
        Assertions.assertEquals(
                List.of(2, new Seen(List.of(1, 2, 3), List.of(3, 2), List.of(1, 3, 2))),
                List.of(this.commits.get(), this.seen(slow, write, publish)),
                "Endless arrivals should not keep a group from committing.");
    }

    private static boolean busyFor(final Duration duration) {
        final long end;
        end = System.nanoTime() + duration.toNanos();
        while (System.nanoTime() - end < 0) {
            Thread.onSpinWait();
        }
        return true;
    }

    static Stream<Throwable> uncheckedFailures() {
        return Stream.of(new IllegalStateException("operation"), new AssertionError("operation"));
    }

    @ParameterizedTest
    @MethodSource("uncheckedFailures")
    @DisplayName("함께 실린 연산 하나가 실패하면 그 연산만 되돌리고 그 호출자만 예외를 받는다")
    void failingOperationFailsAlone(final Throwable failure) throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Integer> failing;
        final Call<Integer> after;
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        failing = queued.add(() -> this.writeThenFail(2, failure));
        after = queued.add(() -> this.write(3));
        queued.finish();
        Assertions.assertEquals(
                List.of(1, new Seen(List.of(1, failure, 3), List.of(1, 3), List.of(1, 3))),
                List.of(this.commits.get(), this.seen(before, failing, after)),
                "Only the failing operation should be undone.");
    }

    @Test
    @DisplayName("첫 연산이 실패해 발행이 돌지 못했으면 다음 트랜잭션은 발행부터 돈다")
    void publishLeadsTheNextGroupAfterAFailedFirstOperation() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> write;
        final Call<Integer> publish;
        queued = QueuedCalls.behind(block -> evaluate(captureThrowable(() -> this.executor.execute(c -> {
            insert(c, 1);
            block.run();
            throw new IllegalStateException("first");
        }))));
        write = queued.add(() -> this.write(2));
        publish = queued.add(() -> this.publish(3));
        queued.finish();
        Assertions.assertEquals(
                List.of(1, new Seen(List.of(2, 3), List.of(3, 2), List.of(3, 2))),
                List.of(this.commits.get(), this.seen(write, publish)),
                "Endless failures should not keep publishes from running, and the failed row should be gone.");
    }

    private record GroupFailure(List<Class<?>> types, long exceptions, List<Throwable> causes) {

        static GroupFailure of(final List<Object> outcomes) {
            return new GroupFailure(
                    outcomes.stream().<Class<?>>map(Object::getClass).toList(),
                    outcomes.stream().map(System::identityHashCode).distinct().count(),
                    outcomes.stream()
                            .map(outcome -> Objects.requireNonNull(((Throwable) outcome).getCause()))
                            .toList());
        }
    }

    @Test
    @DisplayName("커밋이 실패하면 함께 실린 호출자가 저마다 같은 원인의 SmqStorageException을 받는다")
    void failedCommitFailsEveryCallerOfTheGroup() throws InterruptedException {
        final QueuedCalls queued;
        final Call<Integer> first;
        final Call<Integer> second;
        final SQLException failure;
        failure = new SQLException("commit");
        queued = this.behindRunningOperation();
        first = queued.add(() -> this.write(1));
        second = queued.add(() -> this.write(2));
        this.hook = sql -> failOn("COMMIT", sql, failure);
        queued.finish();
        Assertions.assertEquals(
                new GroupFailure(
                        List.of(SmqStorageException.class, SmqStorageException.class), 2L, List.of(failure, failure)),
                GroupFailure.of(outcomes(first, second)),
                "Each caller should get its own exception with the commit failure as cause.");
    }

    @Test
    @DisplayName("커밋이 실패하면 아무것도 남기지 않고 다음 연산을 받는다")
    void failedCommitStoresNothingAndKeepsTheExecutorUsable() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        queued = this.behindRunningOperation();
        queued.add(() -> this.write(1));
        queued.add(() -> this.write(2));
        this.hook = sql -> failOn("COMMIT", sql, new SQLException("commit"));
        queued.finish();
        this.hook = sql -> {};
        this.write(3);
        Assertions.assertEquals(
                new Seen(List.of(), List.of(3), List.of(3)),
                this.seen(),
                "Only the operation after the failed commit should be stored.");
    }

    @Test
    @DisplayName("커밋이 실패하면 앞서 스스로 실패한 연산도 저장소 실패를 받는다")
    void failedCommitReplacesFailuresThatSawItsData() throws InterruptedException {
        final QueuedCalls queued;
        final Call<Integer> write;
        final Call<Integer> misled;
        final SQLException failure;
        failure = new SQLException("commit");
        queued = this.behindRunningOperation();
        write = queued.add(() -> this.write(1));
        misled = queued.add(() -> this.writeThenFail(2, new IllegalStateException("saw 1")));
        this.hook = sql -> failOn("COMMIT", sql, failure);
        queued.finish();
        Assertions.assertEquals(
                new GroupFailure(
                        List.of(SmqStorageException.class, SmqStorageException.class), 2L, List.of(failure, failure)),
                GroupFailure.of(outcomes(write, misled)),
                "A failure caused by data that was never stored should not reach its caller as a fact.");
    }

    @Test
    @DisplayName("연산 안에서 부른 읽기는 기다리던 다른 연산을 돌리지 않는다")
    void nestedReadLeavesWaitingOperationsAlone() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> nesting;
        final Call<Integer> waiting;
        queued = this.behindRunningOperation();
        nesting = queued.add(() -> this.executor.execute(c -> {
            insert(c, 1);
            return this.executor.read(TransactionExecutorGroupTest::rows).size();
        }));
        waiting = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                new Seen(List.of(1, 2), List.of(2), List.of(1, 2)),
                this.seen(nesting, waiting),
                "The nested read should see its own operation only, and the waiting write should succeed.");
    }

    @Test
    @DisplayName("연산 안에서 부른 쓰기는 그 호출만 실패한다")
    void nestedWriteFailsAlone() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Class<?>> nesting;
        final Call<Integer> waiting;
        queued = this.behindRunningOperation();
        nesting = queued.add(() -> this.executor.execute(c -> {
            insert(c, 1);
            return captureThrowable(() -> this.write(9)).getClass();
        }));
        waiting = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                new Seen(List.of(SmqStorageException.class, 2), List.of(2), List.of(1, 2)),
                this.seen(nesting, waiting),
                "Only the nested write should fail.");
    }

    private static void failOn(final String prefix, final String sql, final SQLException failure) throws SQLException {
        if (sql.startsWith(prefix)) {
            throw failure;
        }
    }

    @Test
    @DisplayName("실패한 연산을 되돌리지 못하면 함께 실린 연산은 모두 실패하고 뒤에 기다리던 연산은 따로 커밋된다")
    void failedUndoFailsTheOperationsThatAlreadyRan() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Integer> failing;
        final Call<Integer> after;
        final IllegalStateException failure;
        failure = new IllegalStateException("operation");
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        failing = queued.add(() -> this.writeThenFail(2, failure));
        after = queued.add(() -> this.write(3));
        this.hook = sql -> failOn("ROLLBACK TO", sql, new SQLException("undo"));
        queued.finish();
        Assertions.assertEquals(
                List.of(
                        new GroupFailure(
                                List.of(SmqStorageException.class, SmqStorageException.class),
                                2L,
                                List.of(failure, failure)),
                        new Seen(List.of(3), List.of(3), List.of(3))),
                List.of(GroupFailure.of(outcomes(before, failing)), this.seen(after)),
                "Nothing from the broken group should be stored.");
    }

    @Test
    @DisplayName("SQLite가 트랜잭션을 스스로 되돌리면 먼저 돈 연산도 실패로 알리고 다음 연산을 받는다")
    void transactionEndedBySqliteFailsTheOperationsThatAlreadyRan() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Integer> failing;
        final Call<Integer> after;
        final SQLException failure;
        failure = new SQLException("disk full");
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        failing = queued.add(() -> this.executor.execute(c -> {
            try (Statement s = c.createStatement()) {
                s.execute("ROLLBACK");
            }
            throw failure;
        }));
        after = queued.add(() -> this.write(3));
        queued.finish();
        Assertions.assertEquals(
                List.of(
                        new GroupFailure(
                                List.of(SmqStorageException.class, SmqStorageException.class),
                                2L,
                                List.of(failure, failure)),
                        new Seen(List.of(3), List.of(3), List.of(3))),
                List.of(GroupFailure.of(outcomes(before, failing)), this.seen(after)),
                "An operation lost with the transaction should not look stored.");
    }

    @Test
    @DisplayName("트랜잭션을 되돌리지 못하면 기다리던 연산도 처음 원인으로 실패한다")
    void waitingOperationsFailWhenTheTransactionCannotBeRolledBack() throws InterruptedException {
        final QueuedCalls queued;
        final Call<Integer> failing;
        final Call<Integer> after;
        final IllegalStateException failure;
        failure = new IllegalStateException("operation");
        queued = this.behindRunningOperation();
        failing = queued.add(() -> this.writeThenFail(1, failure));
        after = queued.add(() -> this.write(2));
        this.hook = sql -> failOn("ROLLBACK", sql, new SQLException("rollback"));
        queued.finish();
        Assertions.assertEquals(
                new GroupFailure(
                        List.of(SmqStorageException.class, SmqStorageException.class), 2L, List.of(failure, failure)),
                GroupFailure.of(outcomes(failing, after)),
                "Both callers should fail with the first cause.");
    }

    @Test
    @DisplayName("같은 예외 객체로 커밋과 롤백이 실패해도 호출자는 원인을 받는다")
    void sameExceptionFromCommitAndRollbackReachesTheCaller() {
        final SQLException failure;
        failure = new SQLException("connection lost");
        this.hook = sql -> {
            failOn("COMMIT", sql, failure);
            failOn("ROLLBACK", sql, failure);
        };
        Assertions.assertSame(
                failure,
                captureThrowable(() -> this.write(1)).getCause(),
                "The caller should see the storage failure itself.");
    }

    @Test
    @DisplayName("커밋 뒤 처리의 Error는 그 호출자에게만 가고 커밋된 연산은 모두 남는다")
    void errorAfterCommitReachesOnlyItsCaller() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Integer> failing;
        final Call<Integer> after;
        final AssertionError failure;
        failure = new AssertionError("hook");
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        failing = queued.add(() -> this.writeThenFailAfterCommit(2, failure));
        after = queued.add(() -> this.write(3));
        queued.finish();
        Assertions.assertEquals(
                new Seen(List.of(1, failure, 3), List.of(1, 3), List.of(1, 2, 3)),
                this.seen(before, failing, after),
                "The other callers should get their results.");
    }

    @Test
    @DisplayName("커밋 뒤 처리와 그 로그가 모두 실패해도 모든 호출자가 커밋 결과를 받는다")
    void failingLogAfterCommitLeavesNoCallerWaiting() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> failing;
        final Call<Integer> after;
        final Handler handler;
        handler = new FailingHandler();
        queued = this.behindRunningOperation();
        failing = queued.add(() -> this.writeThenFailAfterCommit(1, new IllegalStateException("hook")));
        after = queued.add(() -> this.write(2));
        EXECUTOR_LOGGER.addHandler(handler);
        try {
            queued.finish();
        } finally {
            EXECUTOR_LOGGER.removeHandler(handler);
        }
        Assertions.assertEquals(
                new Seen(List.of(1, 2), List.of(2), List.of(1, 2)),
                this.seen(failing, after),
                "Committed operations should return their results.");
    }

    private static final class FailingHandler extends Handler {

        @Override
        public void publish(final LogRecord record) {
            throw new IllegalStateException("logger");
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    @Test
    @DisplayName("트랜잭션 밖에서 도는 연산은 함께 기다리던 연산과 트랜잭션을 나누지 않는다")
    void operationOutsideATransactionRunsAlone() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Boolean> alone;
        final Call<Integer> after;
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        alone = queued.add(() -> this.executor.executeOutsideTransaction(c -> {
            try (Statement s = c.createStatement()) {
                s.execute("VACUUM");
            }
            return true;
        }));
        after = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                List.of(2, new Seen(List.of(1, true, 2), List.of(1, 2), List.of(1, 2))),
                List.of(this.commits.get(), this.seen(before, alone, after)),
                "VACUUM works only outside a transaction, so it should split the group.");
    }

    @Test
    @DisplayName("닫기 앞에 기다리던 연산은 커밋되고 뒤에 기다리던 연산은 실패한다")
    void closeRunsInTurnAndFailsLaterOperations() throws InterruptedException {
        final QueuedCalls queued;
        final Call<Integer> before;
        final Call<Boolean> close;
        final Call<Integer> after;
        queued = this.behindRunningOperation();
        before = queued.add(() -> this.write(1));
        close = queued.add(() -> {
            this.executor.close();
            return true;
        });
        after = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                List.of(1, true, SmqStorageException.class),
                List.of(before.outcome(), close.outcome(), after.outcome().getClass()),
                "Closing should not leave a caller waiting.");
    }

    @Test
    @DisplayName("기다리던 읽기는 앞선 연산의 결과를 보고 같은 커밋에 실린다")
    void waitingReadJoinsTheGroup() throws InterruptedException {
        final QueuedCalls queued;
        final Call<List<Integer>> read;
        queued = this.behindRunningOperation();
        queued.add(() -> this.write(1));
        read = queued.add(() -> this.executor.read(TransactionExecutorGroupTest::rows));
        queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                List.of(1, List.of(1)),
                List.of(this.commits.get(), read.outcome()),
                "The read should not split the group.");
    }

    @Test
    @DisplayName("기다리다 시간이 다한 연산은 실행하지 않는다")
    void expiredOperationNeverRuns() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> expired;
        final Call<Integer> after;
        queued = this.behindRunningOperation();
        expired = queued.add(
                () -> this.executor.execute(c -> insert(c, 1), Deadline.after(Duration.ofMillis(20L), Duration.ZERO)));
        after = queued.add(() -> this.write(2));
        expired.thread().join();
        queued.finish();
        Assertions.assertEquals(
                List.of(Deadline.Expired.class, new Seen(List.of(2), List.of(2), List.of(2))),
                List.of(expired.outcome().getClass(), this.seen(after)),
                "Only the operation that kept waiting should be stored.");
    }

    @Test
    @DisplayName("기다리다 interrupt된 연산은 실행하지 않는다")
    void interruptedOperationNeverRuns() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Integer> interrupted;
        final Call<Integer> after;
        queued = this.behindRunningOperation();
        interrupted = queued.add(
                () -> this.executor.execute(c -> insert(c, 1), Deadline.after(Duration.ofMinutes(1L), Duration.ZERO)));
        after = queued.add(() -> this.write(2));
        interrupted.thread().interrupt();
        interrupted.thread().join();
        queued.finish();
        Assertions.assertEquals(
                List.of(Deadline.Interrupted.class, new Seen(List.of(2), List.of(2), List.of(2))),
                List.of(interrupted.outcome().getClass(), this.seen(after)),
                "Only the operation that kept waiting should be stored.");
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    @DisplayName("한도 있는 연산은 남의 발행이나 스냅샷이 도는 동안에도 시간이 다하거나 interrupt되면 바로 끝난다")
    void boundedOperationDoesNotRunLongerWorkOfOthers(final boolean outsideTransaction, final boolean interrupt)
            throws InterruptedException {
        final CountDownLatch started;
        final CountDownLatch finish;
        final QueuedCalls queued;
        final Call<Integer> bounded;
        final TransactionExecutor.TxBody<Boolean> longWork;
        started = new CountDownLatch(1);
        finish = new CountDownLatch(1);
        longWork = c -> {
            started.countDown();
            Uncheck.await(finish);
            return true;
        };
        queued = QueuedCalls.behind(block -> this.executor.read(c -> {
            block.run();
            return true;
        }));
        queued.add(() -> outsideTransaction
                ? this.executor.executeOutsideTransaction(longWork)
                : this.executor.executePublish(longWork, () -> {}));
        bounded = queued.add(() -> this.executor.execute(
                c -> insert(c, 1),
                Deadline.after(interrupt ? Duration.ofMinutes(1L) : Duration.ofSeconds(1L), Duration.ZERO)));
        queued.open();
        started.await();
        if (interrupt) {
            bounded.thread().interrupt();
        }
        bounded.thread().join();
        finish.countDown();
        queued.finish();
        Assertions.assertEquals(
                interrupt ? Deadline.Interrupted.class : Deadline.Expired.class,
                bounded.outcome().getClass(),
                "The caller should give up while the other work still runs.");
    }

    @Test
    @DisplayName("lock을 넘겨받는 순간 interrupt된 호출자는 다음 호출자를 깨운다")
    void interruptedCallerPassesTheWakeUpOn() throws InterruptedException {
        final List<Object> outcomes;
        outcomes = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            final AtomicReference<Thread> next;
            final QueuedCalls queued;
            final Call<Integer> interrupted;
            final Call<Integer> after;
            next = new AtomicReference<>();
            queued = QueuedCalls.behind(block -> this.executor.executeOutsideTransaction(c -> {
                block.run();
                Objects.requireNonNull(next.get()).interrupt();
                return true;
            }));
            interrupted = queued.add(() ->
                    this.executor.execute(c -> insert(c, 1), Deadline.after(Duration.ofMinutes(1L), Duration.ZERO)));
            next.set(interrupted.thread());
            after = queued.add(() -> this.write(2));
            queued.finish();
            outcomes.add(List.of(interrupted.outcome().getClass(), after.outcome()));
        }
        Assertions.assertEquals(
                Collections.nCopies(50, List.of(Deadline.Interrupted.class, 2)),
                outcomes,
                "The caller behind the interrupted one should always run.");
    }

    private record Finished(int value, boolean interrupted) {}

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("이미 돌기 시작한 연산은 시간이 다하거나 interrupt되어도 결과를 돌려준다")
    void claimedOperationReturnsItsResult(final boolean interrupt) throws InterruptedException {
        final CountDownLatch claimed;
        final CountDownLatch finish;
        final QueuedCalls queued;
        final Call<Finished> call;
        claimed = new CountDownLatch(1);
        finish = new CountDownLatch(1);
        queued = this.behindRunningOperation();
        call = queued.add(() -> {
            final int value;
            value = this.executor.execute(
                    c -> {
                        claimed.countDown();
                        Uncheck.await(finish);
                        return insert(c, 1);
                    },
                    Deadline.after(interrupt ? Duration.ofMinutes(1L) : Duration.ofSeconds(1L), Duration.ZERO));
            return new Finished(value, Thread.interrupted());
        });
        queued.open();
        claimed.await();
        if (interrupt) {
            call.thread().interrupt();
        }
        call.awaitUntimedWait();
        finish.countDown();
        queued.finish();
        Assertions.assertEquals(
                new Finished(1, interrupt), call.outcome(), "The caller should wait for the running operation.");
    }

    @Test
    @DisplayName("한도 없는 연산은 기다리는 동안 interrupt를 무시하고 끝난 뒤 표시를 남긴다")
    void unboundedOperationKeepsTheInterruptFlag() throws InterruptedException {
        final QueuedCalls queued;
        final Call<Finished> call;
        queued = this.behindRunningOperation();
        call = queued.add(() -> new Finished(this.write(1), Thread.interrupted()));
        call.thread().interrupt();
        while (call.thread().isInterrupted()) {
            Thread.onSpinWait();
        }
        call.awaitUntimedWait();
        queued.finish();
        Assertions.assertEquals(
                new Finished(1, true), call.outcome(), "The interrupt should neither cancel nor vanish.");
    }

    @Test
    @DisplayName("시간이 다하는 연산과 lock을 넘기는 순간이 겹쳐도 멈추는 호출자가 없고 만료된 연산은 돌지 않는다")
    void expiringCallersNeverSwallowTheHandOff() throws InterruptedException, SQLException {
        final AtomicInteger stored;
        final List<Thread> threads;
        stored = new AtomicInteger();
        threads = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            final boolean bounded;
            bounded = i % 2 == 0;
            threads.add(Thread.ofPlatform().daemon().start(() -> {
                for (int n = 0; n < 1000; n++) {
                    if (this.storedUnlessExpired(bounded)) {
                        stored.incrementAndGet();
                    }
                }
            }));
        }
        for (final Thread thread : threads) {
            thread.join();
        }
        Assertions.assertEquals(
                stored.get(), rows(this.connection).size(), "Exactly the operations that returned should be stored.");
    }

    private boolean storedUnlessExpired(final boolean bounded) {
        final Deadline deadline;
        deadline = bounded
                ? Deadline.after(Duration.ofNanos(ThreadLocalRandom.current().nextInt(200_000)), Duration.ZERO)
                : Deadline.NONE;
        try {
            this.executor.execute(c -> insert(c, 0), deadline);
            return true;
        } catch (Deadline.Expired e) {
            return false;
        }
    }
}
