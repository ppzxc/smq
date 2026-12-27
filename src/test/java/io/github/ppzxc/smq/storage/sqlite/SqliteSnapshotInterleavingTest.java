package io.github.ppzxc.smq.storage.sqlite;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static java.util.Objects.requireNonNull;

import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.Uncheck;
import io.github.ppzxc.smq.storage.sqlite.QueuedCalls.Call;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60L)
class SqliteSnapshotInterleavingTest {

    private static final String SEVERAL_STEPS_OF_PAGES =
            "INSERT INTO filler SELECT zeroblob(1048576) FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12))";

    @TempDir
    Path dir;

    private Connection connection;
    private TransactionExecutor executor;

    @BeforeEach
    void setUp() throws SQLException {
        this.connection = SqliteStorage.connect(this.live());
        try (Statement s = this.connection.createStatement()) {
            TransactionExecutor.configureWal(s);
            s.execute("CREATE TABLE t (v INTEGER)");
            s.execute("CREATE TABLE filler (b BLOB)");
            s.execute(SEVERAL_STEPS_OF_PAGES);
        }
        this.executor = new TransactionExecutor(this.connection);
    }

    @AfterEach
    void tearDown() throws SQLException {
        this.connection.close();
    }

    private Path live() {
        return this.dir.resolve("t.db");
    }

    private Path target() {
        return this.dir.resolve("copy.db");
    }

    private QueuedCalls behindRunningPublish() throws InterruptedException {
        return QueuedCalls.behind(block -> this.executor.executePublish(
                c -> {
                    block.run();
                    return true;
                },
                () -> {}));
    }

    private boolean snapshotTo(final Path target) {
        SqliteSnapshot.write(this.executor, this.live(), target);
        return true;
    }

    private static Thread insert(final Connection c, final int value) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("INSERT INTO t VALUES (?)")) {
            s.setInt(1, value);
            s.executeUpdate();
        }
        return Thread.currentThread();
    }

    private Thread write(final int value) {
        return this.executor.execute(c -> insert(c, value));
    }

    private static List<Integer> rows(final Connection c) throws SQLException {
        final List<Integer> values;
        values = new ArrayList<>();
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT v FROM t ORDER BY v")) {
            while (rs.next()) {
                values.add(rs.getInt(1));
            }
        }
        return values;
    }

    private static List<Integer> rowsOf(final Path copy) throws SQLException {
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + copy)) {
            return rows(c);
        }
    }

    private List<String> snapshotFiles() throws IOException {
        try (Stream<Path> files = Files.list(this.dir)) {
            return files.map(file -> requireNonNull(file.getFileName()).toString())
                    .filter(name -> !name.startsWith("t.db"))
                    .toList();
        }
    }

    @Test
    @DisplayName("스냅샷을 만드는 스레드가 기다리던 연산을 돌리고 그 결과가 사본에 담긴다")
    void waitingOperationsRunDuringTheSnapshot() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Boolean> snapshot;
        final Call<Thread> write;
        final Call<Thread> publish;
        queued = this.behindRunningPublish();
        snapshot = queued.add(() -> this.snapshotTo(this.target()));
        write = queued.add(() -> this.write(1));
        publish = queued.add(() -> this.executor.executePublish(c -> insert(c, 2), () -> {}));
        queued.finish();
        Assertions.assertEquals(
                List.of(true, snapshot.thread(), snapshot.thread(), List.of(1, 2)),
                List.of(snapshot.outcome(), write.outcome(), publish.outcome(), rowsOf(this.target())),
                "The operations should not wait for the snapshot to end.");
    }

    @Test
    @DisplayName("다음 스냅샷이 기다려도 그 뒤의 연산은 첫 스냅샷 중에 돈다")
    void aWaitingSnapshotDoesNotHoldBackOtherOperations() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Boolean> first;
        final Call<Boolean> second;
        final Call<Thread> write;
        final Path secondTarget;
        secondTarget = this.dir.resolve("second.db");
        queued = this.behindRunningPublish();
        first = queued.add(() -> this.snapshotTo(this.target()));
        second = queued.add(() -> this.snapshotTo(secondTarget));
        write = queued.add(() -> this.write(1));
        queued.finish();
        Assertions.assertEquals(
                List.of(true, true, first.thread(), List.of(1), List.of(1)),
                List.of(
                        first.outcome(),
                        second.outcome(),
                        write.outcome(),
                        rowsOf(this.target()),
                        rowsOf(secondTarget)),
                "The write should run during the first snapshot.");
    }

    @Test
    @DisplayName("스냅샷 중에 실패한 연산은 자기 호출자만 실패한다")
    void aFailingOperationFailsOnlyItsCaller() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Boolean> snapshot;
        final Call<Thread> failing;
        final Call<Thread> write;
        final IllegalStateException failure;
        failure = new IllegalStateException("injected failure");
        queued = this.behindRunningPublish();
        snapshot = queued.add(() -> this.snapshotTo(this.target()));
        failing = queued.add(() -> this.executor.execute(c -> {
            insert(c, 1);
            Captured.rethrowUnchecked(failure);
            return Thread.currentThread();
        }));
        write = queued.add(() -> this.write(2));
        queued.finish();
        Assertions.assertEquals(
                List.of(true, failure, snapshot.thread(), List.of(2)),
                List.of(snapshot.outcome(), failing.outcome(), write.outcome(), rowsOf(this.target())),
                "Only the failing operation should be undone.");
    }

    @Test
    @DisplayName("기한이 있는 연산은 스냅샷 중에도 기한이 지나면 돌아온다")
    void aBoundedOperationExpiresDuringTheSnapshot() throws InterruptedException, SQLException {
        final QueuedCalls queued;
        final Call<Boolean> snapshot;
        final CountDownLatch running;
        final CountDownLatch open;
        final Throwable expired;
        running = new CountDownLatch(1);
        open = new CountDownLatch(1);
        queued = this.behindRunningPublish();
        snapshot = queued.add(() -> this.snapshotTo(this.target()));
        queued.add(() -> this.executor.execute(c -> {
            running.countDown();
            Uncheck.await(open);
            return insert(c, 1);
        }));
        queued.open();
        running.await();
        expired = captureThrowable(
                () -> this.executor.execute(c -> insert(c, 2), Deadline.after(Duration.ZERO, Duration.ofMillis(10L))));
        open.countDown();
        queued.finish();
        Assertions.assertEquals(
                List.of(Deadline.Expired.class, true, List.of(1)),
                List.of(requireNonNull(expired).getClass(), snapshot.outcome(), rowsOf(this.target())),
                "The expired operation should leave nothing behind.");
    }

    @Test
    @DisplayName("사본을 처음부터 다시 뜨게 하는 연산이 끝없이 이어져도 스냅샷은 끝난다")
    void theSnapshotEndsUnderEndlessRestarts() throws InterruptedException, SQLException {
        final AtomicBoolean done;
        final List<Thread> writers;
        final Thread snapshot;
        final boolean ended;
        done = new AtomicBoolean();
        writers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            writers.add(Thread.ofPlatform().daemon().start(() -> {
                while (!done.get()) {
                    captureThrowable(() -> this.executor.execute(c -> {
                        try (Statement s = c.createStatement()) {
                            s.execute(SEVERAL_STEPS_OF_PAGES);
                        }
                        throw new SQLException("injected failure");
                    }));
                }
            }));
        }
        snapshot = Thread.ofPlatform().daemon().start(() -> this.snapshotTo(this.target()));
        ended = snapshot.join(Duration.ofSeconds(30L));
        done.set(true);
        for (final Thread writer : writers) {
            writer.join();
        }
        snapshot.join();
        Assertions.assertEquals(
                List.of(true, List.of()),
                List.of(ended, rowsOf(this.target())),
                "The snapshot should stop running other operations and end.");
    }

    private List<Integer> turnsAt(final int pageCount, final int... remainingPages) throws IOException {
        final List<Integer> turns;
        final AtomicInteger step;
        turns = new ArrayList<>();
        step = new AtomicInteger();
        try (RandomAccessFile file = new RandomAccessFile(this.target().toFile(), "rw")) {
            final SqliteSnapshot.StepObserver observer;
            observer = new SqliteSnapshot.StepObserver(() -> turns.add(step.get()), file.getFD());
            for (final int remaining : remainingPages) {
                observer.progress(remaining, pageCount);
                step.incrementAndGet();
            }
        }
        return turns;
    }

    @Test
    @DisplayName("다른 연산이 늘린 만큼 복사한 뒤에 다음 차례를 준다")
    void theCopyCatchesUpBeforeTheNextTurn() throws IOException {
        Assertions.assertEquals(
                List.of(0, 4, 6),
                this.turnsAt(100_000, 5000, 7000, 6000, 4999, 4488, 3977, 3976),
                "A turn should wait until half a step fewer pages remain than at the last turn.");
    }

    @Test
    @DisplayName("따라잡지 못해도 정한 단계마다 차례를 준다")
    void aTurnComesEvenWithoutCatchingUp() throws IOException {
        final int[] growing;
        growing = IntStream.rangeClosed(0, 2 * SqliteSnapshot.MAX_STEPS_PER_TURN)
                .map(step -> 5000 + step)
                .toArray();
        Assertions.assertEquals(
                List.of(0, SqliteSnapshot.MAX_STEPS_PER_TURN, 2 * SqliteSnapshot.MAX_STEPS_PER_TURN),
                this.turnsAt(100_000, growing),
                "Other operations should not wait for a copy that cannot catch up.");
    }

    @Test
    @DisplayName("차례는 처음에 예상한 단계 수의 두 배까지만 준다")
    void turnsEndAtTwiceTheExpectedSteps() throws IOException {
        Assertions.assertEquals(
                List.of(0, 1),
                this.turnsAt(1024, 5000, 4000, 3000, 2000),
                "The rest should be copied without turns so that the snapshot ends.");
    }

    @Test
    @DisplayName("SQLite가 복사를 끝내지 못하면 SmqStorageException이고 파일을 남기지 않는다")
    void aFailedCopyLeavesNoFile() throws InterruptedException, IOException {
        final QueuedCalls queued;
        final Call<Boolean> snapshot;
        queued = this.behindRunningPublish();
        snapshot = queued.add(() -> this.snapshotTo(this.target()));
        queued.add(() -> this.executor.read(c -> {
            try (Statement s = c.createStatement()) {
                s.execute("BEGIN IMMEDIATE");
            }
            return insert(c, 1);
        }));
        queued.finish();
        Assertions.assertEquals(
                List.of(SmqStorageException.class, List.of()),
                List.of(snapshot.outcome().getClass(), this.snapshotFiles()),
                "An open transaction should stop the copy.");
    }

    @Test
    @DisplayName("복사 중에 사본을 디스크에 내려쓰지 못하면 SmqStorageException이다")
    void aFailedSyncFailsTheCopy() throws IOException {
        final FileDescriptor closed;
        final Path copy;
        copy = Files.createFile(this.target());
        try (RandomAccessFile file = new RandomAccessFile(copy.toFile(), "rw")) {
            closed = file.getFD();
        }
        Assertions.assertThrows(
                SmqStorageException.class,
                () -> SqliteSnapshot.copy(this.executor, copy, closed),
                "The failure should not be lost in the native copy loop.");
    }

    private static final class SizedFile extends RandomAccessFile {

        private final long size;
        private final int readsBeforeClose;
        private int reads;

        SizedFile(final Path path, final long size, final int readsBeforeClose) throws IOException {
            super(path.toFile(), "rw");
            this.size = size;
            this.readsBeforeClose = readsBeforeClose;
        }

        @Override
        public long length() throws IOException {
            if (this.reads == this.readsBeforeClose) {
                this.close();
            }
            this.reads++;
            return this.size;
        }
    }

    private void compactInto(final long size, final int readsBeforeClose) throws IOException {
        final Path raw;
        raw = this.dir.resolve("raw.db");
        this.snapshotTo(raw);
        try (RandomAccessFile file = new SizedFile(this.target(), size, readsBeforeClose)) {
            SqliteSnapshot.compact(raw, this.target(), file);
        }
    }

    @Test
    @DisplayName("압축 중에 사본을 디스크에 내려쓰지 못하면 SmqStorageException이다")
    void aFailedSyncFailsTheCompaction() {
        Assertions.assertThrows(
                SmqStorageException.class,
                () -> this.compactInto(SqliteSnapshot.BYTES_PER_SYNC, 0),
                "The failure should not be lost in the native compaction.");
    }

    @Test
    @DisplayName("압축은 사본이 정한 크기만큼 커졌을 때만 디스크에 내려쓴다")
    void theCompactionSyncsOnlyAfterEnoughGrowth() {
        Assertions.assertAll(() -> this.compactInto(SqliteSnapshot.BYTES_PER_SYNC - 1L, 0), () -> {
            Files.delete(this.dir.resolve("raw.db"));
            Files.delete(this.target());
            this.compactInto(SqliteSnapshot.BYTES_PER_SYNC, 2);
        });
    }

    @Test
    @DisplayName("트랜잭션 밖의 연산은 언제나 자기 호출자의 스레드에서 돈다")
    void operationsOutsideATransactionRunOnTheirCallersThread() throws InterruptedException {
        final AtomicBoolean done;
        final List<Thread> writers;
        final List<Thread> ranOn;
        done = new AtomicBoolean();
        writers = new ArrayList<>();
        ranOn = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            writers.add(Thread.ofPlatform().daemon().start(() -> {
                while (!done.get()) {
                    this.write(1);
                }
            }));
        }
        for (int i = 0; i < 200; i++) {
            ranOn.add(this.executor.executeOutsideTransaction(c -> Thread.currentThread()));
        }
        done.set(true);
        for (final Thread writer : writers) {
            writer.join();
        }
        Assertions.assertEquals(
                List.of(Thread.currentThread()),
                ranOn.stream().distinct().toList(),
                "No other caller should have to run a snapshot.");
    }
}
