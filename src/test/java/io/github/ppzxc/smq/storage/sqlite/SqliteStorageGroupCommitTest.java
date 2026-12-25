package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.SmqStorageException;
import io.github.ppzxc.smq.Uncheck;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.sqlite.QueuedCalls.Call;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
class SqliteStorageGroupCommitTest {

    private static final InstantSource CLOCK = InstantSource.fixed(Instant.EPOCH);
    private static final Duration LEASE = Duration.ofMinutes(1L);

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

    private static OutgoingMessage message() {
        return new OutgoingMessage(Payload.copyOf(new byte[512]), Map.of());
    }

    private static QueuedCalls behindRunningPublish(final SqliteStorage storage) throws InterruptedException {
        return QueuedCalls.behind(block -> storage.publish("q", List.of(), () -> {
            block.run();
            return Instant.EPOCH;
        }));
    }

    private record Counts(QueueCounts counted, QueueCounts stored) {

        static Counts of(final SqliteStorage storage) {
            return new Counts(storage.counts("q"), ExactCounts.stored(storage, "q"));
        }

        static Counts ready(final long count) {
            return new Counts(new QueueCounts(count, 0L, 0L), new QueueCounts(count, 0L, 0L));
        }
    }

    private record IsolatedFailures(List<Class<?>> failures, Counts open, Counts reopened) {}

    @Test
    @DisplayName("함께 실린 발행 중 실패한 것만 되돌리고 나머지는 다시 열어도 남는다")
    void failedPublishesLeaveTheOthersOfTheGroupDurable() throws InterruptedException {
        final AtomicInteger inserts;
        final List<Class<?>> failures;
        final Counts open;
        inserts = new AtomicInteger();
        failures = new ArrayList<>();
        try (SqliteStorage storage = this.open()) {
            final QueuedCalls queued;
            final Call<List<MessageId>> missing;
            final Call<List<MessageId>> halfDone;
            storage.declare("q", QueueOptions.defaults());
            queued = behindRunningPublish(storage);
            queued.add(() -> storage.publish("q", List.of(message()), CLOCK));
            missing = queued.add(() -> storage.publish("missing", List.of(message()), CLOCK));
            halfDone = queued.add(() -> storage.publish("q", List.of(message(), message()), CLOCK));
            queued.add(() -> storage.publish("q", List.of(message()), CLOCK));
            this.hook = sql -> {
                if (sql.startsWith("INSERT INTO message") && inserts.incrementAndGet() == 3) {
                    throw new SQLException("third insert");
                }
            };
            queued.finish();
            failures.add(missing.outcome().getClass());
            failures.add(halfDone.outcome().getClass());
            open = Counts.of(storage);
        }
        try (SqliteStorage storage = this.open()) {
            Assertions.assertEquals(
                    new IsolatedFailures(
                            List.of(QueueNotFoundException.class, SmqStorageException.class),
                            Counts.ready(2L),
                            Counts.ready(2L)),
                    new IsolatedFailures(failures, open, Counts.of(storage)),
                    "Only the two good publishes should be counted and stored.");
        }
    }

    @Test
    @DisplayName("커밋이 실패하면 발행도 꺼내기도 반영하지 않고 개수도 그대로다")
    void failedCommitLeavesCountsUnchanged() throws InterruptedException {
        try (SqliteStorage storage = this.open()) {
            final QueuedCalls queued;
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", List.of(message()), CLOCK);
            queued = behindRunningPublish(storage);
            queued.add(() -> storage.publish("q", List.of(message()), CLOCK));
            queued.add(() -> storage.pull("q", 1, LEASE, CLOCK));
            this.hook = sql -> {
                if ("COMMIT".equals(sql)) {
                    throw new SQLException("commit");
                }
            };
            queued.finish();
            this.hook = sql -> {};
            Assertions.assertEquals(
                    Counts.ready(1L), Counts.of(storage), "Neither the publish nor the lease should remain.");
        }
    }

    @Test
    @DisplayName("차례를 기다리다 wait가 끝난 꺼내기는 빈 결과를 돌려주고 리스하지 않는다")
    void pullThatExpiresWhileWaitingLeasesNothing() throws InterruptedException {
        try (SqliteStorage storage = this.open()) {
            final QueuedCalls queued;
            final Call<PullResult> pull;
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", List.of(message()), CLOCK);
            queued = behindRunningPublish(storage);
            pull = queued.add(() -> storage.pull("q", 1, LEASE, CLOCK, Duration.ofMillis(20L)));
            pull.thread().join();
            queued.finish();
            Assertions.assertEquals(
                    List.of(PullResult.empty(), Counts.ready(1L)),
                    List.of(pull.outcome(), Counts.of(storage)),
                    "The message should stay ready.");
        }
    }

    private record Pulled(int messages, boolean interrupted) {}

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("이미 리스하기 시작한 꺼내기는 wait가 끝나거나 interrupt되어도 메시지를 돌려준다")
    void pullThatStartedReturnsItsMessages(final boolean interrupt) throws InterruptedException {
        final CountDownLatch leasing;
        final CountDownLatch finish;
        leasing = new CountDownLatch(1);
        finish = new CountDownLatch(1);
        try (SqliteStorage storage = this.open()) {
            final QueuedCalls queued;
            final Call<Pulled> pull;
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", List.of(message()), CLOCK);
            queued = behindRunningPublish(storage);
            pull = queued.add(() -> {
                final PullResult result;
                result = storage.pull(
                        "q",
                        1,
                        LEASE,
                        () -> {
                            leasing.countDown();
                            Uncheck.await(finish);
                            return Instant.EPOCH;
                        },
                        interrupt ? Duration.ofMinutes(1L) : Duration.ofSeconds(1L));
                return new Pulled(result.messages().size(), Thread.interrupted());
            });
            queued.open();
            leasing.await();
            if (interrupt) {
                pull.thread().interrupt();
            }
            pull.awaitUntimedWait();
            finish.countDown();
            queued.finish();
            Assertions.assertEquals(
                    new Pulled(1, interrupt), pull.outcome(), "A leased message should reach its caller.");
        }
    }

    @Test
    @DisplayName("발행이 저장소를 포화시켜도 꺼내기는 wait 안에 메시지를 받는다")
    void pullFinishesWithinItsWaitWhilePublishersSaturateTheStorage() throws InterruptedException {
        final List<Integer> pulled;
        pulled = new ArrayList<>();
        try (SqliteStorage storage = this.open();
                Publishers publishers = new Publishers(storage)) {
            publishers.start();
            for (int i = 0; i < 20; i++) {
                pulled.add(storage.pull("q", 1, LEASE, CLOCK, Duration.ofMillis(500L))
                        .messages()
                        .size());
            }
        }
        Assertions.assertEquals(Collections.nCopies(20, 1), pulled, "Every pull should return one message in time.");
    }

    @Test
    @DisplayName("발행이 저장소를 포화시켜도 스냅샷과 닫기가 끝나고 모든 발행 호출이 돌아온다")
    void snapshotAndCloseFinishWhilePublishersSaturateTheStorage() throws InterruptedException {
        final Path target;
        final List<Throwable> failures;
        target = this.dir.resolve("snapshot.db");
        try (SqliteStorage storage = this.open();
                Publishers publishers = new Publishers(storage)) {
            publishers.start();
            storage.snapshot(target);
            storage.close();
            failures = publishers.join();
        }
        try (SqliteStorage snapshot = SqliteStorage.open(target)) {
            final long copied;
            copied = snapshot.counts("q").ready();
            Assertions.assertTrue(
                    copied >= 20L && failures.stream().allMatch(SmqStorageException.class::isInstance),
                    () -> "copied=" + copied + ", failures=" + failures);
        }
    }

    private record Flow(Set<MessageId> acknowledged, int repeated, Counts counts) {}

    @Test
    @DisplayName("여러 스레드가 함께 발행하고 꺼내고 정산해도 유실과 중복이 없고 개수가 저장 상태와 같다")
    void concurrentPublishPullAndSettleLoseNothing() throws ExecutionException, InterruptedException {
        final Set<MessageId> published;
        final Set<MessageId> acknowledged;
        final AtomicInteger repeated;
        published = ConcurrentHashMap.newKeySet();
        acknowledged = ConcurrentHashMap.newKeySet();
        repeated = new AtomicInteger();
        try (SqliteStorage storage = this.open()) {
            final List<Future<?>> running;
            running = new ArrayList<>();
            storage.declare("q", QueueOptions.defaults());
            try (ExecutorService threads = Executors.newFixedThreadPool(16)) {
                for (int i = 0; i < 8; i++) {
                    running.add(threads.submit(() -> {
                        for (int n = 0; n < 200; n++) {
                            published.addAll(storage.publish("q", List.of(message(), message()), CLOCK));
                        }
                    }));
                    running.add(threads.submit(() -> {
                        while (acknowledged.size() < 8 * 200 * 2) {
                            consume(storage, acknowledged, repeated);
                        }
                        return true;
                    }));
                }
                for (final Future<?> task : running) {
                    task.get();
                }
            }
            Assertions.assertEquals(
                    new Flow(published, 0, Counts.ready(0L)),
                    new Flow(acknowledged, repeated.get(), Counts.of(storage)),
                    "Every published message should be acknowledged exactly once.");
        }
    }

    private static void consume(
            final SqliteStorage storage, final Set<MessageId> acknowledged, final AtomicInteger repeated)
            throws InterruptedException {
        final PullResult pulled;
        final List<Disposition> dispositions;
        pulled = storage.pull("q", 5, LEASE, CLOCK, Duration.ofMillis(20L));
        if (pulled.messages().isEmpty()) {
            return;
        }
        dispositions = pulled.messages().stream()
                .map(message -> new Disposition(
                        message.id(),
                        message.deliveryCount() == 1 && message.id().value() % 7L == 0L
                                ? Disposition.Kind.NACK
                                : Disposition.Kind.ACK))
                .toList();
        storage.settle(Objects.requireNonNull(pulled.token()), dispositions, CLOCK);
        for (final Disposition disposition : dispositions) {
            if (disposition.kind() == Disposition.Kind.ACK && !acknowledged.add(disposition.id())) {
                repeated.incrementAndGet();
            }
        }
    }

    private static final class Publishers implements AutoCloseable {

        private final SqliteStorage storage;
        private final AtomicBoolean stop = new AtomicBoolean();
        private final List<Thread> threads = new ArrayList<>();
        private final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());

        Publishers(final SqliteStorage storage) {
            this.storage = storage;
        }

        void start() {
            storage.declare("q", QueueOptions.defaults());
            storage.publish("q", Collections.nCopies(20, message()), CLOCK);
            for (int i = 0; i < 64; i++) {
                threads.add(Thread.ofPlatform().daemon().start(this::publishUntilStopped));
            }
        }

        private void publishUntilStopped() {
            try {
                while (!stop.get()) {
                    storage.publish("q", List.of(message()), CLOCK);
                }
            } catch (SmqStorageException e) {
                failures.add(e);
            }
        }

        List<Throwable> join() throws InterruptedException {
            for (final Thread thread : threads) {
                thread.join();
            }
            return List.copyOf(failures);
        }

        @Override
        public void close() throws InterruptedException {
            stop.set(true);
            join();
        }
    }
}
