package io.github.ppzxc.smq;

import io.github.ppzxc.smq.Smq.SqliteBuilder;
import io.github.ppzxc.smq.storage.StorageFactory;
import java.lang.Thread.State;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

@ParameterizedClass
@EnumSource(Durability.class)
class SqliteSmqTest extends SmqConformanceFixture {

    @Parameter
    Durability durability = Durability.POWER_LOSS;

    private final List<Smq> direct = new ArrayList<>();

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew(this.durability);
    }

    @AfterEach
    void closeDirect() {
        this.direct.forEach(Smq::close);
    }

    private SqliteBuilder builder() {
        return Smq.sqlite(this.dir.resolve("smq.db"));
    }

    @Test
    @DisplayName("이름이 memory인 경로도 파일에 저장한다")
    void pathsNamedMemoryAreAlsoSavedToTheFile() throws Exception {
        final Path path;
        Assumptions.assumeFalse(System.getProperty("os.name").startsWith("Windows"));
        path = this.dir.resolve(":memory:");
        try (Smq smq = Smq.sqlite(path).durability(this.durability).open()) {
            smq.declare("q", QueueOptions.defaults()).publish(msg("saved"));
        }
        try (Smq smq = Smq.sqlite(path).durability(this.durability).open()) {
            Assertions.assertEquals(
                    "saved",
                    text(smq.queue("q").pull(1, Duration.ZERO).messages().getFirst()),
                    "Text should match the expected value.");
        }
    }

    @Test
    @DisplayName("같은 SQLite 파일을 다시 열면 이전 세션의 청크를 거부한다 — check 1")
    void reopeningTheSameSQLiteFileRejectsChunksFromThePreviousSessionCheck1() throws Exception {
        final Settlement oldSettlement;
        final Chunk oldChunk;
        try (Smq first = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue original;
            original = first.declare("q", QueueOptions.defaults());
            original.publish(msg("a"));
            oldChunk = original.pull(1, Duration.ZERO);
            oldSettlement = oldChunk.ackAll();
        }
        try (Smq reopened = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue queue;
            final Throwable assertionValue1;
            queue = reopened.queue("q");
            assertionValue1 = captureThrowable(() -> queue.settle(oldSettlement));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue1, "Settle should throw IllegalArgumentException.");
            evaluate(captureThrowable(() -> queue.extend(oldChunk, Duration.ofSeconds(20L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
        }
    }

    @Test
    @DisplayName("같은 SQLite 파일을 다시 열면 이전 세션의 청크를 거부한다 — check 2")
    void reopeningTheSameSQLiteFileRejectsChunksFromThePreviousSessionCheck2() throws Exception {
        final Settlement oldSettlement;
        final Chunk oldChunk;
        try (Smq first = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue original;
            original = first.declare("q", QueueOptions.defaults());
            original.publish(msg("a"));
            oldChunk = original.pull(1, Duration.ZERO);
            oldSettlement = oldChunk.ackAll();
        }
        try (Smq reopened = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue queue;
            final Throwable assertionValue2;
            queue = reopened.queue("q");
            evaluate(captureThrowable(() -> queue.settle(oldSettlement)));
            assertionValue2 = captureThrowable(() -> queue.extend(oldChunk, Duration.ofSeconds(20L)));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue2, "Extend should throw IllegalArgumentException.");
            evaluate(new QueueCounts(0L, 1L, 0L));
        }
    }

    @Test
    @DisplayName("같은 SQLite 파일을 다시 열면 이전 세션의 청크를 거부한다 — check 3")
    void reopeningTheSameSQLiteFileRejectsChunksFromThePreviousSessionCheck3() throws Exception {
        final Settlement oldSettlement;
        final Chunk oldChunk;
        try (Smq first = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue original;
            original = first.declare("q", QueueOptions.defaults());
            original.publish(msg("a"));
            oldChunk = original.pull(1, Duration.ZERO);
            oldSettlement = oldChunk.ackAll();
        }
        try (Smq reopened = this.builder()
                .clock(this.clock)
                .leaseDuration(Duration.ofSeconds(10L))
                .open()) {
            final Queue queue;
            final QueueCounts assertionValue3Argument1;
            final QueueCounts assertionValue3Argument2;
            queue = reopened.queue("q");
            evaluate(captureThrowable(() -> queue.settle(oldSettlement)));
            evaluate(captureThrowable(() -> queue.extend(oldChunk, Duration.ofSeconds(20L))));
            assertionValue3Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue3Argument2 = queue.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 1")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyState() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                Assertions.assertTrue(assertionValue7Argument1, "The operation should complete before the timeout.");
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 2")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck2() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    Assertions.assertEquals(
                            State.TIMED_WAITING, assertionValue6Argument2, "State should match the expected value.");
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 3")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck3() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    Assertions.assertFalse(assertionValue5Argument1, "Puller should not be alive.");
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 4")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck4() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    Assertions.assertInstanceOf(
                            InterruptedException.class,
                            assertionValue4Argument2,
                            "Value should be an instance of InterruptedException.");
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 5")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck5() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    Assertions.assertFalse(assertionValue3Argument1, "The worker should not be interrupted.");
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 6")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck6() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            final var assertionValue2Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 메시지는 준비 상태로 남는다 — check 7")
    void ifARetrievalOperationWaitingForALockIsInterruptedTheMessageRemainsInTheReadyStateCheck7() throws Exception {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicBoolean hold;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        hold = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (hold.get()) {
                        locked.countDown();
                        Uncheck.await(release);
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            final AtomicReference<Throwable> failure;
            final AtomicBoolean interrupted;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            hold.set(true);
            failure = new AtomicReference<>();
            interrupted = new AtomicBoolean(true);
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<?> holder;
                final Thread puller;
                holder = executor.submit(() -> q.publish(msg("b")));
                final var assertionValue7Argument1 = locked.await(5L, TimeUnit.SECONDS);
                evaluatePmdArgument(assertionValue7Argument1);
                puller = new Thread(() -> {
                    try {
                        q.pull(1, Duration.ofSeconds(30L));
                    } catch (Throwable e) {
                        failure.set(e);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                try {
                    final long deadline;
                    puller.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (puller.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    final var assertionValue6Argument2 = puller.getState();
                    evaluatePmdArgument(assertionValue6Argument2);
                    puller.interrupt();
                    puller.join(5000L);
                    final var assertionValue5Argument1 = puller.isAlive();
                    evaluatePmdArgument(assertionValue5Argument1);
                    final var assertionValue4Argument2 = failure.get();
                    evaluatePmdArgument(assertionValue4Argument2);
                    final var assertionValue3Argument1 = interrupted.get();
                    evaluatePmdArgument(assertionValue3Argument1);
                } finally {
                    hold.set(false);
                    release.countDown();
                }
                holder.get(5L, TimeUnit.SECONDS);
            }
            final var assertionValue2Argument1 = new QueueCounts(2L, 0L, 0L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = q.counts();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 =
                    q.pull(2, Duration.ZERO).messages().size();
            Assertions.assertEquals(2, assertionValue1Argument2, "Size should match the expected value.");
        }
    }

    @Test
    @DisplayName("리스하는 동안 interrupt되어도 청크를 돌려준다 — check 1")
    void evenIfInterruptedDuringTheLeaseTheChunkIsReturned() throws Exception {
        final AtomicInteger reads;
        final AtomicBoolean pulling;
        reads = new AtomicInteger();
        pulling = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (pulling.get() && reads.incrementAndGet() == 2) {
                        Thread.currentThread().interrupt();
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            pulling.set(true);
            try {
                final var assertionValue2Argument2 =
                        q.pull(1, Duration.ofSeconds(30L)).messages().size();
                Assertions.assertEquals(1, assertionValue2Argument2, "Size should match the expected value.");
                final var assertionValue1Argument1 = Thread.currentThread().isInterrupted();
                evaluatePmdArgument(assertionValue1Argument1);
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    @DisplayName("리스하는 동안 interrupt되어도 청크를 돌려준다 — check 2")
    void evenIfInterruptedDuringTheLeaseTheChunkIsReturnedCheck2() throws Exception {
        final AtomicInteger reads;
        final AtomicBoolean pulling;
        reads = new AtomicInteger();
        pulling = new AtomicBoolean();
        try (Smq smq = this.builder()
                .durability(this.durability)
                .clock(() -> {
                    if (pulling.get() && reads.incrementAndGet() == 2) {
                        Thread.currentThread().interrupt();
                    }
                    return T0;
                })
                .open()) {
            final Queue q;
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            pulling.set(true);
            try {
                final var assertionValue2Argument2 =
                        q.pull(1, Duration.ofSeconds(30L)).messages().size();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue1Argument1 = Thread.currentThread().isInterrupted();
                Assertions.assertTrue(assertionValue1Argument1, "Current thread should be interrupted.");
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    @DisplayName("다시 열어도 선언한 옵션과 참조가 남아 있고 시작할 때마다 안심하고 선언할 수 있다 — check 1")
    void
            evenIfYouReopenItTheDeclaredOptionsAndReferencesRemainAndYouCanDeclareThemWithConfidenceEachTimeYouStartCheck1() {
        final QueueOptions options;
        options = QueueOptions.defaults().maxDeliveries(3, "dead").singleActiveConsumer(true);
        try (Smq first = this.builder().open()) {
            first.declare("dead", QueueOptions.defaults());
            first.declare("orders", options);
        }
        try (Smq second = this.builder().open()) {
            final QueueOptions assertionValue1Argument2;
            second.declare("dead", QueueOptions.defaults());
            assertionValue1Argument2 = second.declare("orders", options).options();
            Assertions.assertEquals(options, assertionValue1Argument2, "Options should match the expected value.");
            evaluate(second.queue("orders").options());
            evaluate(captureThrowable(() -> second.declare("orders", QueueOptions.defaults())));
            evaluate(captureThrowable(() -> second.delete("dead")));
        }
    }

    @Test
    @DisplayName("다시 열어도 선언한 옵션과 참조가 남아 있고 시작할 때마다 안심하고 선언할 수 있다 — check 2")
    void
            evenIfYouReopenItTheDeclaredOptionsAndReferencesRemainAndYouCanDeclareThemWithConfidenceEachTimeYouStartCheck2() {
        final QueueOptions options;
        options = QueueOptions.defaults().maxDeliveries(3, "dead").singleActiveConsumer(true);
        try (Smq first = this.builder().open()) {
            first.declare("dead", QueueOptions.defaults());
            first.declare("orders", options);
        }
        try (Smq second = this.builder().open()) {
            final QueueOptions assertionValue2Argument2;
            second.declare("dead", QueueOptions.defaults());
            evaluate(second.declare("orders", options).options());
            assertionValue2Argument2 = second.queue("orders").options();
            Assertions.assertEquals(options, assertionValue2Argument2, "Options should match the expected value.");
            evaluate(captureThrowable(() -> second.declare("orders", QueueOptions.defaults())));
            evaluate(captureThrowable(() -> second.delete("dead")));
        }
    }

    @Test
    @DisplayName("다시 열어도 선언한 옵션과 참조가 남아 있고 시작할 때마다 안심하고 선언할 수 있다 — check 3")
    void
            evenIfYouReopenItTheDeclaredOptionsAndReferencesRemainAndYouCanDeclareThemWithConfidenceEachTimeYouStartCheck3() {
        final QueueOptions options;
        options = QueueOptions.defaults().maxDeliveries(3, "dead").singleActiveConsumer(true);
        try (Smq first = this.builder().open()) {
            first.declare("dead", QueueOptions.defaults());
            first.declare("orders", options);
        }
        try (Smq second = this.builder().open()) {
            final Throwable assertionValue3;
            second.declare("dead", QueueOptions.defaults());
            evaluate(second.declare("orders", options).options());
            evaluate(second.queue("orders").options());
            assertionValue3 = captureThrowable(() -> second.declare("orders", QueueOptions.defaults()));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue3,
                    "Declare should throw QueueDeclarationConflictException.");
            evaluate(captureThrowable(() -> second.delete("dead")));
        }
    }

    @Test
    @DisplayName("다시 열어도 선언한 옵션과 참조가 남아 있고 시작할 때마다 안심하고 선언할 수 있다 — check 4")
    void
            evenIfYouReopenItTheDeclaredOptionsAndReferencesRemainAndYouCanDeclareThemWithConfidenceEachTimeYouStartCheck4() {
        final QueueOptions options;
        options = QueueOptions.defaults().maxDeliveries(3, "dead").singleActiveConsumer(true);
        try (Smq first = this.builder().open()) {
            first.declare("dead", QueueOptions.defaults());
            first.declare("orders", options);
        }
        try (Smq second = this.builder().open()) {
            final Throwable assertionValue4;
            second.declare("dead", QueueOptions.defaults());
            evaluate(second.declare("orders", options).options());
            evaluate(second.queue("orders").options());
            evaluate(captureThrowable(() -> second.declare("orders", QueueOptions.defaults())));
            assertionValue4 = captureThrowable(() -> second.delete("dead"));
            Assertions.assertInstanceOf(
                    QueueInUseException.class, assertionValue4, "Delete should throw QueueInUseException.");
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 1")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck1()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final QueueCounts assertionValue1Argument1;
            final QueueCounts assertionValue1Argument2;
            final Chunk again;
            q = second.queue("q");
            assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue1Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue1Argument1, assertionValue1Argument2, "Counts should match the expected value.");
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 2")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck2()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final boolean assertionValue2Argument1;
            final Chunk again;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            assertionValue2Argument1 = q.pull(1, Duration.ZERO).isEmpty();
            Assertions.assertTrue(assertionValue2Argument1, "Pulled chunk should be empty.");
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 3")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck3()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final QueueCounts assertionValue3Argument1;
            final QueueCounts assertionValue3Argument2;
            final Chunk again;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            assertionValue3Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue3Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
            again = q.pull(1, Duration.ZERO);
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 4")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck4()
            throws Exception {
        final MessageId id;
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            id = q.publish(msg("a"));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Chunk again;
            final MessageId assertionValue4Argument2;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            assertionValue4Argument2 = again.messages().getFirst().id();
            Assertions.assertEquals(id, assertionValue4Argument2, "Message ID should match the expected value.");
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 5")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck5()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Chunk again;
            final int assertionValue5Argument2;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            assertionValue5Argument2 = again.messages().getFirst().deliveryCount();
            Assertions.assertEquals(2, assertionValue5Argument2, "Delivery count should match the expected value.");
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 6")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck6()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Chunk again;
            final Throwable assertionValue6;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            assertionValue6 = captureThrowable(() -> q.settle(lost.ackAll()));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue6, "Settle should throw IllegalArgumentException.");
            evaluate(q.settle(again.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("닫아도 정산하지 않은 리스는 남고 다시 연 뒤 만료되면 재전달된다 — check 7")
    void evenIfYouCloseItAnyUnsettledLeasesRemainAndTheyAreRetransmittedWhenTheyExpireAfterBeingReopenedCheck7()
            throws Exception {
        final Chunk lost;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            evaluate(q.publish(msg("a")));
            lost = q.pull(1, Duration.ZERO, Duration.ofSeconds(10L));
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Chunk again;
            final boolean assertionValue7Argument1;
            q = second.queue("q");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.pull(1, Duration.ZERO).isEmpty());
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            again = q.pull(1, Duration.ZERO);
            evaluate(captureThrowable(() -> q.settle(lost.ackAll())));
            assertionValue7Argument1 = q.settle(again.ackAll()).allOk();
            Assertions.assertTrue(assertionValue7Argument1, "Outcomes should succeed.");
        }
    }

    @Test
    @DisplayName("다시 연 세션에서는 이전 세션의 청크를 정산하거나 연장할 수 없다 — check 1")
    void inAReopenedSessionChunksFromThePreviousSessionCannotBeSettledOrExtendedCheck1() throws Exception {
        final Chunk held;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            held = q.pull(1, Duration.ZERO);
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Throwable assertionValue1;
            q = second.queue("q");
            assertionValue1 = captureThrowable(() -> q.settle(held.ackAll()));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue1, "Settle should throw IllegalArgumentException.");
            evaluate(captureThrowable(() -> q.extend(held, Duration.ofSeconds(20L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
        }
    }

    @Test
    @DisplayName("다시 연 세션에서는 이전 세션의 청크를 정산하거나 연장할 수 없다 — check 2")
    void inAReopenedSessionChunksFromThePreviousSessionCannotBeSettledOrExtendedCheck2() throws Exception {
        final Chunk held;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            held = q.pull(1, Duration.ZERO);
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final Throwable assertionValue2;
            q = second.queue("q");
            evaluate(captureThrowable(() -> q.settle(held.ackAll())));
            assertionValue2 = captureThrowable(() -> q.extend(held, Duration.ofSeconds(20L)));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue2, "Extend should throw IllegalArgumentException.");
            evaluate(new QueueCounts(0L, 1L, 0L));
        }
    }

    @Test
    @DisplayName("다시 연 세션에서는 이전 세션의 청크를 정산하거나 연장할 수 없다 — check 3")
    void inAReopenedSessionChunksFromThePreviousSessionCannotBeSettledOrExtendedCheck3() throws Exception {
        final Chunk held;
        try (Smq first = this.builder().clock(this.clock).open()) {
            final Queue q;
            q = first.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            held = q.pull(1, Duration.ZERO);
        }
        try (Smq second = this.builder().clock(this.clock).open()) {
            final Queue q;
            final QueueCounts assertionValue3Argument1;
            final QueueCounts assertionValue3Argument2;
            q = second.queue("q");
            evaluate(captureThrowable(() -> q.settle(held.ackAll())));
            evaluate(captureThrowable(() -> q.extend(held, Duration.ofSeconds(20L))));
            assertionValue3Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue3Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("호출 순서와 상관없이 durability와 공용 설정을 체인할 수 있다 — check 1")
    void durabilityAndCommonSettingsCanBeChainedRegardlessOfTheOrderOfCallsCheck1() {
        try (Smq a = Smq.sqlite(this.dir.resolve("a.db"))
                        .clock(this.clock)
                        .durability(Durability.PROCESS_CRASH)
                        .leaseDuration(Duration.ofSeconds(1L))
                        .open();
                Smq b = Smq.sqlite(this.dir.resolve("b.db"))
                        .durability(Durability.PROCESS_CRASH)
                        .clock(this.clock)
                        .leaseDuration(Duration.ofSeconds(1L))
                        .open()) {
            final Queue assertionValue1Argument1;
            assertionValue1Argument1 = a.declare("q", QueueOptions.defaults());
            Assertions.assertNotNull(assertionValue1Argument1, "Declare should be present.");
            evaluate(b.declare("q", QueueOptions.defaults()));
        }
    }

    @Test
    @DisplayName("호출 순서와 상관없이 durability와 공용 설정을 체인할 수 있다 — check 2")
    void durabilityAndCommonSettingsCanBeChainedRegardlessOfTheOrderOfCallsCheck2() {
        try (Smq a = Smq.sqlite(this.dir.resolve("a.db"))
                        .clock(this.clock)
                        .durability(Durability.PROCESS_CRASH)
                        .leaseDuration(Duration.ofSeconds(1L))
                        .open();
                Smq b = Smq.sqlite(this.dir.resolve("b.db"))
                        .durability(Durability.PROCESS_CRASH)
                        .clock(this.clock)
                        .leaseDuration(Duration.ofSeconds(1L))
                        .open()) {
            final Queue assertionValue2Argument1;
            evaluate(a.declare("q", QueueOptions.defaults()));
            assertionValue2Argument1 = b.declare("q", QueueOptions.defaults());
            Assertions.assertNotNull(assertionValue2Argument1, "Declare should be present.");
        }
    }

    @Test
    @DisplayName("기본 내구성 수준은 PROCESS CRASH다")
    void theDefaultDurabilityLevelIsPROCESSCRASH() {
        Assertions.assertEquals(
                Durability.PROCESS_CRASH,
                Smq.sqlite(this.dir.resolve("default.db")).durability(),
                "Durability should match the expected value.");
    }

    @Test
    @DisplayName("자동 회수 옵션은 새 DB에만 적용된다 — check 1")
    void theAutoCleanupOptionAppliesOnlyToNewDBsCheck1() throws Exception {
        final Path path;
        path = this.dir.resolve("vacuum-option.db");
        Smq.sqlite(path).autoVacuum(false).open().close();
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + path);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA auto_vacuum")) {
            final int assertionValue1Argument2;
            if (!result.next()) {
                throw new AssertionError("Expected a query result row");
            }
            assertionValue1Argument2 = result.getInt(1);
            Assertions.assertEquals(0, assertionValue1Argument2, "Int should match the expected value.");
        }
        Smq.sqlite(path).autoVacuum(true).open().close();
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + path);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA auto_vacuum")) {
            if (!result.next()) {
                throw new AssertionError("Expected a query result row");
            }
            evaluate(result.getInt(1));
        }
    }

    @Test
    @DisplayName("자동 회수 옵션은 새 DB에만 적용된다 — check 2")
    void theAutoCleanupOptionAppliesOnlyToNewDBsCheck2() throws Exception {
        final Path path;
        path = this.dir.resolve("vacuum-option.db");
        Smq.sqlite(path).autoVacuum(false).open().close();
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + path);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA auto_vacuum")) {
            if (!result.next()) {
                throw new AssertionError("Expected a query result row");
            }
            evaluate(result.getInt(1));
        }
        Smq.sqlite(path).autoVacuum(true).open().close();
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + path);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA auto_vacuum")) {
            final int assertionValue2Argument2;
            if (!result.next()) {
                throw new AssertionError("Expected a query result row");
            }
            assertionValue2Argument2 = result.getInt(1);
            Assertions.assertEquals(0, assertionValue2Argument2, "Int should match the expected value.");
        }
    }

    @Test
    @DisplayName("SQLite 빌더의 공개 메서드에 lock 대기 하한 설정이 있다")
    void sqliteBuilderExposesExpectedPublicMethods() {
        final Set<String> publicMethods;
        final Set<String> expectedPublicMethods;
        publicMethods = Arrays.stream(SqliteBuilder.class.getMethods())
                .filter(method -> method.getDeclaringClass() == SqliteBuilder.class)
                .map(Method::getName)
                .collect(Collectors.toSet());
        expectedPublicMethods = Set.of("durability", "lockWaitFloor", "clock", "leaseDuration", "autoVacuum", "open");
        Assertions.assertEquals(
                expectedPublicMethods, publicMethods, "Public methods should match the expected value.");
    }

    @Test
    @DisplayName("SQLite 빌더에는 공개 필드가 없다")
    void sqliteBuilderHasNoPublicFields() {
        Assertions.assertEquals(0, SqliteBuilder.class.getFields().length, "Length should match the expected value.");
    }

    @Test
    @DisplayName("두 내구성 수준 모두 발행과 꺼내기가 동작한다")
    void bothDurabilityLevelsSupportIssuingAndRetrieving() throws Exception {
        for (final Durability d : Durability.values()) {
            try (Smq smq = Smq.sqlite(this.dir.resolve(d + ".db")).durability(d).open()) {
                final Queue q;
                q = smq.declare("q", QueueOptions.defaults());
                q.publish(msg("a"));
                Assertions.assertEquals(
                        1, q.pull(1, Duration.ZERO).messages().size(), "Size should match the expected value.");
            }
        }
    }

    @Test
    @DisplayName("lock 대기 하한을 없애 빈 청크가 실제로 나오는 조건에서도 동시 꺼내기 계약을 지킨다")
    void
            byRemovingTheLockWaitLowerLimitTheConcurrentRetrievalContractIsUpheldEvenUnderConditionsWhereEmptyChunksActuallyAppear()
                    throws Exception {
        final int attempts;
        final ConcurrentPullResult result;
        attempts = 10;
        result = runConcurrentPullScenario(
                this.builder()
                        .clock(this.clock)
                        .leaseDuration(Duration.ofMinutes(10L))
                        .lockWaitFloor(Duration.ZERO)
                        .open(),
                attempts);
        Assertions.assertTrue(
                result.roundsWithEmptyChunk() > 0 && result.failures().isEmpty(),
                "하한을 없앤 동시 꺼내기 실패. 빈 청크 횟수=" + result.roundsWithEmptyChunk() + ", 위반="
                        + String.join("; ", result.failures()) + "; " + attempts
                        + "판 동안 빈 청크가 없으면 이 조건이 경합을 만들지 못한 것입니다.");
    }

    private ConcurrentPullResult runConcurrentPullScenario(final Smq smq, final int attempts) throws Exception {
        final List<String> failures;
        ConcurrentPullResult result;
        this.direct.add(smq);
        failures = new ArrayList<>();
        result = new ConcurrentPullResult(0, List.of());
        for (int attempt = 0; attempt < attempts && result.roundsWithEmptyChunk() == 0; attempt++) {
            result = collectConcurrentPullResult(smq, "race" + attempt + "-");
            failures.addAll(result.failures());
        }
        return new ConcurrentPullResult(result.roundsWithEmptyChunk(), List.copyOf(failures));
    }

    private static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }

    private static @Nullable Object evaluate(final @Nullable Object value) {
        return value;
    }

    private static @Nullable Object evaluatePmdArgument(final @Nullable Object value) {
        return value;
    }

    record ConcurrentPullResult(int roundsWithEmptyChunk, List<String> failures) {}

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static ConcurrentPullResult collectConcurrentPullResult(final Smq smq, final String queuePrefix) throws Exception {
        int roundsWithEmptyChunk;
        final List<String> failures;
        roundsWithEmptyChunk = 0;
        failures = new ArrayList<>();
        for (int round = 0; round < 300; round++) {
            final Queue q;
            final List<Chunk> chunks;
            final ThrowingRunnable puller;
            final QueueCounts counts;
            final String detail;
            final List<Message> delivered;
            final List<MessageId> ids;
            final int remaining;
            q = smq.declare(queuePrefix + round, QueueOptions.defaults());
            q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d"), msg("e"), msg("f")));
            chunks = Collections.synchronizedList(new ArrayList<>());
            puller = () -> chunks.add(q.pull(2, Duration.ZERO));
            runConcurrently(Collections.nCopies(8, puller));
            counts = q.counts();
            detail = "round " + round + " pullers=" + describe(chunks) + " counts=" + counts;
            delivered = chunks.stream().flatMap(c -> c.messages().stream()).toList();
            ids = delivered.stream().map(Message::id).toList();
            check(failures, ids.size() == new java.util.HashSet<>(ids).size(), "이중 리스 " + detail);
            check(failures, delivered.stream().allMatch(m -> m.deliveryCount() == 1), "전달 횟수가 1이 아니다 " + detail);
            check(failures, ids.size() == counts.leased(), "리스 중 수가 꺼낸 수와 다르다 " + detail);
            check(failures, 6L == counts.ready() + counts.leased(), "메시지 유실 " + detail);
            check(failures, counts.delayed() == 0L, "지연됨이 0이 아니다 " + detail);
            check(failures, ids.size() >= 2, "lock을 처음 잡은 풀러가 2건을 꺼내지 못했다 " + detail);
            if (ids.size() < 6) {
                roundsWithEmptyChunk++;
            }
            remaining = (int) counts.ready();
            if (remaining > 0) {
                final Chunk rest;
                final List<MessageId> all;
                rest = q.pull(remaining, Duration.ofSeconds(5L));
                check(failures, remaining == rest.messages().size(), "남은 메시지를 모두 꺼내지 못했다 " + detail);
                check(
                        failures,
                        rest.messages().stream().allMatch(m -> m.deliveryCount() == 1),
                        "남은 메시지의 전달 횟수가 1이 아니다 " + detail);
                all = new ArrayList<>(ids);
                rest.messages().forEach(m -> all.add(m.id()));
                check(failures, 6 == new java.util.HashSet<>(all).size(), "남은 메시지가 앞서 꺼낸 것과 겹친다 " + detail);
            }
        }
        return new ConcurrentPullResult(roundsWithEmptyChunk, List.copyOf(failures));
    }

    private static void check(final List<String> failures, final boolean passed, final String detail) {
        if (!passed) {
            failures.add(detail);
        }
    }

    private static String describe(final List<Chunk> chunks) {
        return chunks.stream()
                .map(c -> c.messages().stream()
                        .map(m -> m.id() + "#" + m.deliveryCount())
                        .toList()
                        .toString())
                .toList()
                .toString();
    }

    static void runConcurrently(final List<ThrowingRunnable> tasks) throws InterruptedException {
        final CountDownLatch start;
        final AtomicReference<Throwable> failure;
        final List<Thread> threads;
        start = new CountDownLatch(1);
        failure = new AtomicReference<>();
        threads = new ArrayList<>();
        for (final ThrowingRunnable task : tasks) {
            threads.add(Thread.ofPlatform().start(() -> {
                try {
                    start.await();
                    task.run();
                } catch (Throwable e) {
                    failure.set(e);
                }
            }));
        }
        start.countDown();
        for (final Thread t : threads) {
            t.join(30_000L);
            Assertions.assertFalse(t.isAlive(), "Thread should not be alive.");
        }
        Assertions.assertNull(failure.get(), "Failure should be null.");
    }
}
