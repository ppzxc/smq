package io.github.ppzxc.smq.storage;

import static io.github.ppzxc.smq.CallResults.evaluatePmdArgument;
import static io.github.ppzxc.smq.TypeCasts.requireType;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Uncheck;
import java.time.Duration;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

@ParameterizedClass
@EnumSource(Durability.class)
@Order(1)
class StorageContractLeaseSqliteTest extends StorageContractLeaseTest {

    @Parameter
    Durability durability = Durability.POWER_LOSS;

    @Test
    @DisplayName("꺼내기 쓰기 트랜잭션은 시계를 다시 읽는다 — check 1")
    void pullWriteTransactionReadsTheClockAgain() {
        final AtomicInteger reads;
        final PullResult result;
        storage.declare("q", QueueOptions.defaults());
        storage.publish(
                "q", List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())), InstantSource.fixed(T0));
        reads = new AtomicInteger();
        result = storage.pull("q", 1, LEASE, () -> reads.getAndIncrement() == 0 ? T0 : T0.plusSeconds(60));
        final var assertionValue2Argument2 = reads.get();
        assertEquals(2, assertionValue2Argument2, "Reads should match the expected value.");
        final var assertionValue1Argument1 = T0.plusSeconds(70);
        evaluatePmdArgument(assertionValue1Argument1);
        final var assertionValue1Argument2 = result.leaseDeadline();
        evaluatePmdArgument(assertionValue1Argument2);
    }

    @Test
    @DisplayName("꺼내기 쓰기 트랜잭션은 시계를 다시 읽는다 — check 2")
    void pullWriteTransactionReadsTheClockAgainCheck2() {
        final AtomicInteger reads;
        final PullResult result;
        storage.declare("q", QueueOptions.defaults());
        storage.publish(
                "q", List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())), InstantSource.fixed(T0));
        reads = new AtomicInteger();
        result = storage.pull("q", 1, LEASE, () -> reads.getAndIncrement() == 0 ? T0 : T0.plusSeconds(60));
        final var assertionValue2Argument2 = reads.get();
        evaluatePmdArgument(assertionValue2Argument2);
        final var assertionValue1Argument1 = T0.plusSeconds(70);
        final var assertionValue1Argument2 = result.leaseDeadline();
        assertEquals(
                assertionValue1Argument1, assertionValue1Argument2, "Lease deadline should match the expected value.");
    }

    @Override
    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 1")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeased()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        storage.declare("q", QueueOptions.defaults());
        storage.publish(
                "q", List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread puller;
            holder = executor.submit(() -> storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue7Argument1 = locked.await(5, TimeUnit.SECONDS);
            assertTrue(assertionValue7Argument1, "The operation should complete before the timeout.");
            puller = new Thread(() -> {
                try {
                    storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            puller.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                final InterruptedException interrupted;
                puller.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (puller.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue6Argument2 = puller.getState();
                evaluatePmdArgument(assertionValue6Argument2);
                puller.interrupt();
                puller.join(5000);
                final var assertionValue5Argument1 = puller.isAlive();
                evaluatePmdArgument(assertionValue5Argument1);
                final var assertionValue4 = failure.get();
                interrupted = requireType(assertionValue4, InterruptedException.class);
                final var assertionValue3Argument1 = Arrays.stream(
                                requireNonNull(interrupted).getStackTrace())
                        .anyMatch(frame -> frame.getClassName().startsWith("java.util.concurrent.locks."));
                evaluatePmdArgument(assertionValue3Argument1);
            } finally {
                release.countDown();
            }
            holder.get(5, TimeUnit.SECONDS);
        }
        final var assertionValue2Argument2 = storage.counts("q").leased();
        evaluatePmdArgument(assertionValue2Argument2);
        final var assertionValue1Argument2 =
                storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).messages().size();
        evaluatePmdArgument(assertionValue1Argument2);
    }

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew(durability);
    }
}
