package io.github.ppzxc.smq;

import io.github.ppzxc.smq.testing.ConcurrentDeliveryResult;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentHashMap.KeySetView;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
abstract class SmqConformanceConcurrencyTest extends SmqConformanceFixture {

    @Test
    @DisplayName("빈 큐의 매우 긴 대기는 발행하면 깨어난다")
    void aVeryLongWaitInAnEmptyQueueWakesUpWhenAMessageIsPublished()
            throws ExecutionException, InterruptedException, TimeoutException {
        final Queue q;
        q = this.open().declare("long-wait", QueueOptions.defaults());
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<Chunk> future;
            future = executor.submit(() -> q.pull(1, Duration.ofSeconds(Long.MAX_VALUE)));
            Thread.sleep(100L);
            Assertions.assertFalse(future.isDone(), "Future should not be complete.");
            q.publish(msg("wake"));
            future.get(5L, TimeUnit.SECONDS);
        }
    }

    @Test
    @DisplayName("메시지를 발행하면 매우 긴 대기에서 깨어난다")
    void publishedMessageWakesVeryLongWait() throws ExecutionException, InterruptedException, TimeoutException {
        final Queue q;
        q = this.open().declare("wait-empty", QueueOptions.defaults());
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<Chunk> future;
            future = executor.submit(() -> q.pull(1, Duration.ofSeconds(Long.MAX_VALUE)));
            Thread.sleep(100L);
            q.publish(msg("wake"));
            Assertions.assertEquals(
                    "wake",
                    text(future.get(5L, TimeUnit.SECONDS).messages().getFirst()),
                    "The waiting pull should receive the published message.");
        }
    }

    @Test
    @DisplayName("wait 동안 기다리다 도착한 메시지를 돌려준다")
    void returnsTheMessageThatArrivesWhileWaitingForTheSpecifiedWaitTime() throws InterruptedException {
        final Queue q;
        final Thread publisher;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        publisher = Thread.ofPlatform().start(() -> {
            try {
                Thread.sleep(100L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            q.publish(msg("late"));
        });
        c = q.pull(1, Duration.ofSeconds(5L));
        publisher.join();
        Assertions.assertEquals(1, c.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("여러 스레드가 하나의 Smq를 함께 써도 모든 메시지가 정확히 한 번 전달된다 — check 1")
    void evenIfMultipleThreadsUseASingleSmqTogetherAllMessagesAreDeliveredExactlyOnce() throws InterruptedException {
        final ConcurrentDeliveryResult result;
        result = this.runConcurrentDeliveryScenario();
        Assertions.assertEquals(0, result.duplicates(), "Duplicates should match the expected value.");
    }

    @Test
    @DisplayName("여러 스레드가 하나의 Smq를 함께 써도 모든 메시지가 정확히 한 번 전달된다 — check 2")
    void evenIfMultipleThreadsUseASingleSmqTogetherAllMessagesAreDeliveredExactlyOnceCheck2()
            throws InterruptedException {
        final ConcurrentDeliveryResult result;
        result = this.runConcurrentDeliveryScenario();
        Assertions.assertEquals(result.total(), result.seenCount(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("여러 스레드가 하나의 Smq를 함께 써도 모든 메시지가 정확히 한 번 전달된다 — check 3")
    void evenIfMultipleThreadsUseASingleSmqTogetherAllMessagesAreDeliveredExactlyOnceCheck3()
            throws InterruptedException {
        final ConcurrentDeliveryResult result;
        result = this.runConcurrentDeliveryScenario();
        Assertions.assertEquals(
                new QueueCounts(0L, 0L, 0L), result.counts(), "Counts should match the expected value.");
    }

    private ConcurrentDeliveryResult runConcurrentDeliveryScenario() throws InterruptedException {
        final Queue q;
        final int producers;
        final int perProducer;
        final int consumers;
        final int total;
        final KeySetView<String, Boolean> seen;
        final AtomicInteger duplicates;
        final AtomicInteger delivered;
        final List<ThrowingRunnable> tasks;
        q = this.open().declare("q", QueueOptions.defaults());
        producers = 4;
        perProducer = 100;
        consumers = 4;
        total = producers * perProducer;
        seen = ConcurrentHashMap.newKeySet();
        duplicates = new AtomicInteger();
        delivered = new AtomicInteger();
        tasks = new ArrayList<>();
        for (int c = 0; c < consumers; c++) {
            tasks.add(concurrentConsumerTask(q, total, seen, duplicates, delivered));
        }
        for (int p = 0; p < producers; p++) {
            tasks.add(concurrentProducerTask(q, p, perProducer));
        }
        runConcurrently(tasks);
        return new ConcurrentDeliveryResult(total, duplicates.get(), seen.size(), q.counts());
    }

    private static ThrowingRunnable concurrentConsumerTask(
            final Queue queue,
            final int total,
            final KeySetView<String, Boolean> seen,
            final AtomicInteger duplicates,
            final AtomicInteger delivered) {
        return () -> {
            while (delivered.get() < total) {
                consumeConcurrentChunk(queue, seen, duplicates, delivered);
            }
        };
    }

    private static void consumeConcurrentChunk(
            final Queue queue,
            final KeySetView<String, Boolean> seen,
            final AtomicInteger duplicates,
            final AtomicInteger delivered)
            throws InterruptedException {
        final Chunk chunk;
        chunk = queue.pull(7, Duration.ofMillis(200L));
        recordSeenMessages(chunk, seen, duplicates);
        if (!chunk.isEmpty()) {
            queue.settle(chunk.ackAll());
            delivered.addAndGet(chunk.messages().size());
        }
    }

    private static void recordSeenMessages(
            final Chunk chunk, final KeySetView<String, Boolean> seen, final AtomicInteger duplicates) {
        for (final Message m : chunk.messages()) {
            if (!seen.add(text(m))) {
                duplicates.incrementAndGet();
            }
        }
    }

    private static ThrowingRunnable concurrentProducerTask(
            final Queue queue, final int producerId, final int perProducer) {
        return () -> {
            for (int i = 0; i < perProducer; i++) {
                queue.publish(msg(producerId + "-" + i));
            }
        };
    }

    @Test
    @DisplayName("최대 전달 횟수 이동은 dead letter 꺼내기를 깨운다")
    void movingTheMaximumNumberOfDeliveriesWakesUpTheDeadLetterDequeueOperation()
            throws ExecutionException, InterruptedException, TimeoutException {
        final Queue dead;
        final Queue q;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
            q.publish(msg("poison"));
            q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(10L));
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                final Future<Chunk> waiting;
                final Chunk received;
                waiting = executor.submit(() -> dead.pull(1, Duration.ofSeconds(5L)));
                Thread.sleep(1050L);
                q.pull(1, Duration.ZERO);
                received = waiting.get(150L, TimeUnit.MILLISECONDS);
                Assertions.assertEquals(
                        "poison", text(received.messages().getFirst()), "Text should match the expected value.");
            }
        }
    }

    @Test
    @DisplayName("단일 활성 컨슈머 큐에서 여러 스레드가 동시에 꺼내도 리스 중인 청크는 하나다 — check 1")
    void evenIfMultipleThreadsAreDequeuedSimultaneouslyFromASingleActiveConsumerQueueThereIsOnlyOneChunkUnderLease()
            throws InterruptedException {
        try (Smq smq = this.open(Duration.ofMinutes(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final AtomicInteger got;
                final ThrowingRunnable puller;
                q = smq.declare("q" + round, QueueOptions.defaults().singleActiveConsumer(true));
                q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d"), msg("e"), msg("f")));
                got = new AtomicInteger();
                puller = () -> {
                    if (!q.pull(2, Duration.ZERO).isEmpty()) {
                        got.incrementAndGet();
                    }
                };
                runConcurrently(Collections.nCopies(8, puller));
                final var assertionValue2Argument2 = got.get();
                final var assertionValue2Argument3 = "round " + round;
                Assertions.assertEquals(1, assertionValue2Argument2, assertionValue2Argument3);
                final var assertionValue1Argument1 = new QueueCounts(4L, 2L, 0L);
                evaluatePmdArgument(assertionValue1Argument1);
                final var assertionValue1Argument2 = q.counts();
                evaluatePmdArgument(assertionValue1Argument2);
                final var assertionValue1Argument3 = "round " + round;
                evaluatePmdArgument(assertionValue1Argument3);
            }
        }
    }

    @Test
    @DisplayName("단일 활성 컨슈머 큐에서 여러 스레드가 동시에 꺼내도 리스 중인 청크는 하나다 — check 2")
    void
            evenIfMultipleThreadsAreDequeuedSimultaneouslyFromASingleActiveConsumerQueueThereIsOnlyOneChunkUnderLeaseCheck2()
                    throws InterruptedException {
        try (Smq smq = this.open(Duration.ofMinutes(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final AtomicInteger got;
                final ThrowingRunnable puller;
                q = smq.declare("q" + round, QueueOptions.defaults().singleActiveConsumer(true));
                q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d"), msg("e"), msg("f")));
                got = new AtomicInteger();
                puller = () -> {
                    if (!q.pull(2, Duration.ZERO).isEmpty()) {
                        got.incrementAndGet();
                    }
                };
                runConcurrently(Collections.nCopies(8, puller));
                final var assertionValue2Argument2 = got.get();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue2Argument3 = "round " + round;
                evaluatePmdArgument(assertionValue2Argument3);
                final var assertionValue1Argument1 = new QueueCounts(4L, 2L, 0L);
                final var assertionValue1Argument2 = q.counts();
                final var assertionValue1Argument3 = "round " + round;
                Assertions.assertEquals(assertionValue1Argument1, assertionValue1Argument2, assertionValue1Argument3);
            }
        }
    }

    @Test
    @DisplayName("여러 스레드가 동시에 꺼내도 같은 메시지가 두 리스에 묶이지 않는다")
    void evenIfMultipleThreadsRetrieveMessagesSimultaneouslyTheSameMessageWillNotBeBoundToTwoLeases()
            throws InterruptedException {
        final ConcurrentPullResult result;
        try (Smq smq = this.open(Duration.ofMinutes(10L)); ) {
            result = collectConcurrentPullResult(smq);
            Assertions.assertTrue(result.failures().isEmpty(), "동시 꺼내기 계약 위반: " + String.join("; ", result.failures()));
        }
    }

    record ConcurrentPullResult(int roundsWithEmptyChunk, List<String> failures) {}

    static ConcurrentPullResult collectConcurrentPullResult(final Smq smq) throws InterruptedException {
        return collectConcurrentPullResult(smq, "race");
    }

    static ConcurrentPullResult collectConcurrentPullResult(final Smq smq, final String queuePrefix)
            throws InterruptedException {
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

    @Test
    @DisplayName("같은 청크를 동시에 정산하면 메시지마다 정확히 한 쪽만 OK다 — check 1")
    void ifTheSameChunkIsSettledSimultaneouslyExactlyOneSideIsOKForEachMessageCheck1() throws InterruptedException {
        try (Smq smq = this.open(Duration.ofMinutes(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final Chunk chunk;
                final List<Outcomes> results;
                final ThrowingRunnable settler;
                q = smq.declare("settle" + round, QueueOptions.defaults());
                q.publish(List.of(msg("a"), msg("b"), msg("c")));
                chunk = q.pull(3, Duration.ZERO);
                results = Collections.synchronizedList(new ArrayList<>());
                settler = () -> results.add(q.settle(chunk.ackAll()));
                runConcurrently(Collections.nCopies(4, settler));
                for (final Message m : chunk.messages()) {
                    final long ok;
                    final String assertionValue1Argument3;
                    ok = results.stream()
                            .filter(r -> r.byMessage().get(m.id()) == Outcome.OK)
                            .count();
                    assertionValue1Argument3 = "round " + round + " " + m.id();
                    Assertions.assertEquals(1L, ok, assertionValue1Argument3);
                }
                evaluate(new QueueCounts(0L, 0L, 0L));
            }
        }
    }

    @Test
    @DisplayName("같은 청크를 동시에 정산하면 메시지마다 정확히 한 쪽만 OK다 — check 2")
    void ifTheSameChunkIsSettledSimultaneouslyExactlyOneSideIsOKForEachMessageCheck2() throws InterruptedException {
        try (Smq smq = this.open(Duration.ofMinutes(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final Chunk chunk;
                final List<Outcomes> results;
                final ThrowingRunnable settler;
                final QueueCounts assertionValue2Argument1;
                final QueueCounts assertionValue2Argument2;
                final String assertionValue2Argument3;
                q = smq.declare("settle" + round, QueueOptions.defaults());
                q.publish(List.of(msg("a"), msg("b"), msg("c")));
                chunk = q.pull(3, Duration.ZERO);
                results = Collections.synchronizedList(new ArrayList<>());
                settler = () -> results.add(q.settle(chunk.ackAll()));
                runConcurrently(Collections.nCopies(4, settler));
                for (final Message m : chunk.messages()) {
                    evaluate(results.stream()
                            .filter(r -> r.byMessage().get(m.id()) == Outcome.OK)
                            .count());
                }
                assertionValue2Argument1 = new QueueCounts(0L, 0L, 0L);
                assertionValue2Argument2 = q.counts();
                assertionValue2Argument3 = "round " + round;
                Assertions.assertEquals(assertionValue2Argument1, assertionValue2Argument2, assertionValue2Argument3);
            }
        }
    }

    record ConcurrentPublishSnapshot(int returnedIds, int uniqueIds, QueueCounts counts) {}

    @Test
    @DisplayName("여러 스레드가 동시에 발행해도 id는 겹치지 않고 모두 들어간다")
    void evenIfMultipleThreadsArePublishedSimultaneouslyTheIDsDoNotOverlapAndAllOfThemAreIncluded()
            throws InterruptedException {
        final ConcurrentPublishSnapshot expected;
        try (Smq smq = this.open(); ) {
            expected = new ConcurrentPublishSnapshot(12, 12, new QueueCounts(12L, 0L, 0L));
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final List<MessageId> ids;
                final ThrowingRunnable publisher;
                final ConcurrentPublishSnapshot actual;
                q = smq.declare("pub" + round, QueueOptions.defaults());
                ids = Collections.synchronizedList(new ArrayList<>());
                publisher = () -> ids.addAll(q.publish(List.of(msg("a"), msg("b"), msg("c"))));
                runConcurrently(Collections.nCopies(4, publisher));
                actual = new ConcurrentPublishSnapshot(
                        ids.size(), Set.copyOf(ids).size(), q.counts());
                Assertions.assertEquals(expected, actual, "Concurrent publish result should match in round " + round);
            }
        }
    }

    @Test
    @DisplayName("여러 스레드가 동시에 연장해도 모두 OK이고 리스는 유지된다 — check 1")
    void evenIfMultipleThreadsAreExtendedSimultaneouslyAllAreOKAndTheLeaseIsMaintainedCheck1()
            throws InterruptedException {
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final Chunk chunk;
                final List<Extension> results;
                final ThrowingRunnable extender;
                final boolean assertionValue1Argument1;
                final String assertionValue1Argument2;
                q = smq.declare("ext" + round, QueueOptions.defaults());
                q.publish(List.of(msg("a"), msg("b")));
                chunk = q.pull(2, Duration.ZERO);
                results = Collections.synchronizedList(new ArrayList<>());
                extender = () -> results.add(q.extend(chunk, Duration.ofSeconds(20L)));
                runConcurrently(Collections.nCopies(4, extender));
                assertionValue1Argument1 =
                        results.stream().allMatch(e -> e.outcomes().allOk());
                assertionValue1Argument2 = "round " + round;
                Assertions.assertTrue(assertionValue1Argument1, assertionValue1Argument2);
                evaluate(new QueueCounts(0L, 2L, 0L));
            }
        }
    }

    @Test
    @DisplayName("여러 스레드가 동시에 연장해도 모두 OK이고 리스는 유지된다 — check 2")
    void evenIfMultipleThreadsAreExtendedSimultaneouslyAllAreOKAndTheLeaseIsMaintainedCheck2()
            throws InterruptedException {
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            for (int round = 0; round < 300; round++) {
                final Queue q;
                final Chunk chunk;
                final List<Extension> results;
                final ThrowingRunnable extender;
                final QueueCounts assertionValue2Argument1;
                final QueueCounts assertionValue2Argument2;
                final String assertionValue2Argument3;
                q = smq.declare("ext" + round, QueueOptions.defaults());
                q.publish(List.of(msg("a"), msg("b")));
                chunk = q.pull(2, Duration.ZERO);
                results = Collections.synchronizedList(new ArrayList<>());
                extender = () -> results.add(q.extend(chunk, Duration.ofSeconds(20L)));
                runConcurrently(Collections.nCopies(4, extender));
                evaluate(results.stream().allMatch(e -> e.outcomes().allOk()));
                assertionValue2Argument1 = new QueueCounts(0L, 2L, 0L);
                assertionValue2Argument2 = q.counts();
                assertionValue2Argument3 = "round " + round;
                Assertions.assertEquals(assertionValue2Argument1, assertionValue2Argument2, assertionValue2Argument3);
            }
        }
    }

    static void runConcurrently(final List<ThrowingRunnable> tasks) throws InterruptedException {
        final CountDownLatch start;
        final List<FutureTask<Void>> running;
        final List<Thread> threads;
        start = new CountDownLatch(1);
        running = new ArrayList<>();
        threads = new ArrayList<>();
        for (final ThrowingRunnable task : tasks) {
            final FutureTask<Void> future;
            future = new FutureTask<>(() -> {
                start.await();
                task.run();
                return null;
            });
            running.add(future);
            threads.add(Thread.ofPlatform().start(future));
        }
        start.countDown();
        for (final Thread t : threads) {
            t.join(30_000L);
            Assertions.assertFalse(t.isAlive(), "Thread should not be alive.");
        }
        for (final FutureTask<Void> future : running) {
            try {
                future.get();
            } catch (ExecutionException expected) {
                throw new AssertionError("Worker thread failed.", expected);
            }
        }
    }

    private static void evaluate(@Nullable final Object ignored) {}

    private static void evaluatePmdArgument(@Nullable final Object ignored) {}

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws InterruptedException;
    }
}
