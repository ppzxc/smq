package io.github.ppzxc.smq.storage.sqlite;

import static java.util.Objects.requireNonNull;

import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueNotFoundException;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import io.github.ppzxc.smq.storage.NewMessage;
import io.github.ppzxc.smq.storage.PullResult;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class SqliteStorageCountersTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private static final Duration LEASE = Duration.ofSeconds(10L);

    @TempDir
    Path dir;

    private static NewMessage message(final int i, final Duration delay) {
        return new NewMessage(new byte[] {(byte) i}, Map.of(), delay);
    }

    private static boolean matchesStored(final SqliteStorage s, final String queue) {
        return ExactCounts.stored(s, queue).equals(s.counts(queue));
    }

    @Test
    void pullPromotesAllDueDelaysEvenWhenTheChunkIsSmaller() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Duration delay;
            final PullResult result;
            s.declare("q", QueueOptions.defaults());
            delay = Duration.ofSeconds(5L);
            s.publish("q", List.of(message(1, delay), message(2, delay), message(3, LEASE)), InstantSource.fixed(T0));
            final var assertionValue5Argument1 = new QueueCounts(0L, 0L, 3L);
            final var assertionValue5Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue5Argument1, assertionValue5Argument2, "Counts should match the expected value.");
            result = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(delay)));
            final var assertionValue4Argument2 = result.messages().size();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = result.messages().getFirst().payload()[0];
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 = new QueueCounts(1L, 1L, 1L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument1 = matchesStored(s, "q");
            evaluatePmdArgument(assertionValue1Argument1);
        }
    }

    @Test
    void pullPromotesAllDueDelaysEvenWhenTheChunkIsSmallerCheck2() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Duration delay;
            final PullResult result;
            s.declare("q", QueueOptions.defaults());
            delay = Duration.ofSeconds(5L);
            s.publish("q", List.of(message(1, delay), message(2, delay), message(3, LEASE)), InstantSource.fixed(T0));
            final var assertionValue5Argument1 = new QueueCounts(0L, 0L, 3L);
            evaluatePmdArgument(assertionValue5Argument1);
            final var assertionValue5Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue5Argument2);
            result = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(delay)));
            final var assertionValue4Argument2 = result.messages().size();
            Assertions.assertEquals(1, assertionValue4Argument2, "Size should match the expected value.");
            final var assertionValue3Argument2 = result.messages().getFirst().payload()[0];
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 = new QueueCounts(1L, 1L, 1L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument1 = matchesStored(s, "q");
            evaluatePmdArgument(assertionValue1Argument1);
        }
    }

    @Test
    void pullPromotesAllDueDelaysEvenWhenTheChunkIsSmallerCheck3() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Duration delay;
            final PullResult result;
            s.declare("q", QueueOptions.defaults());
            delay = Duration.ofSeconds(5L);
            s.publish("q", List.of(message(1, delay), message(2, delay), message(3, LEASE)), InstantSource.fixed(T0));
            final var assertionValue5Argument1 = new QueueCounts(0L, 0L, 3L);
            evaluatePmdArgument(assertionValue5Argument1);
            final var assertionValue5Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue5Argument2);
            result = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(delay)));
            final var assertionValue4Argument2 = result.messages().size();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = result.messages().getFirst().payload()[0];
            Assertions.assertEquals(1, assertionValue3Argument2, "Payload should match the expected value.");
            final var assertionValue2Argument1 = new QueueCounts(1L, 1L, 1L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument1 = matchesStored(s, "q");
            evaluatePmdArgument(assertionValue1Argument1);
        }
    }

    @Test
    void pullPromotesAllDueDelaysEvenWhenTheChunkIsSmallerCheck4() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Duration delay;
            final PullResult result;
            s.declare("q", QueueOptions.defaults());
            delay = Duration.ofSeconds(5L);
            s.publish("q", List.of(message(1, delay), message(2, delay), message(3, LEASE)), InstantSource.fixed(T0));
            final var assertionValue5Argument1 = new QueueCounts(0L, 0L, 3L);
            evaluatePmdArgument(assertionValue5Argument1);
            final var assertionValue5Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue5Argument2);
            result = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(delay)));
            final var assertionValue4Argument2 = result.messages().size();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = result.messages().getFirst().payload()[0];
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 = new QueueCounts(1L, 1L, 1L);
            final var assertionValue2Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
            final var assertionValue1Argument1 = matchesStored(s, "q");
            evaluatePmdArgument(assertionValue1Argument1);
        }
    }

    @Test
    void pullPromotesAllDueDelaysEvenWhenTheChunkIsSmallerCheck5() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Duration delay;
            final PullResult result;
            s.declare("q", QueueOptions.defaults());
            delay = Duration.ofSeconds(5L);
            s.publish("q", List.of(message(1, delay), message(2, delay), message(3, LEASE)), InstantSource.fixed(T0));
            final var assertionValue5Argument1 = new QueueCounts(0L, 0L, 3L);
            evaluatePmdArgument(assertionValue5Argument1);
            final var assertionValue5Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue5Argument2);
            result = s.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(delay)));
            final var assertionValue4Argument2 = result.messages().size();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = result.messages().getFirst().payload()[0];
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 = new QueueCounts(1L, 1L, 1L);
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue2Argument2 = s.counts("q");
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument1 = matchesStored(s, "q");
            Assertions.assertTrue(assertionValue1Argument1, "Stored counts should match for q.");
        }
    }

    @Test
    @DisplayName("무작위 연산 뒤에도 메모리 개수가 저장된 상태 집계와 같고 다시 열어도 같다")
    void inMemoryCountsMatchStoredCountsAfterRandomOperationsAndReopening() {
        final Path db;
        final List<String> failures;
        final List<QueueCounts> beforeClose;
        db = this.dir.resolve("smq.db");
        failures = new ArrayList<>();
        beforeClose = runRandomOperations(db, failures);
        recordReopenMismatches(db, beforeClose, failures);
        Assertions.assertTrue(failures.isEmpty(), String.join("; ", failures));
    }

    private static List<QueueCounts> runRandomOperations(final Path db, final List<String> failures) {
        final Random random;
        final List<PullResult> held;
        random = new Random(20_261_106L);
        held = new ArrayList<>();
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            Instant now;
            s.declare("dead", QueueOptions.defaults());
            s.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            now = T0;
            for (int step = 0; step < 400; step++) {
                now = executeRandomStep(s, random, now, held);
                recordStoredMismatch(failures, "step " + step, s, "q");
                recordStoredMismatch(failures, "step " + step, s, "dead");
            }
            return List.of(s.counts("q"), s.counts("dead"));
        }
    }

    private static Instant executeRandomStep(
            final SqliteStorage s, final Random random, final Instant now, final List<PullResult> held) {
        return switch (random.nextInt(6)) {
            case 0 -> {
                publishRandomBatch(s, random, now);
                yield now;
            }
            case 1 -> pullRandomBatch(s, random, now, held);
            case 2, 3 -> {
                settleRandomHeld(s, random, now, held);
                yield now;
            }
            case 4 -> {
                extendRandomHeld(s, random, now, held);
                yield now;
            }
            default -> now.plusSeconds(1 + random.nextInt(12));
        };
    }

    private static void publishRandomBatch(final SqliteStorage s, final Random random, final Instant now) {
        final List<NewMessage> batch;
        batch = new ArrayList<>();
        for (int i = 0; i <= random.nextInt(4); i++) {
            batch.add(message(i, random.nextInt(3) == 0 ? Duration.ofSeconds(5L) : Duration.ZERO));
        }
        s.publish("q", batch, InstantSource.fixed(now));
    }

    private static Instant pullRandomBatch(
            final SqliteStorage s, final Random random, final Instant now, final List<PullResult> held) {
        final Instant at;
        final PullResult pulled;
        at = now.plusSeconds(random.nextInt(13));
        pulled = s.pull("q", 1 + random.nextInt(4), LEASE, InstantSource.fixed(at));
        if (!pulled.messages().isEmpty()) {
            held.add(pulled);
        }
        return at;
    }

    private static void settleRandomHeld(
            final SqliteStorage s, final Random random, final Instant now, final List<PullResult> held) {
        if (!held.isEmpty()) {
            final PullResult settled;
            final List<Disposition> items;
            settled = held.remove(random.nextInt(held.size()));
            items = new ArrayList<>();
            settled.messages().forEach(m -> items.add(randomDisposition(random, m.id())));
            s.settle(requireNonNull(settled.token()), items, InstantSource.fixed(now));
        }
    }

    private static Disposition randomDisposition(final Random random, final MessageId id) {
        return switch (random.nextInt(4)) {
            case 0 -> new Disposition(id, Kind.ACK);
            case 1 -> new Disposition(id, Kind.NACK);
            case 2 -> new Disposition(id, Kind.NACK, Duration.ofSeconds(7L));
            default -> new Disposition(id, Kind.REJECT);
        };
    }

    private static void extendRandomHeld(
            final SqliteStorage s, final Random random, final Instant now, final List<PullResult> held) {
        if (!held.isEmpty()) {
            final PullResult current;
            current = held.get(random.nextInt(held.size()));
            s.extend(
                    requireNonNull(current.token()),
                    current.messages().stream().map(m -> m.id()).toList(),
                    LEASE,
                    InstantSource.fixed(now));
        }
    }

    private static void recordReopenMismatches(
            final Path db, final List<QueueCounts> beforeClose, final List<String> failures) {
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            if (!beforeClose.get(0).equals(s.counts("q"))) {
                failures.add("reopen: in-memory counts differ for q");
            }
            if (!beforeClose.get(1).equals(s.counts("dead"))) {
                failures.add("reopen: in-memory counts differ for dead");
            }
            recordStoredMismatch(failures, "reopen", s, "q");
            recordStoredMismatch(failures, "reopen", s, "dead");
        }
    }

    @Test
    @DisplayName("시각이 흐르지 않으면 시각 기준 집계와 같고 흐르면 저장된 상태를 따른다 — check 1")
    void ifTimeDoesNotElapseItIsTheSameAsTheTimeBasedAggregationAndIfTimeElapsesItFollowsTheSavedStateCheck1() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final QueueCounts assertionValue1Argument1;
            final QueueCounts assertionValue1Argument2;
            final Instant later;
            s.declare("q", QueueOptions.defaults());
            s.publish(
                    "q",
                    List.of(message(1, Duration.ZERO), message(2, Duration.ZERO), message(3, Duration.ofSeconds(5L))),
                    InstantSource.fixed(T0));
            s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            assertionValue1Argument1 = ExactCounts.at(s, "q", T0);
            assertionValue1Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue1Argument1, assertionValue1Argument2, "Counts should match the expected value.");
            later = T0.plusSeconds(60L);
            evaluate(new QueueCounts(3L, 0L, 0L));
            evaluate(ExactCounts.at(s, "q", later));
            evaluate(new QueueCounts(1L, 1L, 1L));
        }
    }

    @Test
    @DisplayName("시각이 흐르지 않으면 시각 기준 집계와 같고 흐르면 저장된 상태를 따른다 — check 2")
    void ifTimeDoesNotElapseItIsTheSameAsTheTimeBasedAggregationAndIfTimeElapsesItFollowsTheSavedStateCheck2() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Instant later;
            final QueueCounts assertionValue2Argument1;
            final QueueCounts assertionValue2Argument2;
            s.declare("q", QueueOptions.defaults());
            s.publish(
                    "q",
                    List.of(message(1, Duration.ZERO), message(2, Duration.ZERO), message(3, Duration.ofSeconds(5L))),
                    InstantSource.fixed(T0));
            s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            evaluate(ExactCounts.at(s, "q", T0));
            later = T0.plusSeconds(60L);
            assertionValue2Argument1 = new QueueCounts(3L, 0L, 0L);
            assertionValue2Argument2 = ExactCounts.at(s, "q", later);
            Assertions.assertEquals(
                    assertionValue2Argument1, assertionValue2Argument2, "At should match the expected value.");
            evaluate(new QueueCounts(1L, 1L, 1L));
        }
    }

    @Test
    @DisplayName("시각이 흐르지 않으면 시각 기준 집계와 같고 흐르면 저장된 상태를 따른다 — check 3")
    void ifTimeDoesNotElapseItIsTheSameAsTheTimeBasedAggregationAndIfTimeElapsesItFollowsTheSavedStateCheck3() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Instant later;
            final QueueCounts assertionValue3Argument1;
            final QueueCounts assertionValue3Argument2;
            s.declare("q", QueueOptions.defaults());
            s.publish(
                    "q",
                    List.of(message(1, Duration.ZERO), message(2, Duration.ZERO), message(3, Duration.ofSeconds(5L))),
                    InstantSource.fixed(T0));
            s.pull("q", 1, LEASE, InstantSource.fixed(T0));
            evaluate(ExactCounts.at(s, "q", T0));
            later = T0.plusSeconds(60L);
            evaluate(new QueueCounts(3L, 0L, 0L));
            evaluate(ExactCounts.at(s, "q", later));
            assertionValue3Argument1 = new QueueCounts(1L, 1L, 1L);
            assertionValue3Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("없는 큐는 QueueNotFoundException이고 지운 큐도 그렇다 — check 1")
    void aNonExistentQueueIsAQueueNotFoundExceptionAndSoIsADeletedQueueCheck1() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Throwable assertionValue1;
            assertionValue1 = captureThrowable(() -> s.counts("none"));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue1, "Counts should throw QueueNotFoundException.");
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(s.delete("q"));
            evaluate(captureThrowable(() -> s.counts("q")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("없는 큐는 QueueNotFoundException이고 지운 큐도 그렇다 — check 2")
    void aNonExistentQueueIsAQueueNotFoundExceptionAndSoIsADeletedQueueCheck2() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final QueueCounts assertionValue2Argument1;
            final QueueCounts assertionValue2Argument2;
            evaluate(captureThrowable(() -> s.counts("none")));
            s.declare("q", QueueOptions.defaults());
            assertionValue2Argument1 = new QueueCounts(0L, 0L, 0L);
            assertionValue2Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
            evaluate(s.delete("q"));
            evaluate(captureThrowable(() -> s.counts("q")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("없는 큐는 QueueNotFoundException이고 지운 큐도 그렇다 — check 3")
    void aNonExistentQueueIsAQueueNotFoundExceptionAndSoIsADeletedQueueCheck3() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final boolean assertionValue3Argument1;
            evaluate(captureThrowable(() -> s.counts("none")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            assertionValue3Argument1 = s.delete("q");
            Assertions.assertTrue(assertionValue3Argument1, "The existing queue should be deleted.");
            evaluate(captureThrowable(() -> s.counts("q")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("없는 큐는 QueueNotFoundException이고 지운 큐도 그렇다 — check 4")
    void aNonExistentQueueIsAQueueNotFoundExceptionAndSoIsADeletedQueueCheck4() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final Throwable assertionValue4;
            evaluate(captureThrowable(() -> s.counts("none")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(s.delete("q"));
            assertionValue4 = captureThrowable(() -> s.counts("q"));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue4, "Counts should throw QueueNotFoundException.");
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("없는 큐는 QueueNotFoundException이고 지운 큐도 그렇다 — check 5")
    void aNonExistentQueueIsAQueueNotFoundExceptionAndSoIsADeletedQueueCheck5() {
        try (SqliteStorage s = SqliteStorage.open(this.dir.resolve("smq.db"), Durability.PROCESS_CRASH)) {
            final QueueCounts assertionValue5Argument1;
            final QueueCounts assertionValue5Argument2;
            evaluate(captureThrowable(() -> s.counts("none")));
            s.declare("q", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(s.delete("q"));
            evaluate(captureThrowable(() -> s.counts("q")));
            s.declare("q", QueueOptions.defaults());
            assertionValue5Argument1 = new QueueCounts(0L, 0L, 0L);
            assertionValue5Argument2 = s.counts("q");
            Assertions.assertEquals(
                    assertionValue5Argument1, assertionValue5Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("한 번도 발행하지 않은 빈 큐를 닫고 다시 열어도 카운터가 0이다")
    void reopeningAnEmptyQueueLoadsZeroCounts() {
        final Path db;
        db = this.dir.resolve("empty-reopen.db");
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            s.declare("q", QueueOptions.defaults());
        }
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            Assertions.assertEquals(
                    new QueueCounts(0L, 0L, 0L), s.counts("q"), "Reopening an empty queue should load zero counts.");
        }
    }

    @Test
    @DisplayName("발행 후 전부 ACK로 비워진 큐를 닫고 다시 열어도 카운터가 0이다")
    void reopeningADrainedQueueLoadsZeroCounts() {
        final Path db;
        db = this.dir.resolve("drained-reopen.db");
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            final PullResult pulled;
            final List<Disposition> acks;
            s.declare("q", QueueOptions.defaults());
            s.publish("q", List.of(message(1, Duration.ZERO), message(2, Duration.ZERO)), InstantSource.fixed(T0));
            pulled = s.pull("q", 2, LEASE, InstantSource.fixed(T0));
            acks = pulled.messages().stream()
                    .map(m -> new Disposition(m.id(), Kind.ACK))
                    .toList();
            s.settle(requireNonNull(pulled.token()), acks, InstantSource.fixed(T0));
        }
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            Assertions.assertEquals(
                    new QueueCounts(0L, 0L, 0L), s.counts("q"), "Reopening a drained queue should load zero counts.");
        }
    }

    @Test
    @DisplayName("빈 큐와 혼합 큐를 함께 다시 열어도 초기 카운터와 이후 전환 정합성이 유지된다")
    void reopeningEmptyAndPopulatedQueuesPreservesCountsAcrossSubsequentTransitions() {
        final Path db;
        final List<String> failures;
        db = this.dir.resolve("mixed-reopen.db");
        failures = new ArrayList<>();
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            final PullResult drainedPull;
            s.declare("empty", QueueOptions.defaults());
            s.declare("drained", QueueOptions.defaults());
            s.publish("drained", List.of(message(1, Duration.ZERO)), InstantSource.fixed(T0));
            drainedPull = s.pull("drained", 1, LEASE, InstantSource.fixed(T0));
            s.settle(
                    requireNonNull(drainedPull.token()),
                    List.of(new Disposition(drainedPull.messages().getFirst().id(), Kind.ACK)),
                    InstantSource.fixed(T0));
            s.declare("mixed", QueueOptions.defaults());
            s.publish(
                    "mixed",
                    List.of(message(1, Duration.ZERO), message(2, Duration.ZERO), message(3, Duration.ofSeconds(5L))),
                    InstantSource.fixed(T0));
            s.pull("mixed", 1, LEASE, InstantSource.fixed(T0));
        }
        try (SqliteStorage s = SqliteStorage.open(db, Durability.PROCESS_CRASH)) {
            final PullResult emptyPull;
            recordMismatch(failures, "reopen empty", new QueueCounts(0L, 0L, 0L), s.counts("empty"));
            recordStoredMismatch(failures, "reopen empty", s, "empty");
            recordMismatch(failures, "reopen drained", new QueueCounts(0L, 0L, 0L), s.counts("drained"));
            recordStoredMismatch(failures, "reopen drained", s, "drained");
            recordMismatch(failures, "reopen mixed", new QueueCounts(1L, 1L, 1L), s.counts("mixed"));
            recordStoredMismatch(failures, "reopen mixed", s, "mixed");

            s.publish("empty", List.of(message(4, Duration.ZERO)), InstantSource.fixed(T0));
            recordMismatch(failures, "after publish empty", new QueueCounts(1L, 0L, 0L), s.counts("empty"));
            recordStoredMismatch(failures, "after publish empty", s, "empty");

            emptyPull = s.pull("empty", 1, LEASE, InstantSource.fixed(T0));
            recordMismatch(failures, "after pull empty", new QueueCounts(0L, 1L, 0L), s.counts("empty"));
            recordStoredMismatch(failures, "after pull empty", s, "empty");

            s.settle(
                    requireNonNull(emptyPull.token()),
                    List.of(new Disposition(emptyPull.messages().getFirst().id(), Kind.ACK)),
                    InstantSource.fixed(T0));
            recordMismatch(failures, "after ack empty", new QueueCounts(0L, 0L, 0L), s.counts("empty"));
            recordStoredMismatch(failures, "after ack empty", s, "empty");

            s.publish("mixed", List.of(message(5, Duration.ZERO)), InstantSource.fixed(T0));
            s.pull("mixed", 1, LEASE, InstantSource.fixed(T0));
            recordMismatch(failures, "after mixed transition", new QueueCounts(1L, 2L, 1L), s.counts("mixed"));
            recordStoredMismatch(failures, "after mixed transition", s, "mixed");
        }
        Assertions.assertTrue(failures.isEmpty(), String.join("; ", failures));
    }

    private static void recordMismatch(
            final List<String> failures, final String label, final QueueCounts expected, final QueueCounts actual) {
        if (!expected.equals(actual)) {
            failures.add(label + ": expected " + expected + " but was " + actual);
        }
    }

    private static void recordStoredMismatch(
            final List<String> failures, final String label, final SqliteStorage s, final String queue) {
        if (!matchesStored(s, queue)) {
            failures.add(label + ": stored counts differ for " + queue);
        }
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
}
