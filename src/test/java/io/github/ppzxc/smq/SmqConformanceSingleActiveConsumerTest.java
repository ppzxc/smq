package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

@Timeout(60L)
abstract class SmqConformanceSingleActiveConsumerTest extends SmqConformanceFixture {
    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 1")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarations() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue7Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 2")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck2() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue6Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 3")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck3() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            Assertions.assertEquals(single, assertionValue5Argument2, "Options should match the expected value.");
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 4")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck4() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue4,
                    "Declare should throw QueueDeclarationConflictException.");
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 5")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck5() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            Assertions.assertEquals(single, assertionValue3Argument2, "Existing should match the expected value.");
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 6")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck6() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            Assertions.assertFalse(assertionValue2Argument1, "Single active consumer mode should be disabled.");
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 7")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck7() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue1,
                    "Declare should throw QueueDeclarationConflictException.");
        }
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — single Active Expired Lease Redelivers")
    void singleActiveExpiredLeaseRedelivers() throws Exception {
        final Queue q;
        final List<MessageId> ids;
        final Chunk first;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L))
                .declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        ids = q.publish(List.of(msg("a"), msg("b")));
        first = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(1, Duration.ZERO);
        Assertions.assertEquals(
                ids.getFirst(), second.messages().getFirst().id(), "Message ID should match the expected value.");
        q.extend(first, Duration.ofSeconds(100L));
        q.pull(1, Duration.ZERO);
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — single Active Late Extension Is Stale")
    void singleActiveLateExtensionIsStale() throws Exception {
        final Queue q;
        final List<MessageId> ids;
        final Chunk first;
        final Extension late;
        q = this.open(Duration.ofSeconds(10L))
                .declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        ids = q.publish(List.of(msg("a"), msg("b")));
        first = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        late = q.extend(first, Duration.ofSeconds(100L));
        Assertions.assertEquals(ids, late.outcomes().stale(), "Stale should match the expected value.");
        q.pull(1, Duration.ZERO);
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — single Active Late Extension Preserves Counts")
    void singleActiveLateExtensionPreservesCounts() throws Exception {
        final Queue q;
        final Chunk first;
        q = this.open(Duration.ofSeconds(10L))
                .declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        q.publish(List.of(msg("a"), msg("b")));
        first = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.extend(first, Duration.ofSeconds(100L));
        Assertions.assertEquals(new QueueCounts(0L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        q.pull(1, Duration.ZERO);
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — second Lease Can Be Settled After Stale Extension")
    void secondLeaseCanBeSettledAfterStaleExtension() throws Exception {
        final Queue q;
        final Chunk first;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L))
                .declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        q.publish(List.of(msg("a"), msg("b")));
        first = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(1, Duration.ZERO);
        q.extend(first, Duration.ofSeconds(100L));
        Assertions.assertTrue(q.settle(second.ackAll()).allOk(), "Outcomes should succeed.");
        q.pull(1, Duration.ZERO);
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — stale Extension Does Not Revive Lease")
    void staleExtensionDoesNotReviveLease() throws Exception {
        final Queue q;
        final List<MessageId> ids;
        final Chunk first;
        final Chunk second;
        final Chunk third;
        q = this.open(Duration.ofSeconds(10L))
                .declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        ids = q.publish(List.of(msg("a"), msg("b")));
        first = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(1, Duration.ZERO);
        q.extend(first, Duration.ofSeconds(100L));
        q.settle(second.ackAll());
        third = q.pull(1, Duration.ZERO);
        Assertions.assertEquals(
                ids.get(1), third.messages().getFirst().id(), "Message ID should match the expected value.");
    }

    private static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }

    private static @Nullable Object evaluatePmdArgument(final @Nullable Object value) {
        return value;
    }
}
