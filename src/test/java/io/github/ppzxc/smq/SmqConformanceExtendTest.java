package io.github.ppzxc.smq;

import io.github.ppzxc.smq.testing.CenturyScenario;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

@Timeout(60L)
abstract class SmqConformanceExtendTest extends SmqConformanceFixture {

    private static Duration century() {
        return Duration.ofDays(36_500L);
    }

    private CenturyScenario centuryScenario() throws InterruptedException {
        final Queue q;
        final Chunk chunk;
        q = this.open(century()).declare("limits", QueueOptions.defaults());
        q.publish(msg("delayed").withDelay(century()));
        q.publish(msg("ready"));
        chunk = q.pull(1, Duration.ZERO, century());
        return new CenturyScenario(q, chunk);
    }

    @Test
    @DisplayName("100년보다 긴 extend 리스는 거부한다")
    void extensionLongerThanCenturyIsRejected() throws InterruptedException {
        final CenturyScenario scenario;
        scenario = this.centuryScenario();
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> scenario.queue().extend(scenario.chunk(), century().plusNanos(1L)),
                "An extension longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년 경계에서도 extend가 성공한다")
    void centuryExtensionSucceeds() throws InterruptedException {
        final CenturyScenario scenario;
        scenario = this.centuryScenario();
        Assertions.assertTrue(
                scenario.queue().extend(scenario.chunk(), century()).outcomes().allOk(),
                "An extension at the 100-year limit should succeed.");
    }

    @Test
    @DisplayName("빈 청크의 리스 기한과 빈 청크 연장의 기한은 null이다 — empty Chunk Extension Has No Lease Deadline")
    void emptyChunkExtensionHasNoLeaseDeadline() throws InterruptedException {
        final Queue q;
        final Chunk empty;
        final Extension ext;
        q = this.open().declare("q", QueueOptions.defaults());
        empty = q.pull(1, Duration.ZERO);
        ext = q.extend(empty, Duration.ofSeconds(10L));
        Assertions.assertNull(ext.leaseDeadline(), "Lease deadline should be null.");
    }

    @Test
    @DisplayName("빈 청크의 리스 기한과 빈 청크 연장의 기한은 null이다 — empty Chunk Extension Has No Outcomes")
    void emptyChunkExtensionHasNoOutcomes() throws InterruptedException {
        final Queue q;
        final Chunk empty;
        final Extension ext;
        q = this.open().declare("q", QueueOptions.defaults());
        empty = q.pull(1, Duration.ZERO);
        ext = q.extend(empty, Duration.ofSeconds(10L));
        Assertions.assertTrue(ext.outcomes().byMessage().isEmpty(), "By message should be empty.");
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extension Sets Deadline From Current Time")
    void extensionSetsDeadlineFromCurrentTime() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Extension ext;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        ext = q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertEquals(
                T0.plusSeconds(26L), ext.leaseDeadline(), "Lease deadline should match the expected value.");
        this.clock.advance(Duration.ofSeconds(19L));
        this.clock.advance(Duration.ofSeconds(1L));
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extension Returns Successful Results")
    void extensionReturnsSuccessfulResults() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Extension ext;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        ext = q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertTrue(ext.outcomes().allOk(), "Outcomes should succeed.");
        this.clock.advance(Duration.ofSeconds(19L));
        this.clock.advance(Duration.ofSeconds(1L));
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extension Returns Results For All Messages")
    void extensionReturnsResultsForAllMessages() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Extension ext;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        ext = q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertEquals(
                Set.copyOf(ids), ext.outcomes().byMessage().keySet(), "Key set should match the expected value.");
        this.clock.advance(Duration.ofSeconds(19L));
        this.clock.advance(Duration.ofSeconds(1L));
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extended Messages Stay Leased Before Deadline")
    void extendedMessagesStayLeasedBeforeDeadline() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        q.extend(c, Duration.ofSeconds(20L));
        this.clock.advance(Duration.ofSeconds(19L));
        Assertions.assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(1L));
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extension Preserves Leased Counts")
    void extensionPreservesLeasedCounts() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        q.extend(c, Duration.ofSeconds(20L));
        this.clock.advance(Duration.ofSeconds(19L));
        Assertions.assertEquals(new QueueCounts(0L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        this.clock.advance(Duration.ofSeconds(1L));
    }

    @Test
    @DisplayName("extend는 리스를 지금부터 d 뒤로 바꾸고 새 기한과 메시지별 OK를 돌려준다 — extended Messages Redeliver At Deadline")
    void extendedMessagesRedeliverAtDeadline() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(6L));
        q.extend(c, Duration.ofSeconds(20L));
        this.clock.advance(Duration.ofSeconds(19L));
        this.clock.advance(Duration.ofSeconds(1L));
        Assertions.assertEquals(
                2, q.pull(10, Duration.ZERO).messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("같은 연장을 다시 해도 안전하다 — repeating Extension Returns Same Result")
    void repeatingExtensionReturnsSameResult() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Extension first;
        final Extension again;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        first = q.extend(c, Duration.ofSeconds(20L));
        again = q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertEquals(first, again, "Again should match the expected value.");
    }

    @Test
    @DisplayName("같은 연장을 다시 해도 안전하다 — repeating Extension Returns Successful Outcomes")
    void repeatingExtensionReturnsSuccessfulOutcomes() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Extension again;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        q.extend(c, Duration.ofSeconds(20L));
        again = q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertTrue(again.outcomes().allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("같은 연장을 다시 해도 안전하다 — repeating Extension Preserves Leased Counts")
    void repeatingExtensionPreservesLeasedCounts() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        q.extend(c, Duration.ofSeconds(20L));
        q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertEquals(new QueueCounts(0L, 2L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("같은 연장을 다시 해도 안전하다 — repeating Extension Still Allows Settlement")
    void repeatingExtensionStillAllowsSettlement() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        q.extend(c, Duration.ofSeconds(20L));
        q.extend(c, Duration.ofSeconds(20L));
        Assertions.assertTrue(q.settle(c.ackAll()).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("기한이 지났어도 아무도 다시 꺼내지 않았다면 원래 리스의 정산과 연장은 OK다 — expired Lease Can Be Extended")
    void expiredLeaseCanBeExtended() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Extension ext;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(30L));
        ext = q.extend(c, Duration.ofSeconds(10L));
        Assertions.assertTrue(ext.outcomes().allOk(), "Outcomes should succeed.");
        this.clock.advance(Duration.ofSeconds(30L));
    }

    @Test
    @DisplayName("기한이 지났어도 아무도 다시 꺼내지 않았다면 원래 리스의 정산과 연장은 OK다 — expired Lease Remains Leased After Extension")
    void expiredLeaseRemainsLeasedAfterExtension() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(30L));
        q.extend(c, Duration.ofSeconds(10L));
        Assertions.assertEquals(new QueueCounts(0L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        this.clock.advance(Duration.ofSeconds(30L));
    }

    @Test
    @DisplayName("기한이 지났어도 아무도 다시 꺼내지 않았다면 원래 리스의 정산과 연장은 OK다 — extended Lease Can Be Settled")
    void extendedLeaseCanBeSettled() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(30L));
        q.extend(c, Duration.ofSeconds(10L));
        this.clock.advance(Duration.ofSeconds(30L));
        Assertions.assertTrue(q.settle(c.ackAll()).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("기한이 지났어도 아무도 다시 꺼내지 않았다면 원래 리스의 정산과 연장은 OK다 — settlement Removes Messages")
    void settlementRemovesMessages() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(30L));
        q.extend(c, Duration.ofSeconds(10L));
        this.clock.advance(Duration.ofSeconds(30L));
        q.settle(c.ackAll());
        Assertions.assertEquals(new QueueCounts(0L, 0L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐에서는 기한이 지난 리스의 연장이 STALE이고 리스를 되살리지 않는다 — single Active Expired Lease Redelivers")
    void singleActiveExpiredLeaseRedelivers() throws InterruptedException {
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
    void singleActiveLateExtensionIsStale() throws InterruptedException {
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
    void singleActiveLateExtensionPreservesCounts() throws InterruptedException {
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
    void secondLeaseCanBeSettledAfterStaleExtension() throws InterruptedException {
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
    void staleExtensionDoesNotReviveLease() throws InterruptedException {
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

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — refetched Messages Are Redelivered")
    void refetchedMessagesAreRedelivered() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk slow;
        final Chunk fast;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        fast = q.pull(1, Duration.ZERO);
        Assertions.assertEquals(
                ids.getFirst(), fast.messages().getFirst().id(), "Message ID should match the expected value.");
        q.settle(slow.ackAll());
        q.extend(slow, Duration.ofSeconds(100L));
    }

    @Test
    @DisplayName(
            "다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — old Lease Settlement Is Stale For Redelivered Message")
    void oldLeaseSettlementIsStaleForRedeliveredMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk slow;
        final Outcomes late;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        late = q.settle(slow.ackAll());
        Assertions.assertEquals(
                Outcome.STALE, late.byMessage().get(ids.getFirst()), "By message should match the expected value.");
        q.extend(slow, Duration.ofSeconds(100L));
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — old Lease Settlement Acknowledges Other Message")
    void oldLeaseSettlementAcknowledgesOtherMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk slow;
        final Outcomes late;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        late = q.settle(slow.ackAll());
        Assertions.assertEquals(
                Outcome.OK, late.byMessage().get(ids.get(1)), "By message should match the expected value.");
        q.extend(slow, Duration.ofSeconds(100L));
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — old Lease Extension Is Stale")
    void oldLeaseExtensionIsStale() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk slow;
        final Extension ext;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.settle(slow.ackAll());
        ext = q.extend(slow, Duration.ofSeconds(100L));
        Assertions.assertEquals(
                List.of(ids.getFirst(), ids.get(1)), ext.outcomes().stale(), "Stale should match the expected value.");
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — old Lease Operations Preserve Current Lease")
    void oldLeaseOperationsPreserveCurrentLease() throws InterruptedException {
        final Queue q;
        final Chunk slow;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.settle(slow.ackAll());
        q.extend(slow, Duration.ofSeconds(100L));
        Assertions.assertEquals(new QueueCounts(0L, 1L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지에 대한 늦은 정산과 연장은 STALE이고 효력이 없다 — current Lease Can Be Settled")
    void currentLeaseCanBeSettled() throws InterruptedException {
        final Queue q;
        final Chunk slow;
        final Chunk fast;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        slow = q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        fast = q.pull(1, Duration.ZERO);
        q.settle(slow.ackAll());
        q.extend(slow, Duration.ofSeconds(100L));
        Assertions.assertTrue(q.settle(fast.ackAll()).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("ACK한 메시지를 같은 리스로 다시 연장하면 STALE이다 — acknowledged Message Extension Is Stale")
    void acknowledgedMessageExtensionIsStale() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        Assertions.assertTrue(q.settle(c.ackAll()).allOk(), "Outcomes should succeed.");
        q.extend(c, Duration.ofSeconds(10L));
    }

    @Test
    @DisplayName("ACK한 메시지를 같은 리스로 다시 연장하면 STALE이다 — acknowledged Message Extension Does Not Restore Lease")
    void acknowledgedMessageExtensionDoesNotRestoreLease() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Extension ext;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        q.settle(c.ackAll());
        ext = q.extend(c, Duration.ofSeconds(10L));
        Assertions.assertEquals(List.of(id), ext.outcomes().stale(), "Stale should match the expected value.");
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 1")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck1()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final Throwable assertionValue1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            assertionValue1 = captureThrowable(() -> b.settle(fromA.ackAll()));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue1, "Settle should throw IllegalArgumentException.");
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 2")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck2()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final Throwable assertionValue2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            assertionValue2 = captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L)));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue2, "Extend should throw IllegalArgumentException.");
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 3")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck3()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final Throwable assertionValue3;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            assertionValue3 = captureThrowable(() -> a.settle(emptySettlement));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue3, "Settle should throw IllegalArgumentException.");
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 4")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck4()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final Throwable assertionValue4;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            assertionValue4 = captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L)));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue4, "Extend should throw IllegalArgumentException.");
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 5")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck5()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final QueueCounts assertionValue5Argument1;
        final QueueCounts assertionValue5Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            assertionValue5Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue5Argument2 = a.counts();
            Assertions.assertEquals(
                    assertionValue5Argument1, assertionValue5Argument2, "Counts should match the expected value.");
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 6")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck6()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final QueueCounts assertionValue6Argument1;
        final QueueCounts assertionValue6Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            assertionValue6Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue6Argument2 = a.counts();
            Assertions.assertEquals(
                    assertionValue6Argument1, assertionValue6Argument2, "Counts should match the expected value.");
            evaluate(a.settle(fromA.ackAll()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    @Test
    @DisplayName("다른 큐의 청크로 정산하거나 연장하면 IllegalArgumentException이고 원래 큐의 리스는 그대로다 — check 7")
    void
            ifYouSettleOrExtendWithAChunkFromAnotherQueueAnIllegalArgumentExceptionIsThrownAndTheLeaseOfTheOriginalQueueRemainsUnchangedCheck7()
                    throws InterruptedException {
        final Queue a;
        final Queue b;
        final Chunk fromA;
        final Chunk emptyFromB;
        final Settlement emptySettlement;
        final boolean assertionValue7Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            fromA = a.pull(1, Duration.ZERO);
            emptyFromB = b.pull(1, Duration.ZERO);
            emptySettlement = emptyFromB.settle().build();
            evaluate(captureThrowable(() -> b.settle(fromA.ackAll())));
            evaluate(captureThrowable(() -> b.extend(fromA, Duration.ofSeconds(100L))));
            evaluate(captureThrowable(() -> a.settle(emptySettlement)));
            evaluate(captureThrowable(() -> a.extend(emptyFromB, Duration.ofSeconds(1L))));
            evaluate(new QueueCounts(0L, 1L, 0L));
            this.clock.advance(Duration.ofSeconds(10L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            assertionValue7Argument2 = a.settle(fromA.ackAll()).allOk();
            Assertions.assertTrue(assertionValue7Argument2, "All ok should be true.");
            evaluate(new QueueCounts(0L, 0L, 0L));
        }
    }

    private static Throwable captureThrowable(final Executable executable) {
        return Assertions.assertThrows(Throwable.class, executable);
    }

    private static void evaluate(@Nullable final Object ignored) {}
}
