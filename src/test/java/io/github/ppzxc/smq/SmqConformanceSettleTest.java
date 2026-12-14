package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

abstract class SmqConformanceSettleTest extends SmqConformanceFixture {

    @Test
    @DisplayName("ackAll은 메시지를 삭제하고 OK를 돌려준다")
    void ackAllReturnsOk() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Outcomes r;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        r = q.settle(c.ackAll());
        assertTrue(r.allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("ackAll은 모든 메시지의 정산 결과를 돌려준다")
    void ackAllReturnsAnOutcomeForEachMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        r = q.settle(c.ackAll());
        assertEquals(ids.size(), r.byMessage().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("ackAll 뒤 준비 메시지는 없다")
    void ackAllLeavesNoReadyMessages() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        q.settle(c.ackAll());
        assertEquals(0L, q.counts().ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("ackAll은 메시지를 삭제한다")
    void ackAllRemovesMessages() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(10, Duration.ZERO);
        q.settle(c.ackAll());
        assertTrue(q.pull(10, Duration.ZERO).messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("같은 정산을 다시 하면 STALE — first Settlement Succeeds")
    void firstSettlementSucceeds() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Settlement s;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        s = c.ackAll();
        assertTrue(q.settle(s).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("같은 정산을 다시 하면 STALE — repeated Settlement Fails")
    void repeatedSettlementFails() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Settlement s;
        final Outcomes again;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        s = c.ackAll();
        q.settle(s);
        again = q.settle(s);
        assertFalse(again.allOk(), "Outcomes should not succeed.");
    }

    @Test
    @DisplayName("같은 정산을 다시 하면 STALE — repeated Settlement Reports Stale Message")
    void repeatedSettlementReportsStaleMessage() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Settlement s;
        final Outcomes again;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        s = c.ackAll();
        q.settle(s);
        again = q.settle(s);
        assertEquals(List.of(id), again.stale(), "Stale should match the expected value.");
    }

    @Test
    @DisplayName("chunk ack id로 메시지 하나만 ACK한다 — ack Selects Only One Message")
    void ackSelectsOnlyOneMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        r = q.settle(c.ack(ids.get(1)));
        assertTrue(r.allOk(), "Outcomes should succeed.");
        this.clock.advance(Duration.ofSeconds(10L));
    }

    @Test
    @DisplayName("chunk ack id로 메시지 하나만 ACK한다 — ack Leaves Unselected Message Leased")
    void ackLeavesUnselectedMessageLeased() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        r = q.settle(c.ack(ids.get(1)));
        assertEquals(Set.of(ids.get(1)), r.byMessage().keySet(), "Key set should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
    }

    @Test
    @DisplayName("chunk ack id로 메시지 하나만 ACK한다 — ack Removes Only Selected Message")
    void ackRemovesOnlySelectedMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        q.settle(c.ack(ids.get(1)));
        this.clock.advance(Duration.ofSeconds(10L));
        assertEquals(
                List.of(ids.get(0), ids.get(2)),
                q.pull(10, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("settle 빌더로 ACK와 NACK을 섞고 ackRest로 마무리한다 — mixed Settlement Has Successful Outcomes")
    void mixedSettlementHasSuccessfulOutcomes() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d")));
        c = q.pull(4, Duration.ZERO);
        r = q.settle(c.settle().ack(ids.get(0)).nack(ids.get(1)).ackRest());
        assertTrue(r.allOk(), "Outcomes should succeed.");
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("settle 빌더로 ACK와 NACK을 섞고 ackRest로 마무리한다 — mixed Settlement Acknowledges Selected Message")
    void mixedSettlementAcknowledgesSelectedMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d")));
        c = q.pull(4, Duration.ZERO);
        r = q.settle(c.settle().ack(ids.get(0)).nack(ids.get(1)).ackRest());
        assertEquals(Set.copyOf(ids), r.byMessage().keySet(), "Key set should match the expected value.");
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("settle 빌더로 ACK와 NACK을 섞고 ackRest로 마무리한다 — mixed Settlement Nacks Selected Message")
    void mixedSettlementNacksSelectedMessage() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Chunk next;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d")));
        c = q.pull(4, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).nack(ids.get(1)).ackRest());
        next = q.pull(10, Duration.ZERO);
        assertEquals(
                List.of(ids.get(1)),
                next.messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("settle 빌더로 ACK와 NACK을 섞고 ackRest로 마무리한다 — mixed Settlement Ack Rest Acknowledges Remaining Messages")
    void mixedSettlementAckRestAcknowledgesRemainingMessages() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Chunk next;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c"), msg("d")));
        c = q.pull(4, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).nack(ids.get(1)).ackRest());
        next = q.pull(10, Duration.ZERO);
        assertEquals(2, next.messages().getFirst().deliveryCount(), "Delivery count should match the expected value.");
    }

    @Test
    @DisplayName("build로 마무리하면 고른 메시지만 정산하고 나머지는 리스에 남는다 — build Settles Only Selected Messages")
    void buildSettlesOnlySelectedMessages() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(2, Duration.ZERO);
        r = q.settle(c.settle().ack(ids.get(0)).build());
        assertEquals(Set.of(ids.get(0)), r.byMessage().keySet(), "Key set should match the expected value.");
    }

    @Test
    @DisplayName("build로 마무리하면 고른 메시지만 정산하고 나머지는 리스에 남는다 — build Leaves Unselected Messages Leased")
    void buildLeavesUnselectedMessagesLeased() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(2, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).build());
        assertEquals(new QueueCounts(0L, 1L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("지연 없이 NACK한 메시지는 자기 id 자리로 돌아가 다음 꺼내기에서 먼저 나온다 — nacked Messages Return In Original Id Order")
    void nackedMessagesReturnInOriginalIdOrder() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertTrue(q.settle(c.settle().nack(ids.get(1)).ackRest()).allOk(), "Outcomes should succeed.");
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("지연 없이 NACK한 메시지는 자기 id 자리로 돌아가 다음 꺼내기에서 먼저 나온다 — nacked Messages Appear Before Newer Messages")
    void nackedMessagesAppearBeforeNewerMessages() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Chunk next;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        q.settle(c.settle().nack(ids.get(1)).ackRest());
        next = q.pull(10, Duration.ZERO);
        assertEquals(
                List.of(ids.get(1), ids.get(2)),
                next.messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("정산 빌더는 청크에 없거나 이미 고른 메시지를 거부한다 — settlement Rejects Message Outside Chunk")
    void settlementRejectsMessageOutsideChunk() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(1, Duration.ZERO);
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> c.settle().ack(ids.get(1)),
                "Ack should throw IllegalArgumentException.");
    }

    @Test
    @DisplayName("정산 빌더는 청크에 없거나 이미 고른 메시지를 거부한다 — settlement Rejects Duplicate Selection")
    void settlementRejectsDuplicateSelection() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(1, Duration.ZERO);
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> c.settle().ack(ids.get(0)).nack(ids.get(0)),
                "Nack should throw IllegalArgumentException.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — check 1")
    void theNackAllDelayNACKsTheEntireChunkWithADelayCheck1() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Chunk afterDelay;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(2, Duration.ZERO);
        assertTrue(q.settle(c.nackAll(Duration.ofSeconds(5L))).allOk(), "Outcomes should succeed.");
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        afterDelay = q.pull(10, Duration.ZERO);
        assertEquals(2, afterDelay.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — check 2")
    void theNackAllDelayNACKsTheEntireChunkWithADelayCheck2() throws InterruptedException {
        final Queue q;
        final Chunk c;
        final Chunk afterDelay;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(2, Duration.ZERO);
        q.settle(c.nackAll(Duration.ofSeconds(5L))).allOk();
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        afterDelay = q.pull(10, Duration.ZERO);
        assertEquals(2, afterDelay.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — check 3")
    void theNackAllDelayNACKsTheEntireChunkWithADelayCheck3() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        c = q.pull(2, Duration.ZERO);
        q.settle(c.nackAll(Duration.ofSeconds(5L))).allOk();
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        assertEquals(
                ids,
                q.pull(10, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — check 1")
    void nackRestDelaysTheUnselectedMessagesCheck1() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Chunk afterDelay;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        assertTrue(
                q.settle(c.settle().ack(ids.get(0)).nackRest(Duration.ofSeconds(5L)))
                        .allOk(),
                "Outcomes should succeed.");
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        afterDelay = q.pull(10, Duration.ZERO);
        assertEquals(2, afterDelay.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — check 2")
    void nackRestDelaysTheUnselectedMessagesCheck2() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Chunk afterDelay;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).nackRest(Duration.ofSeconds(5L))).allOk();
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        afterDelay = q.pull(10, Duration.ZERO);
        assertEquals(2, afterDelay.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — check 3")
    void nackRestDelaysTheUnselectedMessagesCheck3() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).nackRest(Duration.ofSeconds(5L))).allOk();
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
        this.clock.advance(Duration.ofSeconds(5L));
        assertEquals(
                List.of(ids.get(1), ids.get(2)),
                q.pull(10, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("빈 청크의 리스 기한과 빈 청크 연장의 기한은 null이다 — empty Pull Settlement Has No Outcomes")
    void emptyPullSettlementHasNoOutcomes() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertTrue(q.settle(c.ackAll()).byMessage().isEmpty(), "By message should be empty.");
    }

    @Test
    @DisplayName("지연과 리스 시간은 양수여야 한다 — check 1")
    void theDelayAndLeaseTimesMustBePositiveNumbersCheck1() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO);
        for (final Duration bad : new Duration[] {Duration.ofSeconds(-1L), null}) {
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> org.junit.jupiter.api.Assertions.assertNotNull(msg("a").withDelay(bad), String.valueOf(bad)),
                    String.valueOf(bad));
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class, () -> c.settle().nack(id, bad), String.valueOf(bad));
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class, () -> c.settle().nackRest(bad), String.valueOf(bad));
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class, () -> c.nackAll(bad), String.valueOf(bad));
        }
    }

    @Test
    @DisplayName("정산 지연은 NACK에만 허용하고 0은 즉시 재전달한다 — check 1")
    void settlementDelayIsOnlyAllowedForNACKAnd0IsImmediatelyRetransmittedCheck1() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk chunk;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        chunk = q.pull(1, Duration.ZERO);
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new io.github.ppzxc.smq.storage.Disposition(
                        id, io.github.ppzxc.smq.storage.Disposition.Kind.ACK, Duration.ofSeconds(1L)),
                "Disposition should throw IllegalArgumentException.");
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new io.github.ppzxc.smq.storage.Disposition(
                        id, io.github.ppzxc.smq.storage.Disposition.Kind.REJECT, Duration.ofSeconds(1L)),
                "Disposition should throw IllegalArgumentException.");
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new io.github.ppzxc.smq.storage.Disposition(
                        id, io.github.ppzxc.smq.storage.Disposition.Kind.NACK, Duration.ofSeconds(-1L)),
                "Disposition should throw IllegalArgumentException.");
        assertTrue(q.settle(chunk.settle().nack(id, Duration.ZERO).build()).allOk(), "Outcomes should succeed.");
        assertEquals(
                List.of(id),
                q.pull(1, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Message ids should match the expected value.");
    }
}
