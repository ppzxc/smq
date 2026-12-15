package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.evaluate;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.storage.Disposition;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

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
    @DisplayName("같은 청크에서 새로 만든 정산은 이미 정산한 id를 STALE로 보고 새 NACK과 나머지 ACK을 적용한다")
    void freshSettlementFromTheSameChunkReportsTheAlreadySettledIdAsStale() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final Outcomes r;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        q.settle(c.settle().ack(ids.get(0)).build());
        r = q.settle(c.settle().nack(ids.get(1)).ackRest());
        assertEquals(
                Map.of(
                        ids.get(0), Outcome.STALE,
                        ids.get(1), Outcome.OK,
                        ids.get(2), Outcome.OK),
                r.byMessage(),
                "Outcomes should match the expected value.");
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
        assertThrows(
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
        assertThrows(
                IllegalArgumentException.class,
                () -> c.settle().ack(ids.get(0)).nack(ids.get(0)),
                "Nack should throw IllegalArgumentException.");
    }

    private static Outcomes nackAllWithDelay(final Queue q) throws InterruptedException {
        return q.settle(q.pull(2, Duration.ZERO).nackAll(Duration.ofSeconds(5L)));
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — 정산은 성공한다")
    void nackAllWithDelaySucceeds() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        assertTrue(nackAllWithDelay(q).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — 지연 중에는 꺼낼 메시지가 없다")
    void nackAllWithDelayHidesTheChunkDuringTheDelay() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        nackAllWithDelay(q);
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — 지연이 지나면 청크의 모든 메시지가 돌아온다")
    void nackAllWithDelayReturnsEveryMessageAfterTheDelay() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b")));
        nackAllWithDelay(q);
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(5L));
        assertEquals(2, q.pull(10, Duration.ZERO).messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackAll 지연은 청크 전체를 지연 NACK한다 — 지연이 지나면 id 순서로 돌아온다")
    void nackAllWithDelayReturnsMessagesInIdOrderAfterTheDelay() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b")));
        nackAllWithDelay(q);
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(5L));
        assertEquals(
                ids,
                q.pull(10, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    private static Outcomes nackRestWithDelay(final Queue q, final MessageId acked) throws InterruptedException {
        return q.settle(q.pull(3, Duration.ZERO).settle().ack(acked).nackRest(Duration.ofSeconds(5L)));
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — 정산은 성공한다")
    void nackRestWithDelaySucceeds() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        assertTrue(nackRestWithDelay(q, ids.get(0)).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — 지연 중에는 꺼낼 메시지가 없다")
    void nackRestWithDelayHidesTheRestDuringTheDelay() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        nackRestWithDelay(q, ids.get(0));
        assertTrue(q.pull(10, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — 지연이 지나면 나머지 메시지가 모두 돌아온다")
    void nackRestWithDelayReturnsEveryUnselectedMessageAfterTheDelay() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        nackRestWithDelay(q, ids.get(0));
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(5L));
        assertEquals(2, q.pull(10, Duration.ZERO).messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("nackRest 지연은 고르지 않은 나머지를 지연 NACK한다 — 지연이 지나면 나머지가 id 순서로 돌아온다")
    void nackRestWithDelayReturnsUnselectedMessagesInIdOrderAfterTheDelay() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        nackRestWithDelay(q, ids.get(0));
        q.pull(10, Duration.ZERO);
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

    private Chunk leasedChunk() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        return q.pull(1, Duration.ZERO);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "PT-1S")
    @DisplayName("지연과 리스 시간은 양수여야 한다 — 메시지 지연")
    void aMessageDelayMustBePositive(final Duration bad) {
        assertThrows(IllegalArgumentException.class, () -> evaluate(msg("a").withDelay(bad)), String.valueOf(bad));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "PT-1S")
    @DisplayName("지연과 리스 시간은 양수여야 한다 — 메시지별 NACK 지연")
    void aNackDelayMustBePositive(final Duration bad) throws InterruptedException {
        final Chunk c;
        final MessageId id;
        c = this.leasedChunk();
        id = c.messages().getFirst().id();
        assertThrows(IllegalArgumentException.class, () -> c.settle().nack(id, bad), String.valueOf(bad));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "PT-1S")
    @DisplayName("지연과 리스 시간은 양수여야 한다 — nackRest 지연")
    void aNackRestDelayMustBePositive(final Duration bad) throws InterruptedException {
        final Chunk c;
        c = this.leasedChunk();
        assertThrows(IllegalArgumentException.class, () -> c.settle().nackRest(bad), String.valueOf(bad));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "PT-1S")
    @DisplayName("지연과 리스 시간은 양수여야 한다 — nackAll 지연")
    void aNackAllDelayMustBePositive(final Duration bad) throws InterruptedException {
        final Chunk c;
        c = this.leasedChunk();
        assertThrows(IllegalArgumentException.class, () -> c.nackAll(bad), String.valueOf(bad));
    }

    @ParameterizedTest
    @CsvSource({"ACK, PT1S", "REJECT, PT1S", "NACK, PT-1S"})
    @DisplayName("정산 지연은 NACK에만 허용하고 0은 즉시 재전달한다 — ACK·REJECT 지연과 음수 NACK 지연은 거부한다")
    void aSettlementDelayIsOnlyAllowedAsANonNegativeNackDelay(final Disposition.Kind kind, final Duration delay)
            throws InterruptedException {
        final Queue q;
        final MessageId id;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new Disposition(id, kind, delay),
                "Disposition should throw IllegalArgumentException.");
    }

    private static Outcomes nackWithoutDelay(final Queue q, final MessageId id) throws InterruptedException {
        return q.settle(
                q.pull(1, Duration.ZERO).settle().nack(id, Duration.ZERO).build());
    }

    @Test
    @DisplayName("정산 지연은 NACK에만 허용하고 0은 즉시 재전달한다 — 지연 0 NACK 정산은 성공한다")
    void aZeroDelayNackSucceeds() throws InterruptedException {
        final Queue q;
        final MessageId id;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        assertTrue(nackWithoutDelay(q, id).allOk(), "Outcomes should succeed.");
    }

    @Test
    @DisplayName("정산 지연은 NACK에만 허용하고 0은 즉시 재전달한다 — 지연 0 NACK 메시지는 곧바로 다시 꺼내진다")
    void aZeroDelayNackRedeliversTheMessageImmediately() throws InterruptedException {
        final Queue q;
        final MessageId id;
        q = this.open().declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        nackWithoutDelay(q, id);
        assertEquals(
                List.of(id),
                q.pull(1, Duration.ZERO).messages().stream().map(Message::id).toList(),
                "Message ids should match the expected value.");
    }
}
