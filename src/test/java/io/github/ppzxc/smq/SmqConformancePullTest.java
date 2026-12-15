package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.*;

import io.github.ppzxc.smq.testing.InvalidPull;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60L)
abstract class SmqConformancePullTest extends SmqConformanceFixture {

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Respects Maximum Count")
    void pullRespectsMaximumCount() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(2, c.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Message Ids In Order")
    void pullReturnsMessageIdsInOrder() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(
                ids.subList(0, 2),
                c.messages().stream().map(Message::id).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns First Payload")
    void pullReturnsFirstPayload() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals("a", text(c.messages().get(0)), "Text should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Delivery Count")
    void pullReturnsDeliveryCount() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(1, c.messages().get(0).deliveryCount(), "Delivery count should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Published At")
    void pullReturnsPublishedAt() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(T0, c.messages().get(0).publishedAt(), "Published at should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Queue Name")
    void pullReturnsQueueName() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals("q", c.queue(), "Queue should match the expected value.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Returns Chunk")
    void emptyPullReturnsChunk() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertNotNull(c, "Chunk should be present.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Returns No Messages")
    void emptyPullReturnsNoMessages() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertTrue(c.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Settlement Has No Outcomes")
    void emptyPullSettlementHasNoOutcomes() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertTrue(q.settle(c.ackAll()).byMessage().isEmpty(), "By message should be empty.");
    }

    @ParameterizedTest
    @EnumSource(InvalidPull.class)
    @DisplayName("꺼내기의 잘못된 인자는 거부한다")
    void invalidPullArgumentsAreRejected(final InvalidPull invalid) {
        final Queue q;
        final Executable call;
        try (Smq smq = this.open(); ) {
            q = smq.declare("q", QueueOptions.defaults());
            call = switch (invalid) {
                case ZERO_COUNT -> () -> q.pull(0, Duration.ZERO);
                case NEGATIVE_COUNT -> () -> q.pull(-1, Duration.ZERO);
                case NEGATIVE_WAIT -> () -> q.pull(1, Duration.ofSeconds(-1L));
                case ZERO_LEASE -> () -> q.pull(1, Duration.ZERO, Duration.ZERO);
                case NEGATIVE_LEASE -> () -> smq.queue("q").pull(1, Duration.ZERO, Duration.ofSeconds(-1L));
            };
            assertThrows(IllegalArgumentException.class, call, "An invalid pull argument should be rejected.");
        }
    }

    @Test
    @DisplayName("wait가 지나면 빈 청크이고 시계가 멈춰 있어도 돌아온다 — wait Returns No Messages")
    void waitReturnsNoMessages() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        System.nanoTime();
        c = q.pull(1, Duration.ofMillis(50L));
        assertTrue(c.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("wait가 지나면 빈 청크이고 시계가 멈춰 있어도 돌아온다 — empty Wait Has No Lease Deadline")
    void emptyWaitHasNoLeaseDeadline() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        System.nanoTime();
        c = q.pull(1, Duration.ofMillis(50L));
        assertNull(c.leaseDeadline(), "Lease deadline should be null.");
    }

    @Test
    @DisplayName("wait가 지나면 빈 청크이고 시계가 멈춰 있어도 돌아온다 — empty Wait Finishes Within Timeout")
    void emptyWaitFinishesWithinTimeout() throws InterruptedException {
        final Queue q;
        final long start;
        q = this.open().declare("q", QueueOptions.defaults());
        start = System.nanoTime();
        q.pull(1, Duration.ofMillis(50L));
        assertTrue(
                Duration.ofNanos(System.nanoTime() - start).toMillis() < 2000L, "To millis should be less than 2000.");
    }

    @Test
    @DisplayName("빈 청크의 리스 기한과 빈 청크 연장의 기한은 null이다 — empty Chunk Has No Messages")
    void emptyChunkHasNoMessages() throws InterruptedException {
        final Queue q;
        final Chunk empty;
        q = this.open().declare("q", QueueOptions.defaults());
        empty = q.pull(1, Duration.ZERO);
        assertTrue(empty.isEmpty(), "Empty should be empty.");
    }

    @Test
    @DisplayName("빈 청크의 리스 기한과 빈 청크 연장의 기한은 null이다 — empty Chunk Has No Lease Deadline")
    void emptyChunkHasNoLeaseDeadline() throws InterruptedException {
        final Queue q;
        final Chunk empty;
        q = this.open().declare("q", QueueOptions.defaults());
        empty = q.pull(1, Duration.ZERO);
        assertNull(empty.leaseDeadline(), "Lease deadline should be null.");
    }

    @Test
    @DisplayName("리스 기한은 주입한 시계와 리스 시간으로 계산된다")
    void defaultLeaseDeadlineUsesInjectedClock() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(45L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        assertEquals(
                T0.plusSeconds(45L),
                q.pull(1, Duration.ZERO).leaseDeadline(),
                "Lease deadline should match the expected value.");
    }

    @Test
    @DisplayName("지정한 리스 기한은 주입한 시계와 리스 시간으로 계산된다")
    void explicitLeaseDeadlineUsesInjectedClock() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(45L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        q.pull(1, Duration.ZERO);
        q.publish(msg("b"));
        assertEquals(
                T0.plusSeconds(7L),
                q.pull(1, Duration.ZERO, Duration.ofSeconds(7L)).leaseDeadline(),
                "Lease deadline should match the expected value.");
    }

    @Test
    @DisplayName("기본 리스 시간은 30초")
    void theDefaultLeaseTimeIs30Seconds() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        assertEquals(
                T0.plusSeconds(30L),
                q.pull(1, Duration.ZERO).leaseDeadline(),
                "Lease deadline should match the expected value.");
    }
}
