package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.*;

import io.github.ppzxc.smq.testing.InvalidPull;
import java.nio.charset.StandardCharsets;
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

    static OutgoingMessage msg(final String s) {
        return OutgoingMessage.of(s.getBytes(StandardCharsets.UTF_8));
    }

    static String text(final Message m) {
        return new String(m.payload(), StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Respects Maximum Count")
    void pullRespectsMaximumCount() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(2, c.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Message Ids In Order")
    void pullReturnsMessageIdsInOrder() throws Exception {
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
    void pullReturnsFirstPayload() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals("a", text(c.messages().get(0)), "Text should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Delivery Count")
    void pullReturnsDeliveryCount() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(1, c.messages().get(0).deliveryCount(), "Delivery count should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Published At")
    void pullReturnsPublishedAt() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals(T0, c.messages().get(0).publishedAt(), "Published at should match the expected value.");
    }

    @Test
    @DisplayName("pull은 id 순서로 최대 max개를 돌려주고 메타데이터를 담는다 — pull Returns Queue Name")
    void pullReturnsQueueName() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(2, Duration.ZERO);
        assertEquals("q", c.queue(), "Queue should match the expected value.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Returns Chunk")
    void emptyPullReturnsChunk() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertNotNull(c, "Chunk should be present.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Returns No Messages")
    void emptyPullReturnsNoMessages() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open().declare("q", QueueOptions.defaults());
        c = q.pull(10, Duration.ZERO);
        assertTrue(c.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("메시지가 없으면 null이나 예외가 아니라 빈 청크 — empty Pull Settlement Has No Outcomes")
    void emptyPullSettlementHasNoOutcomes() throws Exception {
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
        final Smq smq;
        final Queue q;
        final Executable call;
        smq = this.open();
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
