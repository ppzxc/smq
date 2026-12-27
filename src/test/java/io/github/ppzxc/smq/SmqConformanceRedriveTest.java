package io.github.ppzxc.smq;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
abstract class SmqConformanceRedriveTest extends SmqConformanceFixture {

    private static final Duration LEASE = Duration.ofSeconds(10L);

    private record Redriven(
            boolean newId, String text, Map<String, String> headers, int deliveryCount, Instant publishedAt) {}

    private Smq withDeadLetters(final OutgoingMessage... messages) throws InterruptedException {
        final Smq smq;
        smq = this.open(LEASE);
        smq.declare("dead", QueueOptions.defaults());
        rejectAll(smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "dead")), messages);
        return smq;
    }

    private static void rejectAll(final Queue orders, final OutgoingMessage... messages) throws InterruptedException {
        final Chunk chunk;
        final Settlement.Builder settlement;
        orders.publish(List.of(messages));
        chunk = orders.pull(messages.length, Duration.ZERO);
        settlement = chunk.settle();
        chunk.messages().forEach(message -> settlement.reject(message.id()));
        orders.settle(settlement.build());
    }

    private static Outcomes redriveAll(final Queue dead, final Chunk chunk) {
        final Settlement.Builder settlement;
        settlement = chunk.settle();
        chunk.messages().forEach(message -> settlement.redrive(message.id()));
        return dead.settle(settlement.build());
    }

    @Test
    @DisplayName("재투입한 메시지는 원래 큐에 새 메시지로 들어가고 smq 헤더만 잃는다")
    void aRedrivenMessageIsANewMessageInItsOriginalQueue() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a").withHeaders(Map.of("kind", "order"))); ) {
            final Queue dead;
            final Chunk chunk;
            final Message redriven;
            dead = smq.queue("dead");
            chunk = dead.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            redriveAll(dead, chunk);
            redriven = smq.queue("orders").pull(1, Duration.ZERO).messages().getFirst();
            Assertions.assertEquals(
                    new Redriven(true, "a", Map.of("kind", "order"), 1, T0.plusSeconds(5L)),
                    new Redriven(
                            redriven.id().compareTo(chunk.messages().getFirst().id()) > 0,
                            text(redriven),
                            redriven.headers(),
                            redriven.deliveryCount(),
                            redriven.publishedAt()),
                    "Only the payload and the caller's headers should survive.");
        }
    }

    @Test
    @DisplayName("재투입은 OK이고 메시지를 dead letter 큐에서 지운다")
    void redrivingRemovesTheMessageFromTheDeadLetterQueue() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a"), msg("b")); ) {
            final Queue dead;
            final Outcomes outcomes;
            dead = smq.queue("dead");
            outcomes = redriveAll(dead, dead.pull(2, Duration.ZERO));
            Assertions.assertEquals(
                    List.of(true, new QueueCounts(0L, 0L, 0L), new QueueCounts(2L, 0L, 0L)),
                    List.of(outcomes.allOk(), dead.counts(), smq.queue("orders").counts()),
                    "Each message should be in the original queue only.");
        }
    }

    @Test
    @DisplayName("재투입은 다른 처리 결과와 한 정산에 담을 수 있다")
    void redriveCanShareASettlementWithOtherDispositions() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a"), msg("b"), msg("c")); ) {
            final Queue dead;
            final Chunk chunk;
            final List<Message> messages;
            dead = smq.queue("dead");
            chunk = dead.pull(3, Duration.ZERO);
            messages = chunk.messages();
            dead.settle(chunk.settle()
                    .ack(messages.get(0).id())
                    .redrive(messages.get(1).id())
                    .nack(messages.get(2).id())
                    .build());
            Assertions.assertEquals(
                    List.of(new QueueCounts(1L, 0L, 0L), new QueueCounts(1L, 0L, 0L)),
                    List.of(dead.counts(), smq.queue("orders").counts()),
                    "One message should be acknowledged, one redriven and one returned.");
        }
    }

    @Test
    @DisplayName("재투입한 메시지는 최대 전달 횟수를 처음부터 다시 센다")
    void aRedrivenMessageGetsAllItsDeliveriesAgain() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a")); ) {
            final Queue dead;
            final Queue orders;
            final Map<String, String> headers;
            dead = smq.queue("dead");
            orders = smq.queue("orders");
            redriveAll(dead, dead.pull(1, Duration.ZERO));
            for (int delivery = 0; delivery < 3; delivery++) {
                orders.settle(orders.pull(1, Duration.ZERO).nackAll(Duration.ZERO));
            }
            CallResults.evaluate(orders.pull(1, Duration.ZERO));
            headers = dead.pull(1, Duration.ZERO).messages().getFirst().headers();
            Assertions.assertEquals(
                    List.of("orders", "3", "max-deliveries"),
                    List.of(
                            String.valueOf(headers.get("smq-original-queue")),
                            String.valueOf(headers.get("smq-last-delivery-count")),
                            String.valueOf(headers.get("smq-reason"))),
                    "The message should be a dead letter again only after three deliveries.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "#1"})
    @DisplayName("원래 큐를 알 수 없는 메시지의 재투입은 거부한다")
    void aMessageWithoutAValidOriginalQueueCannotBeRedriven(final String originalQueue) throws InterruptedException {
        try (Smq smq = this.open(LEASE); ) {
            final Settlement.Builder settlement;
            final MessageId id;
            final Queue queue;
            queue = smq.declare("orders", QueueOptions.defaults());
            id = queue.publish(msg("a").withHeaders(
                            originalQueue.isEmpty() ? Map.of() : Map.of("smq-original-queue", originalQueue)));
            settlement = queue.pull(1, Duration.ZERO).settle();
            Assertions.assertThrows(
                    IllegalArgumentException.class, () -> settlement.redrive(id), "There is no queue to redrive to.");
        }
    }

    @Test
    @DisplayName("재투입을 거부한 메시지는 같은 빌더로 다르게 정산할 수 있다")
    void aRefusedRedriveLeavesNoDisposition() throws InterruptedException {
        try (Smq smq = this.open(LEASE); ) {
            final Settlement.Builder settlement;
            final MessageId id;
            final Queue queue;
            queue = smq.declare("orders", QueueOptions.defaults());
            id = queue.publish(msg("a"));
            settlement = queue.pull(1, Duration.ZERO).settle();
            CallResults.evaluate(CallResults.captureThrowable(() -> settlement.redrive(id)));
            Assertions.assertTrue(
                    queue.settle(settlement.ack(id).build()).allOk(), "The message should still be free to settle.");
        }
    }

    @Test
    @DisplayName("원래 큐가 없으면 QueueNotFoundException이고 정산 전체가 반영되지 않는다")
    void aMissingOriginalQueueUndoesTheWholeSettlement() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a"), msg("b")); ) {
            final Queue dead;
            final Chunk chunk;
            final Settlement settlement;
            final Throwable failure;
            dead = smq.queue("dead");
            chunk = dead.pull(2, Duration.ZERO);
            smq.delete("orders");
            settlement = chunk.settle()
                    .ack(chunk.messages().get(0).id())
                    .redrive(chunk.messages().get(1).id())
                    .build();
            failure = CallResults.captureThrowable(() -> dead.settle(settlement));
            Assertions.assertEquals(
                    List.of(QueueNotFoundException.class, "queue not found: orders", true),
                    List.of(
                            failure.getClass(),
                            String.valueOf(failure.getMessage()),
                            dead.settle(chunk.ackAll()).allOk()),
                    "The settlement should fail and both messages should still be leased.");
        }
    }

    @Test
    @DisplayName("이미 정산한 메시지의 재투입은 원래 큐가 없어도 STALE이다")
    void redrivingASettledMessageIsStale() throws InterruptedException {
        try (Smq smq = this.withDeadLetters(msg("a")); ) {
            final Queue dead;
            final Chunk chunk;
            dead = smq.queue("dead");
            chunk = dead.pull(1, Duration.ZERO);
            redriveAll(dead, chunk);
            smq.delete("orders");
            Assertions.assertEquals(
                    List.of(Outcome.STALE),
                    List.copyOf(redriveAll(dead, chunk).byMessage().values()),
                    "The lease should be used up.");
        }
    }
}
