package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
abstract class SmqConformanceCapacityTest extends SmqConformanceFixture {

    private static final QueueOptions TWO = QueueOptions.defaults().maxMessages(2);

    private static List<Object> refusal(final Queue queue, final OutgoingMessage... messages) {
        final QueueFullException refused;
        refused = Assertions.assertThrows(
                QueueFullException.class, () -> queue.publish(List.of(messages)), "The queue should be full.");
        return List.of(refused.queue(), refused.limit(), queue.counts());
    }

    @Test
    @DisplayName("한도까지 발행할 수 있고 그다음 발행은 거부된다")
    void publishingPastTheLimitIsRefused() {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", TWO);
            orders.publish(msg("a"));
            orders.publish(msg("b"));
            Assertions.assertEquals(
                    List.of("orders", 2, new QueueCounts(2L, 0L, 0L)),
                    refusal(orders, msg("c")),
                    "The exception should name the queue and its limit.");
        }
    }

    @Test
    @DisplayName("한도를 넘는 배치는 하나도 저장하지 않는다")
    void aBatchThatDoesNotFitStoresNothing() {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", TWO);
            orders.publish(msg("a"));
            Assertions.assertEquals(
                    List.of("orders", 2, new QueueCounts(1L, 0L, 0L)),
                    refusal(orders, msg("b"), msg("c")),
                    "No message of the batch should be stored.");
        }
    }

    @Test
    @DisplayName("리스 중인 메시지와 지연된 메시지도 한도에 든다")
    void leasedAndDelayedMessagesCount() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", TWO);
            orders.publish(msg("a"));
            orders.pull(1, Duration.ZERO);
            orders.publish(msg("b").withDelay(Duration.ofSeconds(5L)));
            Assertions.assertEquals(
                    List.of("orders", 2, new QueueCounts(0L, 1L, 1L)),
                    refusal(orders, msg("c")),
                    "Every stored message should count.");
        }
    }

    @Test
    @DisplayName("ACK는 자리를 비운다")
    void acknowledgingMakesRoom() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", TWO);
            orders.publish(List.of(msg("a"), msg("b")));
            orders.settle(orders.pull(1, Duration.ZERO).ackAll());
            orders.publish(msg("c"));
            Assertions.assertEquals(
                    new QueueCounts(2L, 0L, 0L), orders.counts(), "The freed place should be usable at once.");
        }
    }

    @Test
    @DisplayName("한도는 다른 큐의 발행에 영향을 주지 않는다")
    void aFullQueueDoesNotAffectOtherQueues() {
        try (Smq smq = this.open(); ) {
            final Queue payments;
            smq.declare("orders", TWO).publish(List.of(msg("a"), msg("b")));
            payments = smq.declare("payments", TWO);
            payments.publish(List.of(msg("a"), msg("b")));
            Assertions.assertEquals(
                    new QueueCounts(2L, 0L, 0L), payments.counts(), "Each queue should have its own limit.");
        }
    }

    @Test
    @DisplayName("삭제하고 다시 선언한 큐는 빈 큐로 센다")
    void aRedeclaredQueueStartsEmpty() {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            smq.declare("orders", TWO).publish(List.of(msg("a"), msg("b")));
            smq.delete("orders");
            orders = smq.declare("orders", TWO);
            orders.publish(List.of(msg("c"), msg("d")));
            Assertions.assertEquals(
                    new QueueCounts(2L, 0L, 0L), orders.counts(), "Deleted messages should not take up places.");
        }
    }

    @Test
    @DisplayName("reject한 메시지는 가득 찬 dead letter 큐로도 옮겨진다")
    void rejectingIgnoresTheLimitOfTheDeadLetterQueue() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue dead;
            final Queue orders;
            final Chunk chunk;
            dead = smq.declare("dead", TWO);
            dead.publish(List.of(msg("x"), msg("y")));
            orders = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            orders.publish(msg("a"));
            chunk = orders.pull(1, Duration.ZERO);
            orders.settle(
                    chunk.settle().reject(chunk.messages().getFirst().id()).build());
            Assertions.assertEquals(
                    new QueueCounts(3L, 0L, 0L), dead.counts(), "A dead letter should never be refused.");
        }
    }

    @Test
    @DisplayName("한도를 다 쓴 메시지는 가득 찬 dead letter 큐로도 옮겨진다")
    void exhaustedMessagesIgnoreTheLimitOfTheDeadLetterQueue() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue dead;
            final Queue orders;
            final Chunk chunk;
            dead = smq.declare("dead", TWO);
            dead.publish(List.of(msg("x"), msg("y")));
            orders = smq.declare("orders", QueueOptions.defaults().maxDeliveries(1, "dead"));
            orders.publish(msg("a"));
            chunk = orders.pull(1, Duration.ZERO);
            orders.settle(chunk.settle().nack(chunk.messages().getFirst().id()).build());
            orders.pull(1, Duration.ZERO);
            Assertions.assertEquals(
                    new QueueCounts(3L, 0L, 0L), dead.counts(), "A dead letter should never be refused.");
        }
    }

    @Test
    @DisplayName("재투입은 원래 큐가 가득 차 있어도 된다")
    void redrivingIgnoresTheLimit() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue dead;
            final Queue orders;
            final Chunk rejected;
            final Chunk letters;
            dead = smq.declare("dead", QueueOptions.defaults());
            orders = smq.declare("orders", TWO.deadLetterQueue("dead"));
            orders.publish(msg("a"));
            rejected = orders.pull(1, Duration.ZERO);
            orders.settle(rejected.settle()
                    .reject(rejected.messages().getFirst().id())
                    .build());
            orders.publish(List.of(msg("b"), msg("c")));
            letters = dead.pull(1, Duration.ZERO);
            dead.settle(
                    letters.settle().redrive(letters.messages().getFirst().id()).build());
            Assertions.assertEquals(
                    new QueueCounts(3L, 0L, 0L), orders.counts(), "A redriven message should never be refused.");
        }
    }

    @Test
    @DisplayName("alter로 낮춘 한도는 메시지를 지우지 않고 다음 발행부터 적용된다")
    void loweringTheLimitKeepsMessagesAndRefusesPublishes() {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", QueueOptions.defaults());
            orders.publish(List.of(msg("a"), msg("b"), msg("c")));
            smq.alter("orders", TWO);
            Assertions.assertEquals(
                    List.of("orders", 2, new QueueCounts(3L, 0L, 0L)),
                    refusal(orders, msg("d")),
                    "A handle opened before the change should use the new limit.");
        }
    }

    @Test
    @DisplayName("alter로 한도를 없애면 다시 발행할 수 있다")
    void removingTheLimitAllowsPublishing() {
        try (Smq smq = this.open(); ) {
            final Queue orders;
            orders = smq.declare("orders", TWO);
            orders.publish(List.of(msg("a"), msg("b")));
            smq.alter("orders", QueueOptions.defaults());
            orders.publish(msg("c"));
            Assertions.assertEquals(
                    new QueueCounts(3L, 0L, 0L), orders.counts(), "The queue should no longer have a limit.");
        }
    }

    @Test
    @DisplayName("큐를 다시 열면 한도를 볼 수 있다")
    void theLimitIsPartOfTheStoredOptions() {
        try (Smq smq = this.open(); ) {
            smq.declare("orders", TWO);
            Assertions.assertEquals(
                    OptionalInt.of(2),
                    smq.queue("orders").options().maxMessages(),
                    "The declared limit should be stored.");
        }
    }
}
