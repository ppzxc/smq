package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.TypeCasts.requireType;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Dead Letter Queue Tests")
abstract class SmqConformanceDeadLetterTest extends SmqConformanceFixture {

    private static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }

    private static void evaluate(@Nullable final Object ignored) {}

    private static void evaluatePmdArgument(@Nullable final Object ignored) {}

    @Test
    @DisplayName("dead letter 큐 없이 최대 전달 횟수를 지정할 수 없다")
    void maxDeliveriesRequiresDeadLetterQueue() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new QueueOptions(OptionalInt.of(3), Optional.empty(), false),
                "A delivery limit should require a dead letter queue.");
    }

    @Test
    @DisplayName("최대 전달 횟수는 양수여야 한다")
    void maxDeliveriesMustBePositive() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Assertions.assertNotNull(
                        QueueOptions.defaults().maxDeliveries(0, "dead"), "The delivery limit should be positive."),
                "The delivery limit should be positive.");
    }

    @Test
    @DisplayName("기본 최대 전달 횟수는 무제한이다")
    void defaultMaxDeliveriesIsUnlimited() {
        Assertions.assertTrue(
                QueueOptions.defaults().maxDeliveries().isEmpty(), "The default delivery limit should be absent.");
    }

    @Test
    @DisplayName("dead letter 큐를 지정해도 최대 전달 횟수는 기본적으로 무제한이다")
    void deadLetterQueueDoesNotSetDeliveryLimit() {
        Assertions.assertTrue(
                QueueOptions.defaults().deadLetterQueue("dead").maxDeliveries().isEmpty(),
                "A dead letter queue should not set a delivery limit.");
    }

    @Test
    @DisplayName("최대 전달 횟수를 지정하지 않은 큐는 무제한이다")
    void declaredDeadLetterQueueHasUnlimitedDeliveriesByDefault() {
        final Queue q;
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            Assertions.assertTrue(
                    q.options().maxDeliveries().isEmpty(), "The declared queue should have no delivery limit.");
        }
    }

    @Test
    @DisplayName("최대 전달 횟수를 지정하지 않아도 dead letter 큐는 저장된다")
    void declaredQueueRetainsDeadLetterWithoutDeliveryLimit() {
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            Assertions.assertEquals(
                    Optional.of("dead"),
                    smq.queue("orders").options().deadLetterQueue(),
                    "The declared queue should retain its dead letter queue.");
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 1")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationError() {
        final QueueNotFoundException e;
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue5, "Declare should throw IllegalArgumentException.");
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 2")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck2() {
        final QueueNotFoundException e;
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue4, "Declare should throw IllegalArgumentException.");
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 3")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck3() {
        final QueueNotFoundException e;
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
            final var assertionValue2Argument2 = e.queue();
            Assertions.assertEquals("missing", assertionValue2Argument2, "Queue should match the expected value.");
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 4")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck4() {
        final QueueNotFoundException e;
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue1, "Queue should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 5")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck5() {
        final QueueNotFoundException e;
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
            final var assertionValue2Argument2 = e.queue();
            Assertions.assertEquals("missing", assertionValue2Argument2, "Queue should match the expected value.");
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue1, "Queue should throw QueueNotFoundException.");
        }
    }

    private Smq deadLetterReferenceScenario() {
        final Smq smq;
        smq = this.open();
        smq.declare("dead", QueueOptions.defaults());
        smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "dead"));
        return smq;
    }

    private QueueInUseException deleteReferencedDeadQueue(final Smq smq) {
        try {
            smq.delete("dead");
        } catch (QueueInUseException e) {
            return e;
        }
        throw new AssertionError("A referenced dead letter queue should not be deleted.");
    }

    @Test
    @DisplayName("참조 중인 dead letter 큐 삭제는 거부한다")
    void referencedDeadLetterQueueCannotBeDeleted() {
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
            Assertions.assertThrows(
                    QueueInUseException.class,
                    () -> smq.delete("dead"),
                    "A referenced dead letter queue should not be deleted.");
        }
    }

    @Test
    @DisplayName("QueueInUseException은 SmqException이다")
    void queueInUseExceptionExtendsSmqException() {
        Assertions.assertInstanceOf(
                SmqException.class,
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario()),
                "QueueInUseException should be an SmqException.");
    }

    @Test
    @DisplayName("QueueInUseException은 참조된 큐 이름을 담는다")
    void queueInUseExceptionNamesReferencedQueue() {
        Assertions.assertEquals(
                "dead",
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario())
                        .queue(),
                "The exception should identify the referenced queue.");
    }

    @Test
    @DisplayName("QueueInUseException은 참조하는 큐 이름을 담는다")
    void queueInUseExceptionNamesReferencingQueue() {
        Assertions.assertEquals(
                "orders",
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario())
                        .referencedBy(),
                "The exception should identify the referencing queue.");
    }

    @Test
    @DisplayName("참조된 dead letter 큐는 삭제 거부 뒤에도 존재한다")
    void referencedDeadLetterQueueRemainsAfterRejectedDeletion() {
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
            this.deleteReferencedDeadQueue(smq);
            Assertions.assertEquals("dead", smq.queue("dead").name(), "The referenced queue should remain.");
        }
    }

    @Test
    @DisplayName("참조 큐를 지운 뒤 dead letter 큐도 삭제할 수 있다")
    void deadLetterQueueCanBeDeletedAfterRemovingReference() {
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
            smq.delete("orders");
            Assertions.assertTrue(smq.delete("dead"), "The unreferenced queue should be deleted.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"b", "c"})
    @DisplayName("dead letter 큐 연쇄에서 참조 중인 큐는 지울 수 없다")
    void referencedDeadLetterQueueCannotBeDeleted(final String name) {
        try (Smq smq = this.open(); ) {
            smq.declare("c", QueueOptions.defaults());
            smq.declare("b", QueueOptions.defaults().deadLetterQueue("c"));
            smq.declare("a", QueueOptions.defaults().deadLetterQueue("b"));
            Assertions.assertThrows(
                    QueueInUseException.class, () -> smq.delete(name), "A referenced queue should not be deleted.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "b", "c"})
    @DisplayName("dead letter 큐 연쇄에서 참조를 제거한 큐는 지울 수 있다")
    void unreferencedDeadLetterQueueCanBeDeleted(final String name) {
        try (Smq smq = this.open(); ) {
            smq.declare("c", QueueOptions.defaults());
            smq.declare("b", QueueOptions.defaults().deadLetterQueue("c"));
            smq.declare("a", QueueOptions.defaults().deadLetterQueue("b"));
            if (!name.equals("a")) {
                smq.delete("a");
            }
            if (name.equals("c")) {
                smq.delete("b");
            }
            Assertions.assertTrue(smq.delete(name), "An unreferenced queue should be deleted.");
        }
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
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 1")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck1()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final int assertionValue1Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            assertionValue1Argument2 = c.messages().getFirst().deliveryCount();
            Assertions.assertEquals(2, assertionValue1Argument2, "Delivery count should match the expected value.");
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 2")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck2()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final boolean assertionValue2Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            assertionValue2Argument1 = q.settle(c.settle().reject(id).build()).allOk();
            Assertions.assertTrue(assertionValue2Argument1, "Outcomes should succeed.");
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 3")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck3()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            assertionValue3Argument1 = new QueueCounts(0L, 0L, 0L);
            assertionValue3Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 4")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck4()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            assertionValue4Argument1 = new QueueCounts(1L, 0L, 0L);
            assertionValue4Argument2 = dead.counts();
            Assertions.assertEquals(
                    assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 5")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck5()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Message moved;
        final String assertionValue5Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue5Argument2 = text(moved);
            Assertions.assertEquals("poison", assertionValue5Argument2, "Text should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 6")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck6()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Message moved;
        final String assertionValue6Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue6Argument2 = moved.headers().get("trace");
            Assertions.assertEquals("t-1", assertionValue6Argument2, "Headers should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 7")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck7()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Message moved;
        final String assertionValue7Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue7Argument2 = moved.headers().get("smq-original-queue");
            Assertions.assertEquals("orders", assertionValue7Argument2, "Headers should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected"));
        }
    }

    @Test
    @DisplayName("reject한 메시지는 dead letter 큐로 옮겨지고 payload와 헤더를 유지하며 smq 헤더를 갖는다 — check 8")
    void rejectedMessagesAreMovedToTheDeadLetterQueueRetainTheirPayloadAndHeaderAndHaveAnSMQHeaderCheck8()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Message moved;
        final Map<String, String> assertionValue8Argument1;
        final Map<String, String> assertionValue8Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("orders.dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders.dead"));
            id = q.publish(msg("poison").withHeaders(Map.of("trace", "t-1")));
            q.settle(q.pull(1, Duration.ZERO).settle().nack(id).build());
            c = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(5L));
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue8Argument1 = Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "orders",
                    "smq-original-message-id",
                    String.valueOf(id.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(5L).toString(),
                    "smq-reason",
                    "rejected");
            assertionValue8Argument2 = moved.headers();
            Assertions.assertEquals(
                    assertionValue8Argument1, assertionValue8Argument2, "Headers should match the expected value.");
        }
    }

    @Test
    @DisplayName("reject한 메시지의 이전 리스로 다시 정산하면 STALE이다 — check 1")
    void ifARejectedMessageIsSettledAgainWithItsPreviousLeaseItBecomesSTALECheck1() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        final boolean assertionValue1Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            c = q.pull(1, Duration.ZERO);
            assertionValue1Argument1 = q.settle(c.settle().reject(id).build()).allOk();
            Assertions.assertTrue(assertionValue1Argument1, "Outcomes should succeed.");
            evaluate(q.settle(c.settle().reject(id).build()).byMessage().get(id));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(smq.queue("dead").counts());
        }
    }

    @Test
    @DisplayName("reject한 메시지의 이전 리스로 다시 정산하면 STALE이다 — check 2")
    void ifARejectedMessageIsSettledAgainWithItsPreviousLeaseItBecomesSTALECheck2() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        final Outcome assertionValue2Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            c = q.pull(1, Duration.ZERO);
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            assertionValue2Argument2 =
                    q.settle(c.settle().reject(id).build()).byMessage().get(id);
            Assertions.assertEquals(
                    Outcome.STALE, assertionValue2Argument2, "By message should match the expected value.");
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(smq.queue("dead").counts());
        }
    }

    @Test
    @DisplayName("reject한 메시지의 이전 리스로 다시 정산하면 STALE이다 — check 3")
    void ifARejectedMessageIsSettledAgainWithItsPreviousLeaseItBecomesSTALECheck3() throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk c;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            c = q.pull(1, Duration.ZERO);
            evaluate(q.settle(c.settle().reject(id).build()).allOk());
            evaluate(q.settle(c.settle().reject(id).build()).byMessage().get(id));
            assertionValue3Argument1 = new QueueCounts(1L, 0L, 0L);
            assertionValue3Argument2 = smq.queue("dead").counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지의 reject는 STALE이고 dead letter 큐에 아무것도 넣지 않는다 — check 1")
    void
            theRejectOfAMessageThatHasBeenRetrievedAgainByAnotherConsumerIsSTALEAndNothingIsPlacedInTheDeadLetterQueueCheck1()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final List<MessageId> assertionValue1Argument1;
        final List<MessageId> assertionValue1Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            evaluate(smq.declare("dead", QueueOptions.defaults()));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            slow = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(10L));
            fast = q.pull(1, Duration.ZERO);
            assertionValue1Argument1 = List.of(id);
            assertionValue1Argument2 =
                    q.settle(slow.settle().reject(id).build()).stale();
            Assertions.assertEquals(
                    assertionValue1Argument1, assertionValue1Argument2, "Stale should match the expected value.");
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.settle(fast.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지의 reject는 STALE이고 dead letter 큐에 아무것도 넣지 않는다 — check 2")
    void
            theRejectOfAMessageThatHasBeenRetrievedAgainByAnotherConsumerIsSTALEAndNothingIsPlacedInTheDeadLetterQueueCheck2()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            slow = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(10L));
            fast = q.pull(1, Duration.ZERO);
            evaluate(q.settle(slow.settle().reject(id).build()).stale());
            assertionValue2Argument1 = new QueueCounts(0L, 0L, 0L);
            assertionValue2Argument2 = dead.counts();
            Assertions.assertEquals(
                    assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(q.settle(fast.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지의 reject는 STALE이고 dead letter 큐에 아무것도 넣지 않는다 — check 3")
    void
            theRejectOfAMessageThatHasBeenRetrievedAgainByAnotherConsumerIsSTALEAndNothingIsPlacedInTheDeadLetterQueueCheck3()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            evaluate(smq.declare("dead", QueueOptions.defaults()));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            slow = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(10L));
            fast = q.pull(1, Duration.ZERO);
            evaluate(q.settle(slow.settle().reject(id).build()).stale());
            evaluate(new QueueCounts(0L, 0L, 0L));
            assertionValue3Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue3Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
            evaluate(q.settle(fast.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("다른 컨슈머가 다시 꺼간 메시지의 reject는 STALE이고 dead letter 큐에 아무것도 넣지 않는다 — check 4")
    void
            theRejectOfAMessageThatHasBeenRetrievedAgainByAnotherConsumerIsSTALEAndNothingIsPlacedInTheDeadLetterQueueCheck4()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final boolean assertionValue4Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            evaluate(smq.declare("dead", QueueOptions.defaults()));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a"));
            slow = q.pull(1, Duration.ZERO);
            this.clock.advance(Duration.ofSeconds(10L));
            fast = q.pull(1, Duration.ZERO);
            evaluate(q.settle(slow.settle().reject(id).build()).stale());
            evaluate(new QueueCounts(0L, 0L, 0L));
            evaluate(new QueueCounts(0L, 1L, 0L));
            assertionValue4Argument1 = q.settle(fast.ackAll()).allOk();
            Assertions.assertTrue(assertionValue4Argument1, "Outcomes should succeed.");
        }
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서 reject하면 NoDeadLetterQueueException이고 섞인 정산 전체가 반영되지 않는다 — check 1")
    void
            ifYouRejectInAQueueWithoutADeadLetterQueueANoDeadLetterQueueExceptionIsThrownAndTheEntireMixedSettlementIsNotReflectedCheck1()
                    throws InterruptedException {
        final Queue q;
        final MessageId a;
        final MessageId b;
        final Chunk c;
        final Throwable assertionValue1Argument2;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        a = q.publish(msg("a"));
        b = q.publish(msg("b"));
        c = q.pull(2, Duration.ZERO);
        assertionValue1Argument2 =
                captureThrowable(() -> q.settle(c.settle().ack(a).reject(b).build()));
        Assertions.assertInstanceOf(
                NoDeadLetterQueueException.class,
                assertionValue1Argument2,
                "Settle should throw NoDeadLetterQueueException.");
        evaluate(new QueueCounts(0L, 2L, 0L));
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서 reject하면 NoDeadLetterQueueException이고 섞인 정산 전체가 반영되지 않는다 — check 2")
    void
            ifYouRejectInAQueueWithoutADeadLetterQueueANoDeadLetterQueueExceptionIsThrownAndTheEntireMixedSettlementIsNotReflectedCheck2()
                    throws InterruptedException {
        final Queue q;
        final MessageId a;
        final MessageId b;
        final Chunk c;
        final NoDeadLetterQueueException e;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        a = q.publish(msg("a"));
        b = q.publish(msg("b"));
        c = q.pull(2, Duration.ZERO);
        e = Assertions.assertThrows(
                NoDeadLetterQueueException.class,
                () -> q.settle(c.settle().ack(a).reject(b).build()),
                "Settle should throw NoDeadLetterQueueException.");
        evaluate(e.queue());
        assertionValue2Argument1 = new QueueCounts(0L, 2L, 0L);
        assertionValue2Argument2 = q.counts();
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서 reject하면 NoDeadLetterQueueException이고 섞인 정산 전체가 반영되지 않는다 — check 3")
    void
            ifYouRejectInAQueueWithoutADeadLetterQueueANoDeadLetterQueueExceptionIsThrownAndTheEntireMixedSettlementIsNotReflectedCheck3()
                    throws InterruptedException {
        final Queue q;
        final MessageId a;
        final MessageId b;
        final Chunk c;
        final NoDeadLetterQueueException e;
        final String assertionValue3Argument2;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        a = q.publish(msg("a"));
        b = q.publish(msg("b"));
        c = q.pull(2, Duration.ZERO);
        e = Assertions.assertThrows(
                NoDeadLetterQueueException.class,
                () -> q.settle(c.settle().ack(a).reject(b).build()),
                "Settle should throw NoDeadLetterQueueException.");
        assertionValue3Argument2 = e.queue();
        Assertions.assertEquals("q", assertionValue3Argument2, "Queue should match the expected value.");
        evaluate(new QueueCounts(0L, 2L, 0L));
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서 reject하면 NoDeadLetterQueueException이고 섞인 정산 전체가 반영되지 않는다 — check 4")
    void
            ifYouRejectInAQueueWithoutADeadLetterQueueANoDeadLetterQueueExceptionIsThrownAndTheEntireMixedSettlementIsNotReflectedCheck4()
                    throws InterruptedException {
        final Queue q;
        final MessageId a;
        final MessageId b;
        final Chunk c;
        final NoDeadLetterQueueException e;
        final boolean assertionValue4Argument1;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        a = q.publish(msg("a"));
        b = q.publish(msg("b"));
        c = q.pull(2, Duration.ZERO);
        e = Assertions.assertThrows(
                NoDeadLetterQueueException.class,
                () -> q.settle(c.settle().ack(a).reject(b).build()),
                "Settle should throw NoDeadLetterQueueException.");
        evaluate(e.queue());
        evaluate(new QueueCounts(0L, 2L, 0L));
        assertionValue4Argument1 = q.settle(c.ackAll()).allOk();
        Assertions.assertTrue(assertionValue4Argument1, "Outcomes should succeed.");
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서 reject하면 NoDeadLetterQueueException이고 섞인 정산 전체가 반영되지 않는다 — check 5")
    void
            ifYouRejectInAQueueWithoutADeadLetterQueueANoDeadLetterQueueExceptionIsThrownAndTheEntireMixedSettlementIsNotReflectedCheck5()
                    throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk c;
        final NoDeadLetterQueueException e;
        final Chunk again;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        c = q.pull(3, Duration.ZERO);
        e = Assertions.assertThrows(
                NoDeadLetterQueueException.class,
                () -> q.settle(c.settle()
                        .ack(ids.get(0))
                        .nack(ids.get(1))
                        .reject(ids.get(2))
                        .build()),
                "Settle should throw NoDeadLetterQueueException.");
        evaluate(e.queue());
        evaluate(new QueueCounts(0L, 3L, 0L));
        evaluate(q.counts());
        this.clock.advance(Duration.ofSeconds(10L));
        again = q.pull(10, Duration.ZERO);
        evaluate(again.messages().stream().map(Message::id).toList());
        final boolean assertionValue1Argument1 = again.messages().stream().allMatch(m -> m.deliveryCount() == 2);
        Assertions.assertTrue(assertionValue1Argument1, "All redelivered messages should have two deliveries.");
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서도 다른 컨슈머가 다시 꺼간 메시지의 reject는 예외가 아니라 STALE이다 — check 1")
    void
            evenInAQueueWithoutADeadLetterQueueTheRejectOfAMessageThatAnotherConsumerHasRetrievedAgainIsNotAnExceptionButSTALECheck1()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final List<MessageId> assertionValue1Argument1;
        final List<MessageId> assertionValue1Argument2;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        slow = q.pull(1, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        fast = q.pull(1, Duration.ZERO);
        assertionValue1Argument1 = List.of(id);
        assertionValue1Argument2 = q.settle(slow.settle().reject(id).build()).stale();
        Assertions.assertEquals(
                assertionValue1Argument1, assertionValue1Argument2, "Stale should match the expected value.");
        evaluate(new QueueCounts(0L, 1L, 0L));
        evaluate(q.settle(fast.ackAll()).allOk());
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서도 다른 컨슈머가 다시 꺼간 메시지의 reject는 예외가 아니라 STALE이다 — check 2")
    void
            evenInAQueueWithoutADeadLetterQueueTheRejectOfAMessageThatAnotherConsumerHasRetrievedAgainIsNotAnExceptionButSTALECheck2()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        slow = q.pull(1, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        fast = q.pull(1, Duration.ZERO);
        evaluate(q.settle(slow.settle().reject(id).build()).stale());
        assertionValue2Argument1 = new QueueCounts(0L, 1L, 0L);
        assertionValue2Argument2 = q.counts();
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
        evaluate(q.settle(fast.ackAll()).allOk());
    }

    @Test
    @DisplayName("dead letter 큐가 없는 큐에서도 다른 컨슈머가 다시 꺼간 메시지의 reject는 예외가 아니라 STALE이다 — check 3")
    void
            evenInAQueueWithoutADeadLetterQueueTheRejectOfAMessageThatAnotherConsumerHasRetrievedAgainIsNotAnExceptionButSTALECheck3()
                    throws InterruptedException {
        final Queue q;
        final MessageId id;
        final Chunk slow;
        final Chunk fast;
        final boolean assertionValue3Argument1;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        id = q.publish(msg("a"));
        slow = q.pull(1, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        fast = q.pull(1, Duration.ZERO);
        evaluate(q.settle(slow.settle().reject(id).build()).stale());
        evaluate(new QueueCounts(0L, 1L, 0L));
        assertionValue3Argument1 = q.settle(fast.ackAll()).allOk();
        Assertions.assertTrue(assertionValue3Argument1, "Outcomes should succeed.");
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 1")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck1()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final boolean assertionValue1Argument1;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            assertionValue1Argument1 = q.settle(
                            q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk();
            Assertions.assertTrue(assertionValue1Argument1, "Outcomes should succeed.");
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 2")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck2()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final String assertionValue2Argument2;
        final Chunk lastChunk;
        final Message end;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            assertionValue2Argument2 = m.headers().get("smq-original-queue");
            Assertions.assertEquals("q", assertionValue2Argument2, "Headers should match the expected value.");
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 3")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck3()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final boolean assertionValue3Argument1;
        final Chunk lastChunk;
        final Message end;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            assertionValue3Argument1 =
                    middle.settle(inMiddle.settle().reject(m.id()).build()).allOk();
            Assertions.assertTrue(assertionValue3Argument1, "Outcomes should succeed.");
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 4")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck4()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final String assertionValue4Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            assertionValue4Argument2 = text(end);
            Assertions.assertEquals("a", assertionValue4Argument2, "Text should match the expected value.");
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 5")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck5()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final String assertionValue5Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            assertionValue5Argument2 = end.headers().get("smq-original-queue");
            Assertions.assertEquals("middle", assertionValue5Argument2, "Headers should match the expected value.");
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 6")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck6()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final String assertionValue6Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            assertionValue6Argument2 = end.headers().get("smq-original-message-id");
            Assertions.assertEquals(
                    String.valueOf(m.id().value()),
                    assertionValue6Argument2,
                    "Headers should match the expected value.");
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 7")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck7()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final Throwable assertionValue7Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            assertionValue7Argument2 = captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build()));
            Assertions.assertInstanceOf(
                    NoDeadLetterQueueException.class,
                    assertionValue7Argument2,
                    "Settle should throw NoDeadLetterQueueException.");
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 8")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck8()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final NoDeadLetterQueueException e;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            e = Assertions.assertThrows(
                    NoDeadLetterQueueException.class,
                    () -> last.settle(lastChunk.settle().reject(end.id()).build()),
                    "Settle should throw NoDeadLetterQueueException.");
            final var assertionValue8Argument2 = e.queue();
            Assertions.assertEquals("last", assertionValue8Argument2, "Queue should match the expected value.");
            evaluate(last.settle(lastChunk.ackAll()).allOk());
        }
    }

    @Test
    @DisplayName("dead letter 큐는 평범한 큐라 꺼내고 정산하고 연쇄로 dead letter를 둘 수 있다 — check 9")
    void sinceTheDeadLetterQueueIsAnOrdinaryQueueYouCanRetrieveMessagesSettleThemAndPlaceDeadLettersInAChainCheck9()
            throws InterruptedException {
        final Queue last;
        final Queue middle;
        final Queue q;
        final MessageId id;
        final Chunk inMiddle;
        final Message m;
        final Chunk lastChunk;
        final Message end;
        final boolean assertionValue9Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            last = smq.declare("last", QueueOptions.defaults());
            middle = smq.declare("middle", QueueOptions.defaults().deadLetterQueue("last"));
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("middle"));
            id = q.publish(msg("a"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            inMiddle = middle.pull(1, Duration.ZERO);
            m = inMiddle.messages().getFirst();
            evaluate(middle.settle(inMiddle.settle().reject(m.id()).build()).allOk());
            lastChunk = last.pull(1, Duration.ZERO);
            end = lastChunk.messages().getFirst();
            evaluate(String.valueOf(m.id().value()));
            evaluate(captureThrowable(
                    () -> last.settle(lastChunk.settle().reject(end.id()).build())));
            assertionValue9Argument1 = last.settle(lastChunk.ackAll()).allOk();
            Assertions.assertTrue(assertionValue9Argument1, "Outcomes should succeed.");
        }
    }

    @Test
    @DisplayName("smq 접두사는 예약이라 같은 이름의 사용자 헤더는 시스템 값으로 덮어써진다 — check 1")
    void theSmqPrefixIsReservedSoUserHeadersWithTheSameNameAreOverwrittenBySystemValuesCheck1()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final boolean assertionValue1Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a").withHeaders(Map.of("smq-reason", "mine", "trace", "t-1")));
            assertionValue1Argument1 = q.settle(
                            q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk();
            Assertions.assertTrue(assertionValue1Argument1, "Outcomes should succeed.");
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
        }
    }

    @Test
    @DisplayName("smq 접두사는 예약이라 같은 이름의 사용자 헤더는 시스템 값으로 덮어써진다 — check 2")
    void theSmqPrefixIsReservedSoUserHeadersWithTheSameNameAreOverwrittenBySystemValuesCheck2()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Message moved;
        final String assertionValue2Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a").withHeaders(Map.of("smq-reason", "mine", "trace", "t-1")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue2Argument2 = moved.headers().get("smq-reason");
            Assertions.assertEquals("rejected", assertionValue2Argument2, "Headers should match the expected value.");
        }
    }

    @Test
    @DisplayName("smq 접두사는 예약이라 같은 이름의 사용자 헤더는 시스템 값으로 덮어써진다 — check 3")
    void theSmqPrefixIsReservedSoUserHeadersWithTheSameNameAreOverwrittenBySystemValuesCheck3()
            throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId id;
        final Message moved;
        final String assertionValue3Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
            id = q.publish(msg("a").withHeaders(Map.of("smq-reason", "mine", "trace", "t-1")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().reject(id).build())
                    .allOk());
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue3Argument2 = moved.headers().get("trace");
            Assertions.assertEquals("t-1", assertionValue3Argument2, "Headers should match the expected value.");
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 1")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck1()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final boolean assertionValue1Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            assertionValue1Argument1 =
                    q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk();
            Assertions.assertTrue(assertionValue1Argument1, "Outcomes should succeed.");
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 2")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck2()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final boolean assertionValue2Argument1;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            assertionValue2Argument1 =
                    q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk();
            Assertions.assertTrue(assertionValue2Argument1, "Outcomes should succeed.");
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 3")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck3()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final MessageId b;
        final Chunk c;
        final List<MessageId> assertionValue3Argument1;
        final List<MessageId> assertionValue3Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            b = q.publish(msg("b"));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            c = q.pull(1, Duration.ZERO);
            assertionValue3Argument1 = List.of(b);
            assertionValue3Argument2 = c.messages().stream().map(Message::id).toList();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Messages should match the expected value.");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 4")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck4()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final Chunk c;
        final int assertionValue4Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            c = q.pull(1, Duration.ZERO);
            assertionValue4Argument2 = c.messages().getFirst().deliveryCount();
            Assertions.assertEquals(1, assertionValue4Argument2, "Delivery count should match the expected value.");
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 5")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck5()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final QueueCounts assertionValue5Argument1;
        final QueueCounts assertionValue5Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            assertionValue5Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue5Argument2 = q.counts();
            Assertions.assertEquals(
                    assertionValue5Argument1, assertionValue5Argument2, "Counts should match the expected value.");
            evaluate(new QueueCounts(1L, 0L, 0L));
            evaluate(dead.pull(1, Duration.ZERO).messages().getFirst());
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 6")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck6()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final Message moved;
        final String assertionValue6Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue6Argument2 = text(moved);
            Assertions.assertEquals("a", assertionValue6Argument2, "Text should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 7")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck7()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final Message moved;
        final String assertionValue7Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue7Argument2 = moved.headers().get("trace");
            Assertions.assertEquals("t-1", assertionValue7Argument2, "Headers should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }

    @Test
    @DisplayName("최대 전달 횟수에 도달한 메시지는 다시 꺼낼 때 dead letter 큐로 옮겨지고 꺼내기는 다음 메시지로 진행한다 — check 8")
    void
            messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck8()
                    throws InterruptedException {
        final Queue dead;
        final Queue q;
        final MessageId a;
        final Message moved;
        final String assertionValue8Argument2;
        try (Smq smq = this.open(Duration.ofSeconds(10L)); ) {
            dead = smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("q", QueueOptions.defaults().maxDeliveries(2, "dead"));
            a = q.publish(msg("a").withHeaders(Map.of("trace", "t-1")));
            evaluate(q.publish(msg("b")));
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            evaluate(q.settle(q.pull(1, Duration.ZERO).settle().nack(a).build()).allOk());
            this.clock.advance(Duration.ofSeconds(3L));
            evaluate(q.pull(1, Duration.ZERO));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(new QueueCounts(1L, 0L, 0L));
            moved = dead.pull(1, Duration.ZERO).messages().getFirst();
            assertionValue8Argument2 = moved.headers().get("smq-reason");
            Assertions.assertEquals(
                    "max-deliveries", assertionValue8Argument2, "Headers should match the expected value.");
            evaluate(Map.of(
                    "trace",
                    "t-1",
                    "smq-original-queue",
                    "q",
                    "smq-original-message-id",
                    String.valueOf(a.value()),
                    "smq-last-delivery-count",
                    "2",
                    "smq-moved-at",
                    T0.plusSeconds(3L).toString(),
                    "smq-reason",
                    "max-deliveries"));
        }
    }
}
