package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.captureThrowable;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
abstract class SmqConformanceQueueAlterTest extends SmqConformanceFixture {

    private static QueueOptions limited(final int limit) {
        return QueueOptions.defaults().maxDeliveries(limit, "dead");
    }

    private Smq withDeadLetterQueues() {
        final Smq smq;
        smq = this.open();
        smq.declare("dead", QueueOptions.defaults());
        smq.declare("other-dead", QueueOptions.defaults());
        return smq;
    }

    private static String missingQueue(final Executable action) {
        return Assertions.assertThrows(QueueNotFoundException.class, action).queue();
    }

    private static Chunk pull(final Queue q) throws InterruptedException {
        return q.pull(1, Duration.ZERO);
    }

    @Test
    @DisplayName("alter는 새 옵션의 핸들을 돌려주고 이미 연 핸들의 options는 그대로다")
    void alterReturnsAHandleWithTheNewOptions() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            final Queue old;
            final Queue altered;
            old = smq.declare("orders", limited(5));
            altered = smq.alter("orders", limited(2));
            Assertions.assertEquals(
                    List.of(limited(5), limited(2), limited(2)),
                    List.of(
                            old.options(),
                            altered.options(),
                            smq.queue("orders").options()),
                    "Only handles opened after the change should show the new options.");
        }
    }

    @Test
    @DisplayName("alter 뒤에는 새 옵션으로 하는 선언이 아무 일도 하지 않는다")
    void declaringWithTheAlteredOptionsIsANoOp() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5)).publish(msg("a"));
            smq.alter("orders", limited(2));
            Assertions.assertEquals(
                    1L,
                    smq.declare("orders", limited(2)).counts().ready(),
                    "Declaring with the current options should keep the queue.");
        }
    }

    @Test
    @DisplayName("alter 뒤에는 옛 옵션으로 하는 선언이 충돌한다")
    void declaringWithTheFormerOptionsConflicts() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5));
            smq.alter("orders", limited(2));
            Assertions.assertThrows(
                    QueueDeclarationConflictException.class,
                    () -> smq.declare("orders", limited(5)),
                    "Declaring with the former options should conflict.");
        }
    }

    @Test
    @DisplayName("없는 큐를 바꾸면 QueueNotFoundException이다")
    void alteringAnUnknownQueueFails() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            Assertions.assertEquals(
                    "missing",
                    missingQueue(() -> smq.alter("missing", QueueOptions.defaults())),
                    "The exception should name the unknown queue.");
        }
    }

    @Test
    @DisplayName("없는 dead letter 큐로 바꾸면 QueueNotFoundException이다")
    void alteringToAnUnknownDeadLetterQueueFails() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5));
            Assertions.assertEquals(
                    "missing",
                    missingQueue(
                            () -> smq.alter("orders", QueueOptions.defaults().deadLetterQueue("missing"))),
                    "The exception should name the unknown dead letter queue.");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("단일 활성 컨슈머는 바꿀 수 없다")
    void singleActiveConsumerCannotBeChanged(final boolean declared) {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5).singleActiveConsumer(declared));
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> smq.alter("orders", limited(5).singleActiveConsumer(!declared)),
                    "Changing the single active consumer setting should be rejected.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "b", "c"})
    @DisplayName("dead letter 큐의 순환은 길이와 상관없이 거부하고 옵션을 그대로 둔다")
    void deadLetterCyclesAreRejected(final String target) {
        try (Smq smq = this.open(); ) {
            smq.declare("a", QueueOptions.defaults());
            smq.declare("b", QueueOptions.defaults().deadLetterQueue("a"));
            smq.declare("c", QueueOptions.defaults().deadLetterQueue("b"));
            Assertions.assertEquals(
                    List.of(IllegalArgumentException.class, QueueOptions.defaults()),
                    List.of(
                            captureThrowable(() -> smq.alter(
                                            "a", QueueOptions.defaults().deadLetterQueue(target)))
                                    .getClass(),
                            smq.queue("a").options()),
                    "A dead letter cycle should be rejected and not stored.");
        }
    }

    @Test
    @DisplayName("alter는 메시지와 리스와 전달 횟수를 그대로 둔다")
    void alterKeepsMessagesLeasesAndDeliveryCounts() throws InterruptedException {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            final Queue old;
            final Queue altered;
            final Chunk leased;
            final boolean settled;
            old = smq.declare("orders", limited(5));
            old.publish(List.of(msg("a"), msg("b")));
            old.settle(pull(old).nackAll(Duration.ZERO));
            leased = pull(old);
            altered = smq.alter("orders", limited(3));
            settled = altered.settle(leased.nackAll(Duration.ZERO)).allOk();
            Assertions.assertEquals(
                    List.of(true, new QueueCounts(2L, 0L, 0L), 3),
                    List.of(
                            settled,
                            altered.counts(),
                            pull(altered).messages().getFirst().deliveryCount()),
                    "The old lease should settle and the third delivery should count two earlier ones.");
        }
    }

    @Test
    @DisplayName("낮춘 최대 전달 횟수는 이미 연 핸들의 다음 꺼내기부터 적용된다")
    void aLoweredLimitAppliesToTheNextPullOfAnOpenHandle() throws InterruptedException {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            final Queue old;
            old = smq.declare("orders", limited(5));
            old.publish(msg("a"));
            old.settle(pull(old).nackAll(Duration.ZERO));
            old.settle(pull(old).nackAll(Duration.ZERO));
            smq.alter("orders", limited(2));
            Assertions.assertEquals(
                    List.of(true, 1L),
                    List.of(pull(old).isEmpty(), smq.queue("dead").counts().ready()),
                    "A message that used up the new limit should move to the dead letter queue.");
        }
    }

    @Test
    @DisplayName("dead letter 큐를 바꾸면 이미 리스한 메시지의 reject도 새 큐로 간다")
    void rejectGoesToTheNewDeadLetterQueue() throws InterruptedException {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            final Queue old;
            final Chunk leased;
            old = smq.declare("orders", limited(5));
            old.publish(msg("a"));
            leased = pull(old);
            smq.alter("orders", QueueOptions.defaults().deadLetterQueue("other-dead"));
            old.settle(leased.settle().reject(leased.messages().getFirst().id()).build());
            Assertions.assertEquals(
                    List.of(0L, 1L),
                    List.of(
                            smq.queue("dead").counts().ready(),
                            smq.queue("other-dead").counts().ready()),
                    "The rejected message should reach only the new dead letter queue.");
        }
    }

    @Test
    @DisplayName("더 쓰지 않는 dead letter 큐는 삭제할 수 있다")
    void theFormerDeadLetterQueueCanBeDeleted() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5));
            smq.alter("orders", QueueOptions.defaults().deadLetterQueue("other-dead"));
            Assertions.assertTrue(smq.delete("dead"), "The former dead letter queue should be deletable.");
        }
    }

    @Test
    @DisplayName("새로 쓰는 dead letter 큐는 삭제할 수 없다")
    void theNewDeadLetterQueueIsInUse() {
        try (Smq smq = this.withDeadLetterQueues(); ) {
            smq.declare("orders", limited(5));
            smq.alter("orders", QueueOptions.defaults().deadLetterQueue("other-dead"));
            Assertions.assertThrows(
                    QueueInUseException.class,
                    () -> smq.delete("other-dead"),
                    "The new dead letter queue should be in use.");
        }
    }
}
