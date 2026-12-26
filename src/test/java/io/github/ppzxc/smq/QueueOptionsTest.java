package io.github.ppzxc.smq;

import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class QueueOptionsTest {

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
    @DisplayName("최대 메시지 수는 양수여야 한다")
    void maxMessagesMustBePositive() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Assertions.assertNotNull(
                        QueueOptions.defaults().maxMessages(0), "The message limit should be positive."),
                "The message limit should be positive.");
    }

    @Test
    @DisplayName("기본 최대 메시지 수는 무제한이다")
    void defaultMaxMessagesIsUnlimited() {
        Assertions.assertEquals(
                new QueueOptions(OptionalInt.empty(), Optional.empty(), false),
                new QueueOptions(OptionalInt.empty(), Optional.empty(), false, OptionalInt.empty()),
                "The three-argument constructor should not set a message limit.");
    }

    @Test
    @DisplayName("다른 옵션을 바꿔도 최대 메시지 수가 남는다")
    void otherOptionsKeepMaxMessages() {
        Assertions.assertEquals(
                new QueueOptions(OptionalInt.of(3), Optional.of("dead"), true, OptionalInt.of(7)),
                QueueOptions.defaults()
                        .maxMessages(7)
                        .deadLetterQueue("other")
                        .maxDeliveries(3, "dead")
                        .singleActiveConsumer(true),
                "Later changes should keep the message limit.");
    }

    @Test
    @DisplayName("최대 메시지 수를 바꿔도 다른 옵션이 남는다")
    void maxMessagesKeepsOtherOptions() {
        Assertions.assertEquals(
                new QueueOptions(OptionalInt.of(3), Optional.of("dead"), true, OptionalInt.of(7)),
                QueueOptions.defaults()
                        .maxDeliveries(3, "dead")
                        .singleActiveConsumer(true)
                        .maxMessages(7),
                "The message limit should not change the other options.");
    }
}
