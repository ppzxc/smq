package io.github.ppzxc.smq.storage;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluate;
import static java.util.Objects.requireNonNull;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

abstract class StorageContractDeadLetterTest {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static final Duration LEASE = Duration.ofSeconds(10L);

    static final Duration DELAY = Duration.ofSeconds(5L);

    @TempDir
    Path dir;

    Storage storage;

    abstract StorageFactory factory();

    private static OutgoingMessage message(final int b) {
        return new OutgoingMessage(Payload.copyOf(new byte[] {(byte) b}), Map.of());
    }

    @BeforeEach
    void openStorage() {
        this.storage = this.factory().open(this.dir);
    }

    @AfterEach
    void closeStorage() {
        this.storage.close();
    }

    @Test
    @DisplayName("dead letter로 옮긴 메시지는 원본 배열과 맵의 이후 변경과 격리된다 — 최대 전달 횟수를 넘긴 메시지는 dead letter로 옮겨진다")
    void mutatedMessageIsMovedToDeadLetters() {
        Assertions.assertTrue(
                this.pullAfterMutatingPublishedMessage().deadLettersMoved(), "Dead letters should be moved.");
    }

    @Test
    @DisplayName("dead letter로 옮긴 메시지는 원본 배열과 맵의 이후 변경과 격리된다 — 옮긴 메시지의 페이로드는 발행 시점 값이다")
    void movedDeadLetterPayloadIsIsolated() {
        Assertions.assertArrayEquals(
                new byte[] {1, 2},
                this.movedMutatedDeadLetter().payload().toByteArray(),
                "Payload should match the expected value.");
    }

    @Test
    @DisplayName("dead letter로 옮긴 메시지는 원본 배열과 맵의 이후 변경과 격리된다 — 옮긴 메시지의 헤더는 발행 시점 값에 dead letter 사유가 붙는다")
    void movedDeadLetterHeadersAreIsolated() {
        final Map<String, String> headers;
        headers = this.movedMutatedDeadLetter().headers();
        Assertions.assertEquals(
                List.of("original", DeadLetters.Reason.MAX_DELIVERIES.value()),
                Arrays.asList(headers.get("key"), headers.get(DeadLetters.REASON)),
                "Headers should match the expected value.");
    }

    @Test
    @DisplayName("꺼내기가 정확히 상한만큼 옮기면 모두 옮기고 남았다고 하지 않는다 — exact Move Returns No Messages")
    void exactMoveReturnsNoMessages() {
        final int cap;
        final PullResult exact;
        cap = 100;
        exact = this.pullAfterExhausting("exact", cap);
        Assertions.assertTrue(exact.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("꺼내기가 정확히 상한만큼 옮기면 모두 옮기고 남았다고 하지 않는다 — exact Move Reports No Remaining Dead Letters")
    void exactMoveReportsNoRemainingDeadLetters() {
        final int cap;
        final PullResult exact;
        cap = 100;
        exact = this.pullAfterExhausting("exact", cap);
        Assertions.assertFalse(exact.deadLettersRemain(), "No dead letters should remain.");
    }

    @Test
    @DisplayName("꺼내기가 정확히 상한만큼 옮기면 모두 옮기고 남았다고 하지 않는다 — exact Move Reports Moved Dead Letters")
    void exactMoveReportsMovedDeadLetters() {
        final int cap;
        final PullResult exact;
        cap = 100;
        exact = this.pullAfterExhausting("exact", cap);
        Assertions.assertTrue(exact.deadLettersMoved(), "Dead letters should be moved.");
    }

    @Test
    @DisplayName("꺼내기가 정확히 상한만큼 옮기면 모두 옮기고 남았다고 하지 않는다 — exact Move Updates Dead Queue Count")
    void exactMoveUpdatesDeadQueueCount() {
        final int cap;
        cap = 100;
        this.pullAfterExhausting("exact", cap);
        Assertions.assertEquals(
                cap, this.storage.counts("dead-exact").ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("꺼내기가 정확히 상한만큼 옮기면 모두 옮기고 남았다고 하지 않는다 — exact Move Empties Source Queue")
    void exactMoveEmptiesSourceQueue() {
        final int cap;
        cap = 100;
        this.pullAfterExhausting("exact", cap);
        Assertions.assertEquals(0L, this.storage.counts("exact").ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("상한보다 하나 많으면 상한만큼 옮기고 남았다고 알린다 — over Limit Move Returns No Messages")
    void overLimitMoveReturnsNoMessages() {
        final int cap;
        final PullResult over;
        cap = 100;
        over = this.pullAfterExhausting("over", cap + 1);
        Assertions.assertTrue(over.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("상한보다 하나 많으면 상한만큼 옮기고 남았다고 알린다 — over Limit Move Reports Remaining Dead Letters")
    void overLimitMoveReportsRemainingDeadLetters() {
        final int cap;
        final PullResult over;
        cap = 100;
        over = this.pullAfterExhausting("over", cap + 1);
        Assertions.assertTrue(over.deadLettersRemain(), "Dead letters should remain.");
    }

    @Test
    @DisplayName("상한보다 하나 많으면 상한만큼 옮기고 남았다고 알린다 — over Limit Move Reports Moved Dead Letters")
    void overLimitMoveReportsMovedDeadLetters() {
        final int cap;
        final PullResult over;
        cap = 100;
        over = this.pullAfterExhausting("over", cap + 1);
        Assertions.assertTrue(over.deadLettersMoved(), "Dead letters should be moved.");
    }

    @Test
    @DisplayName("상한보다 하나 많으면 상한만큼 옮기고 남았다고 알린다 — over Limit Move Updates Dead Queue Count")
    void overLimitMoveUpdatesDeadQueueCount() {
        final int cap;
        cap = 100;
        this.pullAfterExhausting("over", cap + 1);
        Assertions.assertEquals(
                cap, this.storage.counts("dead-over").ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("남았다는 표시 뒤의 다음 꺼내기가 나머지를 옮긴다 — remaining Move Returns No Messages")
    void remainingMoveReturnsNoMessages() {
        final int cap;
        final PullResult next;
        cap = 100;
        this.pullAfterExhausting("over", cap + 1);
        next = this.storage.pull("over", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertTrue(next.messages().isEmpty(), "Messages should be empty.");
    }

    @Test
    @DisplayName("남았다는 표시 뒤의 다음 꺼내기가 나머지를 옮긴다 — remaining Move Reports No Remaining Dead Letters")
    void remainingMoveReportsNoRemainingDeadLetters() {
        final int cap;
        final PullResult next;
        cap = 100;
        this.pullAfterExhausting("over", cap + 1);
        next = this.storage.pull("over", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertFalse(next.deadLettersRemain(), "No dead letters should remain.");
    }

    @Test
    @DisplayName("남았다는 표시 뒤의 다음 꺼내기가 나머지를 옮긴다 — remaining Move Transfers All Dead Letters")
    void remainingMoveTransfersAllDeadLetters() {
        final int cap;
        cap = 100;
        this.pullAfterExhausting("over", cap + 1);
        this.storage.pull("over", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertEquals(
                cap + 1, this.storage.counts("dead-over").ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("메시지를 꺼내면서 이동하면 이동 표시가 참이다 — check 1")
    void ifYouMoveWhileTakingOutAMessageTheMoveIndicatorIsTrueCheck1() {
        final boolean assertionValue1Argument1;
        final PullResult result;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        assertionValue1Argument1 =
                this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).deadLettersMoved();
        Assertions.assertFalse(assertionValue1Argument1, "No dead letters should be moved.");
        this.storage.publish("q", List.of(message(2)), InstantSource.fixed(T0));
        result = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        evaluate(result.deadLettersMoved());
    }

    @Test
    @DisplayName("메시지를 꺼내면서 이동하면 이동 표시가 참이다 — check 2")
    void ifYouMoveWhileTakingOutAMessageTheMoveIndicatorIsTrueCheck2() {
        final PullResult result;
        final int assertionValue2Argument2;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).deadLettersMoved());
        this.storage.publish("q", List.of(message(2)), InstantSource.fixed(T0));
        result = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        assertionValue2Argument2 = result.messages().size();
        Assertions.assertEquals(1, assertionValue2Argument2, "Size should match the expected value.");
        evaluate(result.deadLettersMoved());
    }

    @Test
    @DisplayName("메시지를 꺼내면서 이동하면 이동 표시가 참이다 — check 3")
    void ifYouMoveWhileTakingOutAMessageTheMoveIndicatorIsTrueCheck3() {
        final PullResult result;
        final boolean assertionValue3Argument1;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).deadLettersMoved());
        this.storage.publish("q", List.of(message(2)), InstantSource.fixed(T0));
        result = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        assertionValue3Argument1 = result.deadLettersMoved();
        Assertions.assertTrue(assertionValue3Argument1, "Dead letters should be moved.");
    }

    @Test
    @DisplayName("옮겨진 메시지는 새 메시지라 전달 횟수를 처음부터 센다")
    void sinceTheMovedMessageStartsFreshTheNumberOfTimesItIsForwardedIsCountedFromTheBeginning() {
        final Message moved;
        this.pullAfterExhausting("over", 101);
        moved = this.storage
                .pull("dead-over", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .messages()
                .getFirst();
        Assertions.assertEquals(1, moved.deliveryCount(), "Delivery count should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 1")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck1() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final boolean assertionValue1Argument1;
        final Extended late;
        final PullResult third;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        assertionValue1Argument1 = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain();
        Assertions.assertTrue(assertionValue1Argument1, "Dead letters should remain.");
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 2")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck2() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final boolean assertionValue2Argument1;
        final PullResult third;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        assertionValue2Argument1 = late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE);
        Assertions.assertTrue(assertionValue2Argument1, "All late settlements should be stale.");
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 3")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck3() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final PullResult third;
        final boolean assertionValue3Argument1;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        assertionValue3Argument1 = third.deadLettersRemain();
        Assertions.assertFalse(assertionValue3Argument1, "No dead letters should remain.");
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 4")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck4() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final PullResult third;
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
        assertionValue4Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    @DisplayName("dead letter 이동 전 전체 메시지에 리스를 부여한다")
    void initialPullLeasesAllMessagesBeforeExhaustion(final int aboveLimit) {
        final int count;
        count = 100 + aboveLimit;
        Assertions.assertEquals(
                count,
                this.leaseMessagesBeforeExhaustion("prepared", count).messages().size(),
                "The initial pull should lease every message.");
    }

    @Test
    @DisplayName("거절된 메시지는 발행 순서대로 데드레터 큐에 쌓인다")
    void rejectedMessagesKeepTheirOrderInTheDeadLetterQueue() {
        final PullResult leased;
        final List<Disposition> rejects;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
        this.storage.publish("q", List.of(message(1), message(2), message(3)), InstantSource.fixed(T0));
        leased = this.storage.pull("q", 3, LEASE, InstantSource.fixed(T0));
        rejects = leased.messages().stream()
                .map(m -> new Disposition(m.id(), Kind.REJECT))
                .toList();
        this.storage.settle(requireNonNull(leased.token()), rejects, InstantSource.fixed(T0));
        Assertions.assertEquals(
                List.of((byte) 1, (byte) 2, (byte) 3),
                this.payloadsOf("dead"),
                "Dead letters should keep the publish order.");
    }

    @Test
    @DisplayName("전달 횟수를 넘긴 메시지는 발행 순서대로 데드레터 큐에 쌓인다")
    void exhaustedMessagesKeepTheirOrderInTheDeadLetterQueue() {
        this.leaseMessagesBeforeExhaustion("q", 3);
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertEquals(
                List.of((byte) 0, (byte) 1, (byte) 2),
                this.payloadsOf("dead-q"),
                "Dead letters should keep the publish order.");
    }

    @Test
    @DisplayName("지연 발행한 메시지를 거절하면 데드레터 큐에서 바로 꺼낼 수 있다")
    void rejectedDelayedMessageCanBePulledFromTheDeadLetterQueueRightAway() {
        final Instant rejectedAt;
        final PullResult leased;
        rejectedAt = T0.plus(DELAY);
        leased = this.leaseDelayedMessage();
        this.storage.settle(
                requireNonNull(leased.token()),
                List.of(new Disposition(leased.messages().getFirst().id(), Kind.REJECT)),
                InstantSource.fixed(rejectedAt));
        Assertions.assertEquals(
                1,
                this.storage
                        .pull("dead", 1, LEASE, InstantSource.fixed(rejectedAt))
                        .messages()
                        .size(),
                "A rejected message should not wait for its publish delay again.");
    }

    @Test
    @DisplayName("지연 발행한 메시지가 전달 횟수를 넘기면 데드레터 큐에서 바로 꺼낼 수 있다")
    void exhaustedDelayedMessageCanBePulledFromTheDeadLetterQueueRightAway() {
        final Instant movedAt;
        movedAt = T0.plus(DELAY).plus(LEASE);
        this.leaseDelayedMessage();
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(movedAt));
        Assertions.assertEquals(
                1,
                this.storage
                        .pull("dead", 1, LEASE, InstantSource.fixed(movedAt))
                        .messages()
                        .size(),
                "An exhausted message should not wait for its publish delay again.");
    }

    @Test
    @DisplayName("정산 안에 dead letter 큐 없는 reject가 있으면 정산 전체가 반영되지 않는다 — check 1")
    void ifThereIsARejectWithoutADeadLetterQueueInTheSettlementTheEntireSettlementIsNotReflectedCheck1() {
        final PullResult pulled;
        final MessageId acked;
        final MessageId rejected;
        final Throwable assertionValue1;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        acked = pulled.messages().get(0).id();
        rejected = pulled.messages().get(1).id();
        assertionValue1 = captureThrowable(() -> this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(acked, Kind.ACK), new Disposition(rejected, Kind.REJECT)),
                InstantSource.fixed(T0)));
        Assertions.assertInstanceOf(RuntimeException.class, assertionValue1, "Settle should throw RuntimeException.");
        evaluate(new QueueCounts(0L, 2L, 0L));
        evaluate(this.storage
                .pull("q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .messages()
                .size());
    }

    @Test
    @DisplayName("정산 안에 dead letter 큐 없는 reject가 있으면 정산 전체가 반영되지 않는다 — check 2")
    void ifThereIsARejectWithoutADeadLetterQueueInTheSettlementTheEntireSettlementIsNotReflectedCheck2() {
        final PullResult pulled;
        final MessageId acked;
        final MessageId rejected;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        acked = pulled.messages().get(0).id();
        rejected = pulled.messages().get(1).id();
        evaluate(captureThrowable(() -> this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(acked, Kind.ACK), new Disposition(rejected, Kind.REJECT)),
                InstantSource.fixed(T0))));
        assertionValue2Argument1 = new QueueCounts(0L, 2L, 0L);
        assertionValue2Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
        evaluate(this.storage
                .pull("q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .messages()
                .size());
    }

    @Test
    @DisplayName("정산 안에 dead letter 큐 없는 reject가 있으면 정산 전체가 반영되지 않는다 — check 3")
    void ifThereIsARejectWithoutADeadLetterQueueInTheSettlementTheEntireSettlementIsNotReflectedCheck3() {
        final PullResult pulled;
        final MessageId acked;
        final MessageId rejected;
        final int assertionValue3Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        acked = pulled.messages().get(0).id();
        rejected = pulled.messages().get(1).id();
        evaluate(captureThrowable(() -> this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(acked, Kind.ACK), new Disposition(rejected, Kind.REJECT)),
                InstantSource.fixed(T0))));
        evaluate(new QueueCounts(0L, 2L, 0L));
        assertionValue3Argument2 = this.storage
                .pull("q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .messages()
                .size();
        Assertions.assertEquals(2, assertionValue3Argument2, "Size should match the expected value.");
    }

    @Test
    @DisplayName("재투입한 정산은 메시지를 옮긴 원래 큐를 알린다")
    void redrivingReportsTheOriginalQueue() {
        final List<Optional<String>> destinations;
        final PullResult dead;
        destinations = new ArrayList<>();
        dead = this.leaseDeadLetter();
        this.storage.settle(
                requireNonNull(dead.token()),
                List.of(new Disposition(dead.messages().getFirst().id(), Kind.REDRIVE)),
                InstantSource.fixed(T0),
                destinations::add);
        Assertions.assertEquals(
                List.of("q"),
                destinations.stream().map(name -> name.orElse("q")).toList(),
                "Consumers of the original queue should be woken.");
    }

    private PullResult leaseDeadLetter() {
        final PullResult pulled;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(pulled.messages().getFirst().id(), Kind.REJECT)),
                InstantSource.fixed(T0));
        return this.storage.pull("dead", 1, LEASE, InstantSource.fixed(T0));
    }

    private PullResult leaseDelayedMessage() {
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
        this.storage.publish("q", List.of(message(1).withDelay(DELAY)), InstantSource.fixed(T0));
        return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(DELAY)));
    }

    private List<Byte> payloadsOf(final String queue) {
        return this.storage
                .pull(queue, 10, LEASE, InstantSource.fixed(T0.plus(LEASE).plus(LEASE)))
                .messages()
                .stream()
                .map(m -> m.payload().toByteArray()[0])
                .toList();
    }

    private PullResult pullAfterMutatingPublishedMessage() {
        final byte[] payload;
        final Map<String, String> headers;
        final OutgoingMessage message;
        payload = new byte[] {1, 2};
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new OutgoingMessage(Payload.copyOf(payload), headers);
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare("q", QueueOptions.defaults().maxDeliveries(1, "dead"));
        this.storage.publish("q", List.of(message), InstantSource.fixed(T0));
        payload[0] = 9;
        headers.put("key", "changed");
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
    }

    private Message movedMutatedDeadLetter() {
        this.pullAfterMutatingPublishedMessage();
        return this.storage
                .pull("dead", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .messages()
                .getFirst();
    }

    private PullResult pullAfterExhausting(final String queue, final int count) {
        this.leaseMessagesBeforeExhaustion(queue, count);
        return this.storage.pull(queue, 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
    }

    private PullResult leaseMessagesBeforeExhaustion(final String queue, final int count) {
        final List<OutgoingMessage> batch;
        this.storage.declare("dead-" + queue, QueueOptions.defaults());
        this.storage.declare(queue, QueueOptions.defaults().maxDeliveries(1, "dead-" + queue));
        batch = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            batch.add(message(i));
        }
        this.storage.publish(queue, batch, InstantSource.fixed(T0));
        return this.storage.pull(queue, count, LEASE, InstantSource.fixed(T0));
    }
}
