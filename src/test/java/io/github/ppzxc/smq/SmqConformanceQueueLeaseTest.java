package io.github.ppzxc.smq;

import io.github.ppzxc.smq.testing.ClosedOperation;
import io.github.ppzxc.smq.testing.InvalidPull;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60L)
abstract class SmqConformanceQueueLeaseTest extends SmqConformanceFixture {

    @Test
    @DisplayName("닫힌 뒤 큐 선언은 실패한다")
    void queueDeclarationFailsAfterClosing() {
        try (Smq smq = this.open(); ) {
            smq.close();
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> smq.declare("q", QueueOptions.defaults()),
                    "Declare should throw IllegalStateException.");
        }
    }

    @ParameterizedTest
    @EnumSource(ClosedOperation.class)
    @DisplayName("닫힌 뒤 조회와 큐 연산은 실패한다")
    void afterClosingQueryAndQueueOperationsFail(final ClosedOperation operation) throws InterruptedException {
        final Queue q;
        final Chunk chunk;
        final Chunk empty;
        final Executable call;
        final Class<? extends RuntimeException> expected;
        try (Smq smq = this.open(); ) {
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            chunk = q.pull(1, Duration.ZERO);
            empty = q.pull(1, Duration.ZERO);
            smq.close();
            call = operation.call(smq, q, chunk, empty, this.dir);
            expected = operation.expected();
            Assertions.assertThrows(
                    expected, call, "The operation should reject the closed queue or invalid argument.");
        }
    }

    @Test
    @DisplayName("매우 긴 대기에도 메시지를 꺼낸다")
    void retrievesMessagesEvenAfterAVeryLongWait() throws InterruptedException {
        final Queue q;
        q = this.open().declare("long-wait", QueueOptions.defaults());
        q.publish(msg("ready"));
        Assertions.assertEquals(
                "ready",
                text(q.pull(1, Duration.ofSeconds(Long.MAX_VALUE)).messages().getFirst()),
                "Text should match the expected value.");
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — before publish")
    void readyCountIsZeroBeforePublish() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        Assertions.assertEquals(0L, q.counts().ready(), "Ready should match the expected value.");
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — after publish")
    void readyCountIncludesPublishedMessages() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        Assertions.assertEquals(3L, q.counts().ready(), "Ready should match the expected value.");
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — after pull")
    void readyCountExcludesPulledMessages() throws InterruptedException {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(1L, q.counts().ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("백년을 넘는 발행 지연은 거부한다")
    void publishDelaysExceeding100YearsAreRejected() {
        final Duration tooLong;
        tooLong = Duration.ofDays(36_500L).plusNanos(1L);
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Assertions.assertNotNull(
                        msg("x").withDelay(tooLong), "With delay should throw IllegalArgumentException."),
                "With delay should throw IllegalArgumentException.");
    }

    private static Duration century() {
        return Duration.ofDays(36_500L);
    }

    @Test
    @DisplayName("100년보다 긴 발행 지연은 거부한다")
    void publishingDelayLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(new byte[0], Map.of(), century().plusNanos(1L)),
                "A delay longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 메모리 리스는 거부한다")
    void memoryLeaseLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Smq.inMemory().leaseDuration(century().plusNanos(1L)),
                "A lease longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 SQLite 리스는 거부한다")
    void sqliteLeaseLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Smq.sqlite(this.dir.resolve("unused.db"))
                        .leaseDuration(century().plusNanos(1L)),
                "A lease longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 pull 리스는 거부한다")
    void pullLeaseLongerThanCenturyIsRejected() {
        final Queue q;
        q = this.open(century()).declare("limits", QueueOptions.defaults());
        q.publish(msg("ready"));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> q.pull(1, Duration.ZERO, century().plusNanos(1L)),
                "A pull lease longer than 100 years should be rejected.");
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
            Assertions.assertThrows(
                    IllegalArgumentException.class, call, "An invalid pull argument should be rejected.");
        }
    }

    @Test
    @DisplayName("리스 기한 전에는 다시 꺼낼 수 없다")
    void itCannotBeRetrievedBeforeTheLeasePeriodEnds() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        q.pull(1, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(9L));
        Assertions.assertTrue(q.pull(1, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease First Pull Starts At Delivery One")
    void expiredLeaseFirstPullStartsAtDeliveryOne() throws InterruptedException {
        final Queue q;
        final Chunk first;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        first = q.pull(2, Duration.ZERO);
        Assertions.assertEquals(
                List.of(1, 1),
                first.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Returns Messages In Original Id Order")
    void expiredLeaseReturnsMessagesInOriginalIdOrder() throws InterruptedException {
        final Queue q;
        final List<MessageId> ids;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                ids, second.messages().stream().map(Message::id).toList(), "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Redelivery Counts Increase")
    void expiredLeaseRedeliveryCountsIncrease() throws InterruptedException {
        final Queue q;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                List.of(2, 2, 1),
                second.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Second Redelivery Counts Increase")
    void expiredLeaseSecondRedeliveryCountsIncrease() throws InterruptedException {
        final Queue q;
        final Chunk third;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        third = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                List.of(3, 3, 2),
                third.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After Pull")
    void leasedCountsAfterPull() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — expired Leases Remain Counted Before Pull")
    void expiredLeasesRemainCountedBeforePull() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After Redelivery")
    void leasedCountsAfterRedelivery() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After All Messages Pulled")
    void leasedCountsAfterAllMessagesPulled() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(0L, 3L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("pull에서 덮어쓴 리스 시간이 청크의 기한과 만료 시점에 반영된다 — explicit Pull Lease Determines Deadline")
    void explicitPullLeaseDeterminesDeadline() throws InterruptedException {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(60L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO, Duration.ofSeconds(5L));
        Assertions.assertEquals(
                T0.plusSeconds(5L), c.leaseDeadline(), "Lease deadline should match the expected value.");
        this.clock.advance(Duration.ofSeconds(5L));
    }

    @Test
    @DisplayName("pull에서 덮어쓴 리스 시간이 청크의 기한과 만료 시점에 반영된다 — explicit Pull Lease Determines Expiry")
    void explicitPullLeaseDeterminesExpiry() throws InterruptedException {
        final Queue q;
        q = this.open(Duration.ofSeconds(60L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        q.pull(1, Duration.ZERO, Duration.ofSeconds(5L));
        this.clock.advance(Duration.ofSeconds(5L));
        Assertions.assertEquals(
                2,
                q.pull(1, Duration.ZERO).messages().getFirst().deliveryCount(),
                "Delivery count should match the expected value.");
    }
}
