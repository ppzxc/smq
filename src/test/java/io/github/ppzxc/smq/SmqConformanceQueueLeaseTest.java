package io.github.ppzxc.smq;

import io.github.ppzxc.smq.testing.InvalidPull;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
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

    private static Duration century() {
        return Duration.ofDays(36_500L);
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

    @Test
    @DisplayName("oldestReadyPublishedAt은 맨 앞 준비 메시지의 발행 시각이고 리스 중이거나 지연된 메시지는 건너뛴다")
    void oldestReadyPublishedAtSkipsLeasedAndDelayedMessages() throws InterruptedException {
        final Queue q;
        final List<Optional<Instant>> observed;
        final Chunk first;
        observed = new ArrayList<>();
        q = this.open().declare("q", QueueOptions.defaults());
        observed.add(q.oldestReadyPublishedAt());
        q.publish(msg("delayed").withDelay(Duration.ofHours(1L)));
        observed.add(q.oldestReadyPublishedAt());
        this.clock.advance(Duration.ofSeconds(1L));
        q.publish(msg("a"));
        this.clock.advance(Duration.ofSeconds(1L));
        q.publish(msg("b"));
        observed.add(q.oldestReadyPublishedAt());
        first = q.pull(1, Duration.ZERO);
        observed.add(q.oldestReadyPublishedAt());
        q.settle(first.nackAll(Duration.ZERO));
        observed.add(q.oldestReadyPublishedAt());
        Assertions.assertEquals(
                List.of(
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(T0.plusSeconds(1L)),
                        Optional.of(T0.plusSeconds(2L)),
                        Optional.of(T0.plusSeconds(1L))),
                observed,
                "The oldest ready message should follow publishes, pulls and NACKs.");
    }

    @Test
    @DisplayName("oldestReadyPublishedAt은 만료된 리스와 끝난 지연을 다음 꺼내기에서 반영한다")
    void oldestReadyPublishedAtFollowsPromotionAtTheNextPull() throws InterruptedException {
        final Queue q;
        final List<Optional<Instant>> observed;
        observed = new ArrayList<>();
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        this.clock.advance(Duration.ofSeconds(1L));
        q.publish(msg("b"));
        this.clock.advance(Duration.ofSeconds(1L));
        q.publish(msg("delayed").withDelay(Duration.ofSeconds(5L)));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        observed.add(q.oldestReadyPublishedAt());
        q.pull(1, Duration.ZERO);
        observed.add(q.oldestReadyPublishedAt());
        q.pull(1, Duration.ZERO);
        observed.add(q.oldestReadyPublishedAt());
        Assertions.assertEquals(
                List.of(Optional.empty(), Optional.of(T0.plusSeconds(1L)), Optional.of(T0.plusSeconds(2L))),
                observed,
                "Expired leases and finished delays should count as ready once a pull has seen them.");
    }

    @Test
    @DisplayName("삭제한 큐의 oldestReadyPublishedAt은 QueueNotFoundException이다")
    void oldestReadyPublishedAtRejectsADeletedQueue() {
        final Queue q;
        try (Smq smq = this.open(); ) {
            q = smq.declare("q", QueueOptions.defaults());
            smq.delete("q");
            Assertions.assertThrows(
                    QueueNotFoundException.class,
                    q::oldestReadyPublishedAt,
                    "A deleted queue should not be inspected.");
        }
    }
}
