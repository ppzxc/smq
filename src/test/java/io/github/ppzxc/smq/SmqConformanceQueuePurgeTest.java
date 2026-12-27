package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
abstract class SmqConformanceQueuePurgeTest extends SmqConformanceFixture {

    private record Purged(long removed, QueueCounts counts, Optional<?> oldestReady) {}

    private record Leased(Smq smq, Queue queue, Chunk chunk) {}

    private Leased purgedWhileLeased(final boolean singleActiveConsumer) throws InterruptedException {
        final Smq smq;
        final Queue queue;
        final Chunk chunk;
        smq = this.open();
        smq.declare("dead", QueueOptions.defaults());
        queue = smq.declare(
                "orders", QueueOptions.defaults().deadLetterQueue("dead").singleActiveConsumer(singleActiveConsumer));
        queue.publish(List.of(msg("a"), msg("b"), msg("c")));
        chunk = queue.pull(3, Duration.ZERO);
        queue.purge();
        return new Leased(smq, queue, chunk);
    }

    @Test
    @DisplayName("purge는 꺼낼 수 있는 메시지, 리스 중인 메시지, 지연된 메시지를 모두 지우고 그 수를 돌려준다")
    void purgeRemovesReadyLeasedAndDelayedMessages() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue queue;
            final long removed;
            queue = smq.declare("orders", QueueOptions.defaults());
            queue.publish(List.of(msg("leased"), msg("ready"), msg("delayed").withDelay(Duration.ofHours(1L))));
            CallResults.evaluate(queue.pull(1, Duration.ZERO));
            removed = queue.purge();
            Assertions.assertEquals(
                    new Purged(3L, new QueueCounts(0L, 0L, 0L), Optional.empty()),
                    new Purged(removed, queue.counts(), queue.oldestReadyPublishedAt()),
                    "Purging should remove every message whatever its state.");
        }
    }

    @Test
    @DisplayName("purge는 메시지가 많아도 모두 지운다")
    void purgeRemovesManyMessages() {
        try (Smq smq = this.open(); ) {
            final Queue queue;
            queue = smq.declare("orders", QueueOptions.defaults());
            queue.publish(Collections.nCopies(2_500, msg("a")));
            Assertions.assertEquals(
                    List.of(2_500L, 0L),
                    List.of(queue.purge(), queue.counts().ready()),
                    "Purging should not stop before the queue is empty.");
        }
    }

    @Test
    @DisplayName("빈 큐의 purge는 0을 돌려준다")
    void purgingAnEmptyQueueRemovesNothing() {
        try (Smq smq = this.open(); ) {
            Assertions.assertEquals(
                    0L, smq.declare("orders", QueueOptions.defaults()).purge(), "Nothing should be removed.");
        }
    }

    @Test
    @DisplayName("purge는 다른 큐의 메시지를 지우지 않는다")
    void purgeKeepsTheMessagesOfOtherQueues() {
        try (Smq smq = this.open(); ) {
            final Queue before;
            final Queue orders;
            before = smq.declare("before", QueueOptions.defaults());
            orders = smq.declare("orders", QueueOptions.defaults());
            before.publish(msg("a"));
            orders.publish(msg("b"));
            before.publish(msg("c"));
            orders.publish(msg("d"));
            before.publish(msg("e"));
            orders.purge();
            Assertions.assertEquals(3L, before.counts().ready(), "Another queue should keep its messages.");
        }
    }

    @Test
    @DisplayName("purge 뒤에 발행한 메시지는 꺼낼 수 있다")
    void messagesPublishedAfterThePurgeAreDelivered() throws InterruptedException {
        try (Smq smq = this.open(); ) {
            final Queue queue;
            queue = smq.declare("orders", QueueOptions.defaults());
            queue.publish(msg("old"));
            queue.purge();
            queue.publish(msg("new"));
            Assertions.assertEquals(
                    List.of("new"),
                    queue.pull(10, Duration.ZERO).messages().stream()
                            .map(SmqConformanceFixture::text)
                            .toList(),
                    "Only the message published after the purge should be delivered.");
        }
    }

    @Test
    @DisplayName("purge로 지운 메시지의 정산은 STALE이고 dead letter 큐로 옮기지 않는다")
    void settlingPurgedMessagesIsStale() throws InterruptedException {
        final Leased purged;
        final List<Message> messages;
        final Collection<Outcome> outcomes;
        purged = this.purgedWhileLeased(false);
        messages = purged.chunk().messages();
        outcomes = purged.queue()
                .settle(purged.chunk()
                        .settle()
                        .ack(messages.get(0).id())
                        .nack(messages.get(1).id())
                        .reject(messages.get(2).id())
                        .build())
                .byMessage()
                .values();
        Assertions.assertEquals(
                List.of(
                        Collections.nCopies(3, Outcome.STALE),
                        new QueueCounts(0L, 0L, 0L),
                        new QueueCounts(0L, 0L, 0L)),
                List.of(
                        List.copyOf(outcomes),
                        purged.queue().counts(),
                        purged.smq().queue("dead").counts()),
                "A settlement of purged messages should change nothing.");
    }

    @Test
    @DisplayName("purge로 지운 메시지의 리스 연장은 STALE이다")
    void extendingPurgedMessagesIsStale() throws InterruptedException {
        final Leased purged;
        purged = this.purgedWhileLeased(false);
        Assertions.assertEquals(
                Collections.nCopies(3, Outcome.STALE),
                List.copyOf(purged.queue()
                        .extend(purged.chunk(), Duration.ofMinutes(1L))
                        .outcomes()
                        .byMessage()
                        .values()),
                "The lease of a purged message should be gone.");
    }

    @Test
    @DisplayName("단일 활성 컨슈머 큐를 purge하면 리스가 사라져 바로 꺼낼 수 있다")
    void purgeEndsTheLeaseOfASingleActiveConsumerQueue() throws InterruptedException {
        final Leased purged;
        purged = this.purgedWhileLeased(true);
        purged.queue().publish(msg("d"));
        Assertions.assertEquals(
                1,
                purged.queue().pull(1, Duration.ZERO).messages().size(),
                "A purged lease should not block the next pull.");
    }

    @Test
    @DisplayName("삭제한 큐의 purge는 QueueNotFoundException이다")
    void purgingADeletedQueueFails() {
        try (Smq smq = this.open(); ) {
            final Queue queue;
            queue = smq.declare("orders", QueueOptions.defaults());
            smq.delete("orders");
            Assertions.assertThrows(QueueNotFoundException.class, queue::purge, "A deleted queue should not be found.");
        }
    }
}
