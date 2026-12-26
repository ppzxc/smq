package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.storage.ChangeHint;
import io.github.ppzxc.smq.storage.Disposition;
import io.github.ppzxc.smq.storage.Extended;
import io.github.ppzxc.smq.storage.LeaseToken;
import io.github.ppzxc.smq.storage.PullResult;
import io.github.ppzxc.smq.storage.Result;
import io.github.ppzxc.smq.storage.Storage;
import io.github.ppzxc.smq.storage.memory.MemoryStorage;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;

@Order(1)
@NullMarked
class DefaultQueueTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final int MAX_PULL_CALLS = 20;

    private static class ScriptedStorage implements Storage {
        final Queue<PullResult> script = new ArrayDeque<>();
        int pulls;

        ScriptedStorage(final PullResult... results) {
            script.addAll(List.of(results));
        }

        @Override
        public PullResult pull(String queue, int max, Duration lease, InstantSource clock) {
            final PullResult next;
            pulls++;
            if (pulls > MAX_PULL_CALLS) {
                throw new AssertionError("꺼내기를 " + MAX_PULL_CALLS + "번 넘게 되풀이했다");
            }
            next = script.poll();
            return next != null ? next : PullResult.empty();
        }

        @Override
        public void snapshot(Path target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void declare(String queue, QueueOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void alter(String queue, QueueOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean delete(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> queues() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Instant> oldestReadyPublishedAt(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<QueueOptions> options(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public QueueCounts counts(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<MessageId> publish(String queue, List<OutgoingMessage> batch, InstantSource clock) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<Result> settle(LeaseToken token, List<Disposition> items, InstantSource clock) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Extended extend(LeaseToken token, List<MessageId> ids, Duration d, InstantSource clock) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long purge(String queue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    private static DefaultQueue queueOver(final ScriptedStorage storage) {
        return new DefaultQueue(
                storage,
                () -> T0,
                Duration.ofSeconds(10),
                PullWaiter.forStorage(null, false),
                new Object(),
                "q",
                QueueOptions.defaults());
    }

    private static final class CountingHint implements ChangeHint {
        int wakes;

        @Override
        public long version() {
            return wakes;
        }

        @Override
        public void await(final long seen, final Duration timeout) {}

        @Override
        public void wake() {
            wakes++;
        }
    }

    private static DefaultQueue memoryQueue(final CountingHint hint) {
        final MemoryStorage storage;
        storage = new MemoryStorage();
        storage.declare("q", QueueOptions.defaults());
        return new DefaultQueue(
                storage,
                () -> T0,
                Duration.ofSeconds(10),
                new PullWaiter(hint, true),
                new Object(),
                "q",
                QueueOptions.defaults());
    }

    @Test
    @DisplayName("빈 배치를 발행하면 빈 목록을 돌려준다")
    void publishingAnEmptyBatchReturnsNoIds() {
        assertEquals(List.of(), memoryQueue(new CountingHint()).publish(List.of()), "An empty batch has no ids.");
    }

    @Test
    @DisplayName("대기 시간이 null이면 거부한다")
    void aNullWaitIsRejected() {
        final DefaultQueue queue;
        queue = memoryQueue(new CountingHint());
        assertThrows(
                IllegalArgumentException.class,
                () -> queue.pull(1, nullOf(Duration.class)),
                "A null wait must be rejected.");
    }

    @Test
    @DisplayName("대기 기한에 정확히 도달하면 다시 꺼내지 않는다")
    void anEmptyPullAtTheExactDeadlineDoesNotPullAgain() throws InterruptedException {
        final AtomicLong now;
        final ChangeHint hint;
        final PullWaiter waiter;
        final DefaultQueue queue;
        final AtomicReference<Duration> observedWait;
        now = new AtomicLong(Duration.ofMillis(3).toNanos());
        observedWait = new AtomicReference<>();
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.empty(), delivered()) {
            @Override
            public PullResult pull(
                    final String name,
                    final int max,
                    final Duration lease,
                    final InstantSource clock,
                    final Duration wait)
                    throws InterruptedException {
                final PullResult result;
                observedWait.set(wait);
                result = super.pull(name, max, lease, clock);
                if (pulls == 1) {
                    now.set(Duration.ofMillis(4).toNanos());
                }
                return result;
            }

            @Override
            public Optional<Instant> nextReadyAt(final String name, final InstantSource clock, final Duration wait) {
                throw new AssertionError("A pull at its deadline must not query the next ready time.");
            }
        }) {
            hint = new ChangeHint() {
                @Override
                public long version() {
                    return 0;
                }

                @Override
                public void await(final long seen, final Duration timeout) {}

                @Override
                public void wake() {}
            };
            waiter = new PullWaiter(hint, true, false, CountingHint::new, now::get);
            queue = new DefaultQueue(
                    storage, () -> T0, Duration.ofSeconds(10), waiter, new Object(), "q", QueueOptions.defaults());

            assertEquals(
                    List.of(true, 1, Duration.ofMillis(1)),
                    List.of(queue.pull(1, Duration.ofMillis(1)).isEmpty(), storage.pulls, observedWait.get()),
                    "The queue should pass remaining time once and stop at the deadline.");
        }
    }

    @Test
    @DisplayName("청크 문자열은 큐와 메시지 수를 보여 준다")
    void chunkToStringShowsTheQueueAndMessageCount() throws InterruptedException {
        final DefaultQueue queue;
        queue = memoryQueue(new CountingHint());
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        assertEquals(
                "Chunk[queue=q, messages=1, leaseDeadline=" + T0.plusSeconds(10) + "]",
                queue.pull(1, Duration.ZERO).toString(),
                "The string form should show the queue, message count and lease deadline.");
    }

    @Test
    @DisplayName("발행은 기다리는 소비자를 깨운다")
    void publishWakesWaitingConsumers() {
        final CountingHint hint;
        hint = new CountingHint();
        memoryQueue(hint).publish(OutgoingMessage.of(new byte[] {1}));
        assertTrue(hint.wakes > 0, "Publishing should wake waiting consumers.");
    }

    @Test
    @DisplayName("연장은 기다리는 소비자를 깨운다")
    void extendWakesWaitingConsumers() throws InterruptedException {
        final CountingHint hint;
        final DefaultQueue queue;
        final Chunk chunk;
        final int before;
        hint = new CountingHint();
        queue = memoryQueue(hint);
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        chunk = queue.pull(1, Duration.ZERO);
        before = hint.wakes;
        queue.extend(chunk, Duration.ofSeconds(20));
        assertTrue(hint.wakes > before, "Extending should wake waiting consumers.");
    }

    @Test
    @DisplayName("정산은 기다리는 소비자를 깨운다")
    void settleWakesWaitingConsumers() throws InterruptedException {
        final CountingHint hint;
        final DefaultQueue queue;
        final Chunk chunk;
        final int before;
        hint = new CountingHint();
        queue = memoryQueue(hint);
        queue.publish(OutgoingMessage.of(new byte[] {1}));
        chunk = queue.pull(1, Duration.ZERO);
        before = hint.wakes;
        queue.settle(chunk.ackAll());
        assertTrue(hint.wakes > before, "Settling should wake waiting consumers.");
    }

    @Test
    @DisplayName("purge는 기다리는 소비자를 깨운다")
    void purgeWakesWaitingConsumers() {
        final CountingHint hint;
        hint = new CountingHint();
        memoryQueue(hint).purge();
        assertTrue(hint.wakes > 0, "Purging should wake waiting consumers.");
    }

    private static PullResult delivered() {
        final Message m;
        m = new Message(new MessageId(1), Payload.copyOf(new byte[] {1}), Map.of(), 1, T0);
        return PullResult.of(new LeaseToken(1), T0.plusSeconds(10), List.of(m));
    }

    @Test
    @DisplayName("남은 dead letter가 없으면 빈 청크를 반환한다")
    void emptyWithoutDeadLettersReturnsEmptyChunk() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.empty())) {
            final Chunk chunk;
            chunk = queueOver(storage).pull(1, Duration.ZERO);
            assertTrue(chunk.isEmpty(), "The returned chunk should be empty.");
        }
    }

    @Test
    @DisplayName("남은 dead letter가 없으면 빈 청크의 리스 기한이 없다")
    void emptyWithoutDeadLettersHasNoLeaseDeadline() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.empty())) {
            final Chunk chunk;
            chunk = queueOver(storage).pull(1, Duration.ZERO);
            assertNull(chunk.leaseDeadline(), "The empty chunk should have no lease deadline.");
        }
    }

    @Test
    @DisplayName("남은 dead letter가 없으면 한 번만 꺼낸다")
    void emptyWithoutDeadLettersPullsOnce() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.empty())) {
            queueOver(storage).pull(1, Duration.ZERO);
            assertEquals(1, storage.pulls, "Storage should be queried once.");
        }
    }

    @Test
    @DisplayName("남은 dead letter 처리가 끝나면 빈 청크를 반환한다")
    void deadLetterRetriesReturnEmptyChunk() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(
                PullResult.emptyDeadLettersRemain(), PullResult.emptyDeadLettersRemain(), PullResult.empty())) {
            final Chunk chunk;
            chunk = queueOver(storage).pull(1, Duration.ZERO);
            assertTrue(chunk.isEmpty(), "The returned chunk should be empty.");
        }
    }

    @Test
    @DisplayName("남은 dead letter가 있는 동안 즉시 다시 꺼낸다")
    void deadLetterRetriesContinueUntilComplete() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(
                PullResult.emptyDeadLettersRemain(), PullResult.emptyDeadLettersRemain(), PullResult.empty())) {
            queueOver(storage).pull(1, Duration.ZERO);
            assertEquals(3, storage.pulls, "Storage should be queried until no dead letters remain.");
        }
    }

    @Test
    @DisplayName("dead letter 처리 뒤 메시지가 나오면 그 메시지를 반환한다")
    void messageAfterDeadLettersIsReturned() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.emptyDeadLettersRemain(), delivered())) {
            final Chunk chunk;
            chunk = queueOver(storage).pull(1, Duration.ZERO);
            assertEquals(
                    List.of(new MessageId(1)),
                    chunk.messages().stream().map(Message::id).toList(),
                    "The delivered message ID should be preserved.");
        }
    }

    @Test
    @DisplayName("dead letter 처리 뒤 메시지가 나오면 더 꺼내지 않는다")
    void messageAfterDeadLettersStopsFurtherPulls() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage(PullResult.emptyDeadLettersRemain(), delivered())) {
            queueOver(storage).pull(1, Duration.ZERO);
            assertEquals(2, storage.pulls, "Storage should not be queried after delivery.");
        }
    }

    @Test
    @DisplayName("빈 저장소를 기다리면 빈 청크를 반환한다")
    void emptyPollReturnsEmptyChunk() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage()) {
            final Chunk chunk;
            chunk = queueOver(storage).pull(1, Duration.ofMillis(30));
            assertTrue(chunk.isEmpty(), "The returned chunk should be empty.");
        }
    }

    @Test
    @DisplayName("빈 저장소를 기다리는 동안 다시 조회한다")
    void emptyPollRetriesWhileWaiting() throws InterruptedException {
        try (ScriptedStorage storage = new ScriptedStorage()) {
            queueOver(storage).pull(1, Duration.ofMillis(30));
            assertTrue(storage.pulls >= 2, "Storage should be queried more than once.");
        }
    }
}
