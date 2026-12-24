package io.github.ppzxc.smq.storage;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Order(1)
class StorageContractMemoryTest {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static final Duration LEASE = Duration.ofSeconds(10L);

    @TempDir
    Path dir;

    Storage storage;

    @BeforeEach
    void openStorage() {
        this.storage = StorageFactory.MEMORY.open(this.dir);
    }

    @AfterEach
    void closeStorage() {
        this.storage.close();
    }

    @Test
    @DisplayName("모든 연산은 끝나면 lock을 놓는다")
    void everyOperationReleasesTheLockWhenItReturns() throws InterruptedException {
        final var clock = InstantSource.fixed(T0);
        final var leaked = new ArrayList<String>();
        final LeaseToken token;
        final MessageId id;
        storage.declare("dead", QueueOptions.defaults());
        this.recordIfLocked(leaked, "declare dead");
        storage.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
        this.recordIfLocked(leaked, "declare q");
        storage.declare("q", QueueOptions.defaults().deadLetterQueue("dead"));
        this.recordIfLocked(leaked, "redeclare q");
        storage.exists("q");
        this.recordIfLocked(leaked, "exists");
        storage.options("q");
        this.recordIfLocked(leaked, "options");
        storage.counts("q");
        this.recordIfLocked(leaked, "counts");
        id = storage.publish("q", List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of())), clock)
                .getFirst();
        this.recordIfLocked(leaked, "publish");
        token = requireNonNull(storage.pull("q", 1, LEASE, clock).token());
        this.recordIfLocked(leaked, "pull");
        storage.extend(token, List.of(id), LEASE, clock);
        this.recordIfLocked(leaked, "extend");
        storage.settle(token, List.of(new Disposition(id, Kind.ACK)), clock);
        this.recordIfLocked(leaked, "settle");
        storage.pull("q", 1, LEASE, clock, Duration.ZERO);
        this.recordIfLocked(leaked, "pull with wait");
        storage.delete("missing");
        this.recordIfLocked(leaked, "delete missing");
        storage.delete("q");
        this.recordIfLocked(leaked, "delete q");
        assertEquals(List.of(), leaked, "No operation should keep the lock after it returns.");
    }

    private void recordIfLocked(final List<String> leaked, final String operation) throws InterruptedException {
        final var done = new CountDownLatch(1);
        Thread.ofPlatform().daemon().start(() -> {
            storage.exists("q");
            done.countDown();
        });
        if (!done.await(2, TimeUnit.SECONDS)) {
            leaked.add(operation);
        }
    }

    @Test
    @DisplayName("변경 힌트는 wake하면 기다리던 스레드를 즉시 깨운다")
    void whenAChangeHintIsWokenItImmediatelyWakesTheWaitingThread() throws InterruptedException {
        final ChangeHint hint;
        final long seen;
        hint = storage.changeHint().orElseThrow();
        seen = hint.version();
        final var woke = new CountDownLatch(1);
        Thread.ofPlatform().start(() -> {
            try {
                hint.await(seen, Duration.ofSeconds(30));
                woke.countDown();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        Thread.sleep(Duration.ofMillis(100));
        hint.wake();
        assertTrue(woke.await(2, TimeUnit.SECONDS), "The operation should complete before the timeout.");
    }

    @Test
    @DisplayName("힌트는 이미 바뀐 버전을 보고 기다리면 바로 돌아온다")
    void theHintIsThatIfYouSeeTheAlreadyChangedVersionAndWaitItWillReturnImmediately() throws InterruptedException {
        final ChangeHint hint;
        final long seen;
        final long start;
        hint = storage.changeHint().orElseThrow();
        seen = hint.version();
        hint.wake();
        start = System.nanoTime();
        hint.await(seen, Duration.ofSeconds(30));
        assertTrue(
                Duration.ofNanos(System.nanoTime() - start).toMillis() < 1000, "To millis should be less than 1000.");
    }
}
