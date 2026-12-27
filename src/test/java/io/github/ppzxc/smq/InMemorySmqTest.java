package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.storage.ChangeHint;
import io.github.ppzxc.smq.storage.Storage;
import io.github.ppzxc.smq.storage.StorageFactory;
import io.github.ppzxc.smq.storage.memory.MemoryStorage;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class InMemorySmqTest extends SmqConformanceFixture {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }

    @Test
    @DisplayName("인메모리 저장소는 스냅샷을 지원하지 않는다")
    void inMemoryStorageDoesNotSupportSnapshots() {
        try (Smq smq = Smq.inMemory().open()) {
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> smq.snapshot(dir.resolve("snap.db")),
                    "Snapshot should throw UnsupportedOperationException.");
        }
    }

    @Test
    @DisplayName("스냅샷 대상은 null일 수 없다")
    void snapshotTargetMustNotBeNull() {
        try (Smq smq = Smq.inMemory().open()) {
            assertThrows(
                    NullPointerException.class, () -> smq.snapshot(nullOf(Path.class)), "Snapshot should reject null.");
        }
    }

    @Test
    @DisplayName("alter는 기다리는 소비자를 깨운다")
    void alterWakesWaitingConsumers() {
        final MemoryStorage storage;
        final ChangeHint hint;
        final long before;
        storage = new MemoryStorage();
        hint = storage.changeHint().orElseThrow();
        try (Smq smq = new DefaultSmq(storage, this.clock, Duration.ofSeconds(10L))) {
            smq.declare("q", QueueOptions.defaults());
            before = hint.version();
            smq.alter("q", QueueOptions.defaults());
            assertTrue(hint.version() > before, "Altering a queue should wake waiting consumers.");
        }
    }

    @Test
    @DisplayName("큐를 조회하거나 바꾸거나 비운 뒤에 다른 스레드가 저장소를 쓸 수 있다")
    void administrativeOperationsReleaseTheStorage() throws InterruptedException {
        try (Storage storage = new MemoryStorage()) {
            final List<Runnable> operations;
            storage.declare("q", QueueOptions.defaults());
            operations = List.of(
                    () -> storage.alter("q", QueueOptions.defaults()),
                    storage::queues,
                    () -> storage.oldestReadyPublishedAt("q"),
                    () -> storage.purge("q"),
                    () -> storage.exists("q"));
            for (final Runnable operation : operations) {
                final Thread caller;
                caller = Thread.ofPlatform().daemon().start(operation);
                assertTrue(
                        caller.join(Duration.ofSeconds(10L)), "The previous operation should have released the lock.");
            }
        }
    }
}
