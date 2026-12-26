package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.storage.ChangeHint;
import io.github.ppzxc.smq.storage.StorageFactory;
import io.github.ppzxc.smq.storage.memory.MemoryStorage;
import java.nio.file.Path;
import java.time.Duration;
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
}
