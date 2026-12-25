package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.ppzxc.smq.storage.StorageFactory;
import java.nio.file.Path;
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
}
