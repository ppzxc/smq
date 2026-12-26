package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
class InMemorySmqQueueAlterTest extends SmqConformanceQueueAlterTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }
}
