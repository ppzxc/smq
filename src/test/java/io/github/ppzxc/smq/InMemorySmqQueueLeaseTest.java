package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
class InMemorySmqQueueLeaseTest extends SmqConformanceQueueLeaseTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }
}
