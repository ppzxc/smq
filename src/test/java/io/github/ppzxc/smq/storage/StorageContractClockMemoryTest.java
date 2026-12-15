package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(1)
class StorageContractClockMemoryTest extends StorageContractClockTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }
}
