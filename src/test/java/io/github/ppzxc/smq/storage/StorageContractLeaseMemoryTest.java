package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(1)
class StorageContractLeaseMemoryTest extends StorageContractLeaseTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }
}
