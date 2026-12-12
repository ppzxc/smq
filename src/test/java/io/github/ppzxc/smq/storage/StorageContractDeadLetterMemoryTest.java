package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(2)
class StorageContractDeadLetterMemoryTest extends StorageContractDeadLetterTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.MEMORY;
    }
}
