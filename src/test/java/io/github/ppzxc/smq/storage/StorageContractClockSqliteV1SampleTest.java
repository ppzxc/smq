package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(1)
class StorageContractClockSqliteV1SampleTest extends StorageContractClockTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
