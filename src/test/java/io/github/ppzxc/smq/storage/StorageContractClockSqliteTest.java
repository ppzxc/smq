package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(1)
class StorageContractClockSqliteTest extends StorageContractClockTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew();
    }
}
