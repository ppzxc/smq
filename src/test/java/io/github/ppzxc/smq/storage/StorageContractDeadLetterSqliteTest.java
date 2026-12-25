package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(2)
class StorageContractDeadLetterSqliteTest extends StorageContractDeadLetterTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew();
    }
}
