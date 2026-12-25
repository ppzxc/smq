package io.github.ppzxc.smq.storage;

import org.junit.jupiter.api.Order;

@Order(2)
class StorageContractDeadLetterSqliteV1SampleTest extends StorageContractDeadLetterTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
