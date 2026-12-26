package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

class SqliteSampleConformanceCapacityTest extends SmqConformanceCapacityTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
