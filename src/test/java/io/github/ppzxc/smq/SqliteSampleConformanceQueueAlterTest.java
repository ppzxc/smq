package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

class SqliteSampleConformanceQueueAlterTest extends SmqConformanceQueueAlterTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
