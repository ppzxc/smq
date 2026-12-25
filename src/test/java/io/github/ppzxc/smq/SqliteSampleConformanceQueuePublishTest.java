package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

class SqliteSampleConformanceQueuePublishTest extends SmqConformanceQueuePublishTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
