package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

class SqliteSampleConformanceExtendTest extends SmqConformanceExtendTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
