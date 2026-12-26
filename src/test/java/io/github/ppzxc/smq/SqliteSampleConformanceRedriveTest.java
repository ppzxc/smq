package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

class SqliteSampleConformanceRedriveTest extends SmqConformanceRedriveTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
