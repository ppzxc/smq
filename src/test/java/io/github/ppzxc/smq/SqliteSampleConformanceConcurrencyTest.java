package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;

final class SqliteSampleConformanceConcurrencyTest extends SmqConformanceConcurrencyTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample();
    }
}
