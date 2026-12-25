package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
class SqliteSmqSingleActiveConsumerTest extends SmqConformanceSingleActiveConsumerTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew();
    }
}
