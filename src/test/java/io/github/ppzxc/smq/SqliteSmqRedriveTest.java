package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import org.junit.jupiter.api.Timeout;

@Timeout(60L)
class SqliteSmqRedriveTest extends SmqConformanceRedriveTest {

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew();
    }
}
