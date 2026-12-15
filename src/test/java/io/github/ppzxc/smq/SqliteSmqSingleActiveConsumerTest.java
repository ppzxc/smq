package io.github.ppzxc.smq;

import io.github.ppzxc.smq.storage.StorageFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60L)
@ParameterizedClass
@EnumSource(Durability.class)
class SqliteSmqSingleActiveConsumerTest extends SmqConformanceSingleActiveConsumerTest {

    @Parameter
    Durability durability = Durability.POWER_LOSS;

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteNew(this.durability);
    }
}
