package io.github.ppzxc.smq.storage;

import io.github.ppzxc.smq.Durability;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

@ParameterizedClass
@EnumSource(Durability.class)
@Order(2)
class StorageContractDeadLetterSqliteV1SampleTest extends StorageContractDeadLetterTest {

    @Parameter
    Durability durability = Durability.POWER_LOSS;

    @Override
    StorageFactory factory() {
        return StorageFactory.sqliteV1Sample(durability);
    }
}
