package io.github.ppzxc.smq.nullboundary;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.NullUnmarked;

@NullUnmarked
public final class Nulls {
    private Nulls() {}

    public static <T> T nullOf(final Class<T> type) {
        return type.cast(null);
    }

    public static <K, V> Map<K, V> nullMap() {
        return new AtomicReference<Map<K, V>>().get();
    }
}
