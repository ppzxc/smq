package io.github.ppzxc.smq.nullboundary;

import java.util.Map;

public final class Nulls {
    private Nulls() {}

    public static <T> T nullOf(final Class<T> type) {
        return type.cast(null);
    }

    public static <K, V> Map<K, V> nullMap() {
        return null;
    }
}
