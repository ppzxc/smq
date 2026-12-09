package io.github.ppzxc.smq.nullboundary;

public final class Nulls {
    private Nulls() {}

    public static <T> T nullOf(final Class<T> type) {
        return type.cast(null);
    }
}
