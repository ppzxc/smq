package io.github.ppzxc.smq;

public final class Nulls {
    private Nulls() {}

    @SuppressWarnings({"NullAway", "TypeParameterUnusedInFormals"})
    public static <T> T nullValue() {
        return null;
    }
}
