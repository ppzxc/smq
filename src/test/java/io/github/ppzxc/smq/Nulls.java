package io.github.ppzxc.smq;

public final class Nulls {
    private Nulls() {}

    @SuppressWarnings("NullAway")
    public static <T> T nullValue() {
        return null;
    }
}
