package io.github.ppzxc.smq;

import java.util.Arrays;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

public final class Payload {

    private static final Payload EMPTY = new Payload(new byte[0]);

    private final byte[] bytes;

    private Payload(final byte[] bytes) {
        this.bytes = bytes.clone();
    }

    public static Payload copyOf(final byte[] bytes) {
        return new Payload(Objects.requireNonNull(bytes, "payload"));
    }

    public static Payload empty() {
        return EMPTY;
    }

    public byte[] toByteArray() {
        return bytes.clone();
    }

    public int size() {
        return bytes.length;
    }

    @Override
    public boolean equals(final @Nullable Object obj) {
        return obj instanceof Payload other && Arrays.equals(bytes, other.bytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
        return "Payload[size=" + bytes.length + "]";
    }
}
