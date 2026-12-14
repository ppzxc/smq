package io.github.ppzxc.smq.storage;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

public final class NewMessage {

    final byte @Nullable [] payload;

    final @Nullable Map<String, String> headers;

    private final Duration delay;

    public NewMessage(final byte[] payload, final Map<String, String> headers, final Duration delay) {
        this.payload = payload == null ? null : payload.clone();
        this.headers = headers == null ? null : Map.copyOf(headers);
        this.delay = Objects.requireNonNull(delay, "delay");
    }

    public NewMessage(final byte[] payload, final Map<String, String> headers) {
        this(payload, headers, Duration.ZERO);
    }

    public byte[] payload() {
        return Objects.requireNonNull(payload, "payload").clone();
    }

    public Map<String, String> headers() {
        return Objects.requireNonNull(headers, "headers");
    }

    public Duration delay() {
        return delay;
    }

    public @Nullable Instant availableAt(final Instant now) {
        return delay.isZero() ? null : now.plus(delay);
    }

    @Override
    public boolean equals(final Object obj) {
        return obj instanceof NewMessage other
                && Arrays.equals(payload, other.payload)
                && Objects.equals(headers, other.headers)
                && delay.equals(other.delay);
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(payload), headers, delay);
    }

    @Override
    public String toString() {
        return "NewMessage[payload=" + Arrays.toString(payload) + ", headers=" + headers + ", delay=" + delay + "]";
    }
}
