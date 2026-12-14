package io.github.ppzxc.smq.storage;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

public final class NewMessage {

    private final byte[] payload;

    private final Map<String, String> headers;

    private final Duration delay;

    private NewMessage(
            final byte[] payload, final Map<String, String> headers, final Duration delay, final boolean owned) {
        this.payload =
                owned ? payload : Objects.requireNonNull(payload, "payload").clone();
        this.headers = owned ? headers : Map.copyOf(Objects.requireNonNull(headers, "headers"));
        this.delay = Objects.requireNonNull(delay, "delay");
    }

    private NewMessage(final byte[] payload, final Map<String, String> headers, final Duration delay) {
        this(payload, headers, delay, false);
    }

    public static NewMessage of(final byte[] payload, final Map<String, String> headers, final Duration delay) {
        return new NewMessage(payload, headers, delay);
    }

    public static NewMessage of(final byte[] payload, final Map<String, String> headers) {
        return of(payload, headers, Duration.ZERO);
    }

    public static NewMessage from(final OutgoingMessage message) {
        Objects.requireNonNull(message, "message");
        return new NewMessage(message.payload(), message.headers(), message.delay(), true);
    }

    public byte[] payload() {
        return this.payload.clone();
    }

    public Map<String, String> headers() {
        return Collections.unmodifiableMap(this.headers);
    }

    public Duration delay() {
        return this.delay;
    }

    public @Nullable Instant availableAt(final Instant now) {
        return this.delay.isZero() ? null : now.plus(this.delay);
    }

    public Message toMessage(final MessageId id, final int deliveryCount, final Instant publishedAt) {
        return new Message(id, this.payload, this.headers, deliveryCount, publishedAt);
    }

    public NewMessage withHeaders(final Map<String, String> headers) {
        return new NewMessage(this.payload, Map.copyOf(Objects.requireNonNull(headers, "headers")), this.delay, true);
    }

    @Override
    public boolean equals(final Object obj) {
        return obj instanceof NewMessage other
                && Arrays.equals(this.payload, other.payload)
                && this.headers.equals(other.headers)
                && this.delay.equals(other.delay);
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(this.payload), this.headers, this.delay);
    }

    @Override
    public String toString() {
        return "NewMessage[payload=" + Arrays.toString(this.payload) + ", headers=" + this.headers + ", delay="
                + this.delay + "]";
    }
}
