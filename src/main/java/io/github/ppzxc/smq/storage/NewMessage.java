package io.github.ppzxc.smq.storage;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

public class NewMessage {

    private final byte[] payload;

    private final Map<String, String> headers;

    private final Duration delay;

    private NewMessage(final byte[] payload, final Map<String, String> headers, final Duration delay) {
        this.payload = payload;
        this.headers = headers;
        this.delay = delay;
    }

    public static NewMessage of(final byte[] payload, final Map<String, String> headers, final Duration delay) {
        return new Owned(
                Objects.requireNonNull(payload, "payload").clone(),
                Map.copyOf(Objects.requireNonNull(headers, "headers")),
                Objects.requireNonNull(delay, "delay"));
    }

    public static NewMessage of(final byte[] payload, final Map<String, String> headers) {
        return of(payload, headers, Duration.ZERO);
    }

    public static NewMessage from(final OutgoingMessage message) {
        Objects.requireNonNull(message, "message");
        return new Owned(message.payload(), message.headers(), message.delay());
    }

    public byte[] payload() {
        return this.payload.clone();
    }

    public Map<String, String> headers() {
        return Objects.requireNonNull(this.headers, "headers");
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
        return new Owned(this.payload, Map.copyOf(Objects.requireNonNull(headers, "headers")), this.delay);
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

    private static final class Owned extends NewMessage {

        Owned(final byte[] payload, final Map<String, String> headers, final Duration delay) {
            super(payload, headers, delay);
        }
    }
}
