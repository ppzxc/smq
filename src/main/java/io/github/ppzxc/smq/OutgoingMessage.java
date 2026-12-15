package io.github.ppzxc.smq;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

public record OutgoingMessage(Payload payload, Map<String, String> headers, Duration delay) {

    public OutgoingMessage {
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(headers, "headers");
        headers = Map.copyOf(headers);
        headers.forEach((key, value) -> {
            if (!StandardCharsets.UTF_8.newEncoder().canEncode(key)
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
                throw new IllegalArgumentException("headers must be valid UTF-8 strings");
            }
        });
        delay = Validation.messageDelay(delay);
    }

    public OutgoingMessage(final Payload payload, final Map<String, String> headers) {
        this(payload, headers, Duration.ZERO);
    }

    public static OutgoingMessage of(final byte[] payload) {
        return new OutgoingMessage(Payload.copyOf(payload), Map.of());
    }

    public OutgoingMessage withHeaders(final Map<String, String> headers) {
        return new OutgoingMessage(payload, headers, delay);
    }

    public OutgoingMessage withDelay(final Duration delay) {
        return new OutgoingMessage(payload, headers, Validation.positive(delay, "delay"));
    }
}
