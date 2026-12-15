package io.github.ppzxc.smq;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public record Message(
        MessageId id, Payload payload, Map<String, String> headers, int deliveryCount, Instant publishedAt) {

    public Message {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(payload, "payload");
        headers = Map.copyOf(headers);
        Objects.requireNonNull(publishedAt, "publishedAt");
    }
}
