package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullMap;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MessageTest {

    private static final Instant PUBLISHED_AT = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void inputPayloadMutationDoesNotChangeTheMessage() {
        final byte[] input;
        final Message message;
        input = new byte[] {1, 2};
        message = new Message(new MessageId(1L), Payload.copyOf(input), Map.of(), 0, PUBLISHED_AT);
        input[0] = 9;
        assertArrayEquals(
                new byte[] {1, 2}, message.payload().toByteArray(), "Input mutation must not change the message.");
    }

    @Test
    void outputPayloadMutationDoesNotChangeTheMessage() {
        final Message message;
        final byte[] exposed;
        message = new Message(new MessageId(1L), Payload.copyOf(new byte[] {1, 2}), Map.of(), 0, PUBLISHED_AT);
        exposed = message.payload().toByteArray();
        exposed[1] = 9;
        assertArrayEquals(
                new byte[] {1, 2}, message.payload().toByteArray(), "Output mutation must not change the message.");
    }

    @Test
    void headersAreCopiedAtConstruction() {
        final Map<String, String> headers;
        final Message message;
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new Message(new MessageId(1L), Payload.copyOf(new byte[] {1}), headers, 0, PUBLISHED_AT);
        headers.put("key", "changed");
        assertEquals(Map.of("key", "original"), message.headers(), "Headers should match the expected value.");
    }

    @Test
    void headersAccessorReturnsAnImmutableMap() {
        final Message message;
        message = message();
        assertThrows(
                UnsupportedOperationException.class,
                () -> message.headers().put("key", "changed"),
                "Headers should be immutable.");
    }

    @Test
    void nullIdIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new Message(nullOf(MessageId.class), Payload.empty(), Map.of(), 0, PUBLISHED_AT),
                "A message id is required.");
    }

    @Test
    void nullPayloadIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new Message(new MessageId(1L), nullOf(Payload.class), Map.of(), 0, PUBLISHED_AT),
                "A payload is required.");
    }

    @Test
    void nullHeadersAreRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new Message(new MessageId(1L), Payload.empty(), nullMap(), 0, PUBLISHED_AT),
                "Headers are required.");
    }

    @Test
    void nullPublishedAtIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new Message(new MessageId(1L), Payload.empty(), Map.of(), 0, nullOf(Instant.class)),
                "A published timestamp is required.");
    }

    @Test
    void equalContentIsEqual() {
        assertEquals(message(), message(), "Messages with equal content should be equal.");
    }

    @Test
    void equalContentHasSameHashCode() {
        assertEquals(message().hashCode(), message().hashCode(), "Equal messages should have the same hash code.");
    }

    @Test
    void differentPayloadIsNotEqual() {
        assertNotEquals(
                message(),
                new Message(new MessageId(1L), Payload.copyOf(new byte[] {2}), Map.of("key", "value"), 3, PUBLISHED_AT),
                "Payloads should differ.");
    }

    @Test
    void differentIdIsNotEqual() {
        assertNotEquals(
                message(),
                new Message(new MessageId(2L), Payload.copyOf(new byte[] {1}), Map.of("key", "value"), 3, PUBLISHED_AT),
                "Ids should differ.");
    }

    @Test
    void differentHeadersAreNotEqual() {
        assertNotEquals(
                message(),
                new Message(new MessageId(1L), Payload.copyOf(new byte[] {1}), Map.of("key", "other"), 3, PUBLISHED_AT),
                "Headers should differ.");
    }

    @Test
    void differentDeliveryCountIsNotEqual() {
        assertNotEquals(
                message(),
                new Message(new MessageId(1L), Payload.copyOf(new byte[] {1}), Map.of("key", "value"), 4, PUBLISHED_AT),
                "Delivery counts should differ.");
    }

    @Test
    void differentPublishedAtIsNotEqual() {
        assertNotEquals(
                message(),
                new Message(
                        new MessageId(1L),
                        Payload.copyOf(new byte[] {1}),
                        Map.of("key", "value"),
                        3,
                        PUBLISHED_AT.plusSeconds(1L)),
                "Published timestamps should differ.");
    }

    private static Message message() {
        return new Message(new MessageId(1L), Payload.copyOf(new byte[] {1}), Map.of("key", "value"), 3, PUBLISHED_AT);
    }
}
