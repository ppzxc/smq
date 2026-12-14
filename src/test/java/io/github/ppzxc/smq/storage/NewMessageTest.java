package io.github.ppzxc.smq.storage;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullMap;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.OutgoingMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NewMessageTest {

    @Test
    void payloadIsCopiedAtConstruction() {
        final byte[] payload;
        final NewMessage message;
        payload = new byte[] {1, 2};
        message = NewMessage.of(payload, Map.of());
        payload[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Payload should match the expected value.");
    }

    @Test
    void payloadAccessorReturnsACopy() {
        final NewMessage message;
        final byte[] returned;
        message = NewMessage.of(new byte[] {1, 2}, Map.of());
        returned = message.payload();
        returned[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Payload should match the expected value.");
    }

    @Test
    void nullComponentsAreRejectedAtConstruction() {
        assertThrows(
                NullPointerException.class,
                () -> NewMessage.of(nullOf(byte[].class), Map.of()),
                "A null payload should fail at construction.");
        assertThrows(
                NullPointerException.class,
                () -> NewMessage.of(new byte[] {1}, nullMap()),
                "Null headers should fail at construction.");
        assertThrows(
                NullPointerException.class,
                () -> NewMessage.of(new byte[] {1}, Map.of(), nullOf(Duration.class)),
                "A null delay should fail at construction.");
    }

    @Test
    void headersAreCopiedAtConstruction() {
        final Map<String, String> headers;
        final NewMessage message;
        headers = new HashMap<>();
        headers.put("key", "original");
        message = NewMessage.of(new byte[] {1}, headers);
        headers.put("key", "changed");
        assertEquals(Map.of("key", "original"), message.headers(), "Headers should match the expected value.");
    }

    @Test
    void headersAccessorReturnsAnImmutableMap() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> message.headers().put("key", "changed"),
                "Headers should be immutable.");
    }

    @Test
    void equalContentHasSameEqualityAndHash() {
        final NewMessage first;
        final NewMessage second;
        first = NewMessage.of(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L));
        second = NewMessage.of(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L));
        assertEquals(first, second, "Messages should be equal.");
        assertEquals(first.hashCode(), second.hashCode(), "Hash codes should match.");
    }

    @Test
    void differentContentIsNotEqual() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(message, NewMessage.of(new byte[] {2}, Map.of("key", "value")), "Payloads should differ.");
        assertNotEquals(message, NewMessage.of(new byte[] {1}, Map.of("key", "other")), "Headers should differ.");
    }

    @Test
    void defaultDelayIsZero() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of());
        assertEquals(Duration.ZERO, message.delay(), "Default delay should be zero.");
    }

    @Test
    void differentDelayIsNotEqual() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(
                message,
                NewMessage.of(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L)),
                "Messages with different delays should not be equal.");
    }

    @Test
    void unrelatedTypeIsNotEqual() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(message, new Object(), "A message should not equal an unrelated type.");
    }

    @Test
    void fromOutgoingMessagePreservesTheSnapshot() {
        final byte[] payload;
        final OutgoingMessage outgoing;
        final NewMessage message;
        payload = new byte[] {1, 2};
        outgoing = new OutgoingMessage(payload, Map.of("key", "value"), Duration.ofSeconds(1L));
        message = NewMessage.from(outgoing);
        payload[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Payload should match the outgoing snapshot.");
        assertEquals(Map.of("key", "value"), message.headers(), "Headers should match the outgoing snapshot.");
        assertEquals(Duration.ofSeconds(1L), message.delay(), "Delay should match the outgoing snapshot.");
        final byte[] exposed;
        exposed = message.payload();
        exposed[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Exposed payload should not change the message.");
    }

    @Test
    void withHeadersKeepsPayloadAndReplacesHeaders() {
        final Map<String, String> headers;
        final NewMessage original;
        final NewMessage derived;
        headers = new HashMap<>();
        headers.put("key", "derived");
        original = NewMessage.of(new byte[] {1, 2}, Map.of("key", "original"), Duration.ofSeconds(2L));
        derived = original.withHeaders(headers);
        headers.put("key", "changed");
        assertArrayEquals(new byte[] {1, 2}, derived.payload(), "Derived payload should match the original.");
        assertEquals(Map.of("key", "original"), original.headers(), "Original headers should be unchanged.");
        assertEquals(Map.of("key", "derived"), derived.headers(), "Derived headers should use the new values.");
        assertEquals(Duration.ofSeconds(2L), derived.delay(), "Derived delay should be preserved.");
    }

    @Test
    void toMessageCopiesPayloadAndHeaders() {
        final NewMessage message;
        final Message converted;
        final byte[] exposed;
        message = NewMessage.of(new byte[] {1, 2}, Map.of("key", "value"));
        converted = message.toMessage(new MessageId(1L), 3, Instant.EPOCH);
        exposed = converted.payload();
        exposed[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, converted.payload(), "Converted payload should be immutable.");
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Source payload should be unchanged.");
        assertEquals(Map.of("key", "value"), converted.headers(), "Converted headers should match.");
    }

    @Test
    void toStringDescribesTheContent() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertTrue(message.toString().contains("key"), "String should contain the headers.");
        assertTrue(message.toString().contains("value"), "String should contain the headers.");
    }
}
