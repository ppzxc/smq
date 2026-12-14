package io.github.ppzxc.smq.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NewMessageTest {

    @Test
    void payloadIsCopiedAtConstruction() {
        final byte[] payload;
        final NewMessage message;
        payload = new byte[] {1, 2};
        message = new NewMessage(payload, Map.of());
        payload[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Payload should match the expected value.");
    }

    @Test
    void payloadAccessorReturnsACopy() {
        final NewMessage message;
        final byte[] returned;
        message = new NewMessage(new byte[] {1, 2}, Map.of());
        returned = message.payload();
        returned[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Payload should match the expected value.");
    }

    @Test
    void headersAreCopiedAtConstruction() {
        final Map<String, String> headers;
        final NewMessage message;
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new NewMessage(new byte[] {1}, headers);
        headers.put("key", "changed");
        assertEquals(Map.of("key", "original"), message.headers(), "Headers should match the expected value.");
    }

    @Test
    void headersAccessorReturnsAnImmutableMap() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of("key", "value"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> message.headers().put("key", "changed"),
                "Headers should be immutable.");
    }

    @Test
    void equalContentHasSameEqualityAndHash() {
        final NewMessage first;
        final NewMessage second;
        first = new NewMessage(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L));
        second = new NewMessage(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L));
        assertEquals(first, second, "Messages should be equal.");
        assertEquals(first.hashCode(), second.hashCode(), "Hash codes should match.");
    }

    @Test
    void differentContentIsNotEqual() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(message, new NewMessage(new byte[] {2}, Map.of("key", "value")), "Payloads should differ.");
        assertNotEquals(message, new NewMessage(new byte[] {1}, Map.of("key", "other")), "Headers should differ.");
    }

    @Test
    void defaultDelayIsZero() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of());
        assertEquals(Duration.ZERO, message.delay(), "Default delay should be zero.");
    }

    @Test
    void differentDelayIsNotEqual() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(
                message,
                new NewMessage(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L)),
                "Messages with different delays should not be equal.");
    }

    @Test
    void unrelatedTypeIsNotEqual() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(message, new Object(), "A message should not equal an unrelated type.");
    }

    @Test
    void toStringDescribesTheContent() {
        final NewMessage message;
        message = new NewMessage(new byte[] {1}, Map.of("key", "value"));
        assertTrue(message.toString().contains("key"), "String should contain the headers.");
        assertTrue(message.toString().contains("value"), "String should contain the headers.");
    }
}
