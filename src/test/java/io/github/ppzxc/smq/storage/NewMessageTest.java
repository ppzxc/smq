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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
    void nullPayloadIsRejectedAtConstruction() {
        assertThrows(
                NullPointerException.class,
                () -> NewMessage.of(nullOf(byte[].class), Map.of()),
                "A null payload should fail at construction.");
    }

    @Test
    void nullHeadersAreRejectedAtConstruction() {
        assertThrows(
                NullPointerException.class,
                () -> NewMessage.of(new byte[] {1}, nullMap()),
                "Null headers should fail at construction.");
    }

    @Test
    void nullDelayIsRejectedAtConstruction() {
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
    void equalContentIsEqual() {
        final NewMessage first;
        final NewMessage second;
        first = delayedMessage();
        second = delayedMessage();
        assertEquals(first, second, "Messages should be equal.");
    }

    @Test
    void equalContentHasSameHash() {
        final NewMessage first;
        final NewMessage second;
        first = delayedMessage();
        second = delayedMessage();
        assertEquals(first.hashCode(), second.hashCode(), "Hash codes should match.");
    }

    @Test
    void differentPayloadIsNotEqual() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertNotEquals(message, NewMessage.of(new byte[] {2}, Map.of("key", "value")), "Payloads should differ.");
    }

    @Test
    void differentHeadersAreNotEqual() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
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
        assertEquals(
                NewMessage.of(new byte[] {1, 2}, Map.of("key", "value"), Duration.ofSeconds(1L)),
                message,
                "Payload, headers, and delay should match the outgoing snapshot.");
    }

    @Test
    void fromOutgoingMessageExposesAPayloadCopy() {
        final NewMessage message;
        final byte[] exposed;
        message =
                NewMessage.from(new OutgoingMessage(new byte[] {1, 2}, Map.of("key", "value"), Duration.ofSeconds(1L)));
        exposed = message.payload();
        exposed[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Exposed payload should not change the message.");
    }

    @Test
    void withHeadersKeepsPayloadAndReplacesHeaders() {
        final NewMessage derived;
        derived = deriveThenMutateHeaders(originalMessage());
        assertEquals(
                NewMessage.of(new byte[] {1, 2}, Map.of("key", "derived"), Duration.ofSeconds(2L)),
                derived,
                "Derived payload should match the original, derived headers should use the new values, "
                        + "and derived delay should be preserved.");
    }

    @Test
    void withHeadersLeavesTheOriginalUnchanged() {
        final NewMessage original;
        original = originalMessage();
        deriveThenMutateHeaders(original);
        assertEquals(Map.of("key", "original"), original.headers(), "Original headers should be unchanged.");
    }

    @Test
    void toMessageExposesAPayloadCopy() {
        final Message converted;
        converted = convertThenMutateExposedPayload(NewMessage.of(new byte[] {1, 2}, Map.of("key", "value")));
        assertArrayEquals(new byte[] {1, 2}, converted.payload(), "Converted payload should be immutable.");
    }

    @Test
    void toMessageLeavesTheSourcePayloadUnchanged() {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1, 2}, Map.of("key", "value"));
        convertThenMutateExposedPayload(message);
        assertArrayEquals(new byte[] {1, 2}, message.payload(), "Source payload should be unchanged.");
    }

    @Test
    void toMessageCopiesTheHeaders() {
        final Message converted;
        converted = convertThenMutateExposedPayload(NewMessage.of(new byte[] {1, 2}, Map.of("key", "value")));
        assertEquals(Map.of("key", "value"), converted.headers(), "Converted headers should match.");
    }

    @ParameterizedTest
    @ValueSource(strings = {"key", "value"})
    void toStringDescribesTheContent(final String header) {
        final NewMessage message;
        message = NewMessage.of(new byte[] {1}, Map.of("key", "value"));
        assertTrue(message.toString().contains(header), "String should contain the headers.");
    }

    private static NewMessage delayedMessage() {
        return NewMessage.of(new byte[] {1}, Map.of("key", "value"), Duration.ofSeconds(1L));
    }

    private static NewMessage originalMessage() {
        return NewMessage.of(new byte[] {1, 2}, Map.of("key", "original"), Duration.ofSeconds(2L));
    }

    private static NewMessage deriveThenMutateHeaders(final NewMessage original) {
        final Map<String, String> headers;
        final NewMessage derived;
        headers = new HashMap<>();
        headers.put("key", "derived");
        derived = original.withHeaders(headers);
        headers.put("key", "changed");
        return derived;
    }

    private static Message convertThenMutateExposedPayload(final NewMessage message) {
        final Message converted;
        final byte[] exposed;
        converted = message.toMessage(new MessageId(1L), 3, Instant.EPOCH);
        exposed = converted.payload();
        exposed[0] = 9;
        return converted;
    }
}
