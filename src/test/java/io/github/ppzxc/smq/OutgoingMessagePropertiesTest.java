package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullMap;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class OutgoingMessagePropertiesTest {

    @Property
    void payloadIsCopiedOnInputAndOutput(@ForAll("payloads") final byte[] payload) {
        final byte[] input;
        final byte[] original;
        final OutgoingMessage message;
        final byte[] returned;
        input = Arrays.copyOf(payload, payload.length + 1);
        original = input.clone();
        message = OutgoingMessage.of(input);
        assertNotSame(input, message.payload().toByteArray(), "The payload accessor must return a copy.");
        assertEquals(Payload.copyOf(original), message.payload(), "Payload content should match the input.");
        input[0] = (byte) (input[0] + 1);
        assertArrayEquals(original, message.payload().toByteArray(), "Mutating the input must not change the message.");
        returned = message.payload().toByteArray();
        returned[0] = (byte) (returned[0] + 1);
        assertArrayEquals(
                original,
                message.payload().toByteArray(),
                "Mutating the returned payload must not change the message.");
    }

    @Test
    void emptyPayloadIsValid() {
        assertEquals(Payload.empty(), OutgoingMessage.of(new byte[0]).payload(), "An empty payload is valid.");
    }

    @Test
    void nullByteArrayPayloadIsRejected() {
        assertThrows(
                NullPointerException.class, () -> OutgoingMessage.of(nullOf(byte[].class)), "A payload is required.");
    }

    @Test
    void nullPayloadObjectIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new OutgoingMessage(nullOf(Payload.class), Map.of()),
                "A payload is required.");
    }

    @Test
    void headersAreCopiedAtConstruction() {
        final Map<String, String> headers;
        final OutgoingMessage message;
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), headers);
        headers.put("key", "changed");
        assertEquals(Map.of("key", "original"), message.headers(), "Headers should match the expected value.");
    }

    @Test
    void headersAccessorReturnsAnImmutableMap() {
        final OutgoingMessage message;
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> message.headers().put("key", "changed"),
                "Headers should be immutable.");
    }

    @Test
    void nullHeadersAreRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new OutgoingMessage(Payload.empty(), nullMap()),
                "Headers are required.");
    }

    @Test
    void defaultDelayIsZero() {
        final OutgoingMessage message;
        message = OutgoingMessage.of(new byte[] {1});
        assertEquals(Duration.ZERO, message.delay(), "Default delay should be zero.");
    }

    @Test
    void nullDelayIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.empty(), Map.of(), nullOf(Duration.class)),
                "A null delay should fail at construction.");
    }

    @Test
    void equalContentIsEqual() {
        final OutgoingMessage first;
        final OutgoingMessage second;
        first = delayedMessage();
        second = delayedMessage();
        assertEquals(first, second, "Messages should be equal.");
    }

    @Test
    void equalContentHasSameHash() {
        final OutgoingMessage first;
        final OutgoingMessage second;
        first = delayedMessage();
        second = delayedMessage();
        assertEquals(first.hashCode(), second.hashCode(), "Hash codes should match.");
    }

    @Test
    void differentPayloadIsNotEqual() {
        final OutgoingMessage message;
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"));
        assertNotEquals(
                message,
                new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of("key", "value")),
                "Payloads should differ.");
    }

    @Test
    void differentHeadersAreNotEqual() {
        final OutgoingMessage message;
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"));
        assertNotEquals(
                message,
                new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "other")),
                "Headers should differ.");
    }

    @Test
    void differentDelayIsNotEqual() {
        final OutgoingMessage message;
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"));
        assertNotEquals(
                message,
                new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"), Duration.ofSeconds(1L)),
                "Messages with different delays should not be equal.");
    }

    @Test
    void unrelatedTypeIsNotEqual() {
        final OutgoingMessage message;
        message = new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"));
        assertNotEquals(message, new Object(), "A message should not equal an unrelated type.");
    }

    @Test
    void withHeadersKeepsPayload() {
        final OutgoingMessage derived;
        derived = delayedMessage().withHeaders(Map.of("key", "derived"));
        assertEquals(Payload.copyOf(new byte[] {1}), derived.payload(), "Payload should be preserved.");
    }

    @Test
    void withHeadersKeepsDelay() {
        final OutgoingMessage derived;
        derived = delayedMessage().withHeaders(Map.of("key", "derived"));
        assertEquals(Duration.ofSeconds(1L), derived.delay(), "Delay should be preserved.");
    }

    @Test
    void withHeadersReplacesHeadersAndCopiesThem() {
        final OutgoingMessage derived;
        final Map<String, String> headers;
        headers = new HashMap<>();
        headers.put("key", "derived");
        derived = delayedMessage().withHeaders(headers);
        headers.put("key", "changed");
        assertEquals(Map.of("key", "derived"), derived.headers(), "Headers should use the derived values.");
    }

    @Test
    void withHeadersLeavesTheOriginalUnchanged() {
        final OutgoingMessage original;
        final OutgoingMessage derived;
        original = delayedMessage();
        derived = original.withHeaders(Map.of("key", "derived"));
        assertEquals(
                Map.of("key", "value"),
                original.headers(),
                "Original headers should be unchanged after deriving " + derived.headers() + ".");
    }

    @Test
    void withDelayKeepsPayload() {
        final OutgoingMessage derived;
        derived = delayedMessage().withDelay(Duration.ofSeconds(5L));
        assertEquals(Payload.copyOf(new byte[] {1}), derived.payload(), "Payload should be preserved.");
    }

    @Test
    void withDelayKeepsHeaders() {
        final OutgoingMessage derived;
        derived = delayedMessage().withDelay(Duration.ofSeconds(5L));
        assertEquals(Map.of("key", "value"), derived.headers(), "Headers should be preserved.");
    }

    @Test
    void withDelayReplacesDelay() {
        final OutgoingMessage derived;
        derived = delayedMessage().withDelay(Duration.ofSeconds(5L));
        assertEquals(Duration.ofSeconds(5L), derived.delay(), "Delay should be replaced.");
    }

    @Test
    void withDelayLeavesTheOriginalUnchanged() {
        final OutgoingMessage original;
        final OutgoingMessage derived;
        original = delayedMessage();
        derived = original.withDelay(Duration.ofSeconds(5L));
        assertEquals(
                Duration.ofSeconds(1L),
                original.delay(),
                "Original delay should be unchanged after deriving " + derived.delay() + ".");
    }

    @Test
    void withDelayRejectsNonPositiveDelay() {
        final OutgoingMessage message;
        message = delayedMessage();
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(message.withDelay(Duration.ZERO), "Non-positive delay should be rejected."),
                "A non-positive delay should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 발행 지연은 거부한다")
    void delaysLongerThanCenturyAreRejected() {
        final Duration tooLong;
        tooLong = Duration.ofDays(36_500L).plusNanos(1L);
        assertAll(
                () -> assertThrows(
                        IllegalArgumentException.class,
                        () -> assertNotNull(
                                delayedMessage().withDelay(tooLong),
                                "With delay should throw IllegalArgumentException."),
                        "With delay should throw IllegalArgumentException."),
                () -> assertThrows(
                        IllegalArgumentException.class,
                        () -> new OutgoingMessage(Payload.empty(), Map.of(), tooLong),
                        "A delay longer than 100 years should be rejected."));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "PT-1S")
    @DisplayName("지연과 리스 시간은 양수여야 한다 — 메시지 지연")
    void messageDelayMustBePositive(final Duration bad) {
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(delayedMessage().withDelay(bad), "A non-positive delay should be rejected."),
                String.valueOf(bad));
    }

    @ParameterizedTest
    @ValueSource(strings = {"key", "value"})
    void stringFormDescribesTheContent(final String header) {
        final OutgoingMessage message;
        message = delayedMessage();
        assertTrue(message.toString().contains(header), "String should contain the headers.");
    }

    @Test
    void stringFormContainsThePayloadSize() {
        final OutgoingMessage message;
        message = delayedMessage();
        assertTrue(message.toString().contains("Payload[size=1]"), "String should contain the payload size.");
    }

    private static OutgoingMessage delayedMessage() {
        return new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("key", "value"), Duration.ofSeconds(1L));
    }

    @Provide
    Arbitrary<byte[]> payloads() {
        return Arbitraries.bytes().array(byte[].class).ofMaxSize(4096);
    }
}
