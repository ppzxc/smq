package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class PayloadTest {

    @Test
    void inputArrayIsCopiedAtConstruction() {
        final byte[] input;
        final Payload payload;
        input = new byte[] {1, 2};
        payload = Payload.copyOf(input);
        input[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, payload.toByteArray(), "Input mutation must not change the payload.");
    }

    @Test
    void accessorReturnsACopy() {
        final Payload payload;
        final byte[] returned;
        final byte[] second;
        payload = Payload.copyOf(new byte[] {1, 2});
        returned = payload.toByteArray();
        second = payload.toByteArray();
        assertNotSame(returned, second, "The payload accessor must return a copy.");
    }

    @Test
    void outputMutationDoesNotChangeThePayload() {
        final Payload payload;
        final byte[] returned;
        payload = Payload.copyOf(new byte[] {1, 2});
        returned = payload.toByteArray();
        returned[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, payload.toByteArray(), "Output mutation must not change the payload.");
    }

    @Test
    void emptyPayloadHasSizeZero() {
        assertEquals(0, Payload.empty().size(), "An empty payload has size zero.");
    }

    @Test
    void emptyPayloadHasNoBytes() {
        assertArrayEquals(new byte[0], Payload.empty().toByteArray(), "An empty payload has no bytes.");
    }

    @Test
    void nullPayloadIsRejected() {
        assertThrows(NullPointerException.class, () -> Payload.copyOf(nullOf(byte[].class)), "A payload is required.");
    }

    @Test
    void sizeReportsByteLength() {
        assertEquals(3, Payload.copyOf(new byte[] {1, 2, 3}).size(), "Size should match the byte length.");
    }

    @Test
    void equalContentIsEqual() {
        assertEquals(
                Payload.copyOf(new byte[] {1, 2, 3}),
                Payload.copyOf(new byte[] {1, 2, 3}),
                "Payloads with equal content should be equal.");
    }

    @Test
    void equalContentHasSameHashCode() {
        assertEquals(
                Payload.copyOf(new byte[] {1, 2, 3}).hashCode(),
                Payload.copyOf(new byte[] {1, 2, 3}).hashCode(),
                "Equal payloads should have the same hash code.");
    }

    @Test
    void differentContentIsNotEqual() {
        assertNotEquals(Payload.copyOf(new byte[] {1}), Payload.copyOf(new byte[] {2}), "Payloads should differ.");
    }

    @Test
    void unrelatedTypeIsNotEqual() {
        assertNotEquals(Payload.copyOf(new byte[] {1}), new Object(), "A payload should not equal an unrelated type.");
    }

    @Test
    void stringFormShowsSizeOnly() {
        assertEquals(
                "Payload[size=3]", Payload.copyOf(new byte[] {11, 22, 33}).toString(), "String should contain size.");
    }

    @Test
    void stringFormDoesNotExposePayloadBytes() {
        final String rendered;
        rendered = Payload.copyOf(new byte[] {11, 22, 33}).toString();
        assertFalse(
                rendered.contains("11") || rendered.contains("22") || rendered.contains("33"),
                "String should not expose payload bytes.");
    }
}
