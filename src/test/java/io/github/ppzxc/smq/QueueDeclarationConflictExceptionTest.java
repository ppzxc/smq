package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Objects;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class QueueDeclarationConflictExceptionTest {

    private static final String QUEUE = "orders";
    private static final String CAUSE_MESSAGE = "root cause";
    private static final String SUPPRESSED_MESSAGE = "cleanup failed";
    private static final String STACK_CLASS = "example.QueueService";
    private static final String STACK_METHOD = "declare";
    private static final String STACK_FILE = "QueueService.java";
    private static final String STORAGE_CLASS = "example.Storage";
    private static final String CAUSE_METHOD = "write";
    private static final String STORAGE_FILE = "Storage.java";
    private static final String SUPPRESSED_METHOD = "close";
    private static final QueueOptions EXISTING =
            QueueOptions.defaults().maxDeliveries(3, "orders.dlq").singleActiveConsumer(true);
    private static final QueueOptions REQUESTED = QueueOptions.defaults().maxMessages(9);

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 큐 이름을 유지한다")
    void aDeclarationConflictRetainsItsQueueAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(QUEUE, restoredConflict().queue(), "The queue name must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 메시지를 유지한다")
    void aDeclarationConflictRetainsItsMessageAcrossSerialization() throws IOException, ClassNotFoundException {
        final QueueDeclarationConflictException original;

        original = conflictWithThrowableState();

        assertEquals(
                original.getMessage(),
                roundTrip(original).getMessage(),
                "The exception message must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 기존 속성을 유지한다")
    void aDeclarationConflictRetainsTheExistingOptionsAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(EXISTING, restoredConflict().existing(), "The existing queue options must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 요청 속성을 유지한다")
    void aDeclarationConflictRetainsTheRequestedOptionsAcrossSerialization()
            throws IOException, ClassNotFoundException {
        assertEquals(
                REQUESTED, restoredConflict().requested(), "The requested queue options must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 스택을 유지한다")
    void aDeclarationConflictRetainsItsStackTraceAcrossSerialization() throws IOException, ClassNotFoundException {
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STACK_CLASS, STACK_METHOD, STACK_FILE, 42)},
                restoredConflict().getStackTrace(),
                "The exception stack trace must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 원인을 유지한다")
    void aDeclarationConflictRetainsItsCauseAcrossSerialization() throws IOException, ClassNotFoundException {
        assertNotNull(restoredConflict().getCause(), "The cause must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 원인 타입을 유지한다")
    void aDeclarationConflictRetainsItsCauseTypeAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(
                IllegalStateException.class, restoredCause().getClass(), "The cause type must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 원인 메시지를 유지한다")
    void aDeclarationConflictRetainsItsCauseMessageAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(CAUSE_MESSAGE, restoredCause().getMessage(), "The cause message must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 원인 스택을 유지한다")
    void aDeclarationConflictRetainsItsCauseStackTraceAcrossSerialization() throws IOException, ClassNotFoundException {
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, CAUSE_METHOD, STORAGE_FILE, 7)},
                restoredCause().getStackTrace(),
                "The cause stack trace must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 suppressed 예외 개수를 유지한다")
    void aDeclarationConflictRetainsItsSuppressedCountAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(
                1,
                restoredConflict().getSuppressed().length,
                "The suppressed exception count must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 suppressed 예외 타입을 유지한다")
    void aDeclarationConflictRetainsItsSuppressedTypeAcrossSerialization() throws IOException, ClassNotFoundException {
        assertEquals(
                IllegalArgumentException.class,
                restoredConflict().getSuppressed()[0].getClass(),
                "The suppressed exception type must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 suppressed 예외 메시지를 유지한다")
    void aDeclarationConflictRetainsItsSuppressedMessageAcrossSerialization()
            throws IOException, ClassNotFoundException {
        assertEquals(
                SUPPRESSED_MESSAGE,
                restoredConflict().getSuppressed()[0].getMessage(),
                "The suppressed exception message must survive serialization.");
    }

    @Test
    @DisplayName("선언 충돌 예외는 직렬화 왕복 후에도 suppressed 예외 스택을 유지한다")
    void aDeclarationConflictRetainsItsSuppressedStackTraceAcrossSerialization()
            throws IOException, ClassNotFoundException {
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, SUPPRESSED_METHOD, STORAGE_FILE, 99)},
                restoredConflict().getSuppressed()[0].getStackTrace(),
                "The suppressed exception stack trace must survive serialization.");
    }

    private static Throwable restoredCause() throws IOException, ClassNotFoundException {
        return Objects.requireNonNull(restoredConflict().getCause(), "The cause must survive serialization.");
    }

    private static QueueDeclarationConflictException restoredConflict() throws IOException, ClassNotFoundException {
        return roundTrip(conflictWithThrowableState());
    }

    private static QueueDeclarationConflictException conflictWithThrowableState() {
        final IllegalStateException cause;
        final IllegalArgumentException suppressed;
        final QueueDeclarationConflictException conflict;

        cause = new IllegalStateException(CAUSE_MESSAGE);
        suppressed = new IllegalArgumentException(SUPPRESSED_MESSAGE);
        conflict = new QueueDeclarationConflictException(QUEUE, EXISTING, REQUESTED);
        conflict.setStackTrace(
                new StackTraceElement[] {new StackTraceElement(STACK_CLASS, STACK_METHOD, STACK_FILE, 42)});
        cause.setStackTrace(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, CAUSE_METHOD, STORAGE_FILE, 7)});
        suppressed.setStackTrace(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, SUPPRESSED_METHOD, STORAGE_FILE, 99)});
        conflict.initCause(cause);
        conflict.addSuppressed(suppressed);
        return conflict;
    }

    private static QueueDeclarationConflictException roundTrip(final QueueDeclarationConflictException value)
            throws IOException, ClassNotFoundException {
        final ByteArrayOutputStream bytes;

        bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (QueueDeclarationConflictException) in.readObject();
        }
    }
}
