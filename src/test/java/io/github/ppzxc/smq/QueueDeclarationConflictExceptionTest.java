package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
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

    @Test
    @DisplayName("선언 충돌 예외는 큐 이름, 메시지, 기존·요청 속성, 원인, 스택, suppressed 예외를 직렬화 왕복 후에도 유지한다")
    void aDeclarationConflictRetainsAllPublicDetailsAndThrowableStateAcrossSerialization()
            throws IOException, ClassNotFoundException {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException original;
        final QueueDeclarationConflictException restored;
        final Throwable restoredCause;
        final Throwable[] restoredSuppressed;

        existing = QueueOptions.defaults().maxDeliveries(3, "orders.dlq").singleActiveConsumer(true);
        requested = QueueOptions.defaults();
        original = conflictWithThrowableState(existing, requested);
        restored = roundTrip(original);
        restoredCause = restored.getCause();
        restoredSuppressed = restored.getSuppressed();

        assertEquals(QUEUE, restored.queue(), "The queue name must survive serialization.");
        assertEquals(original.getMessage(), restored.getMessage(), "The exception message must survive serialization.");
        assertEquals(existing, restored.existing(), "The existing queue options must survive serialization.");
        assertEquals(requested, restored.requested(), "The requested queue options must survive serialization.");
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STACK_CLASS, STACK_METHOD, STACK_FILE, 42)},
                restored.getStackTrace(),
                "The exception stack trace must survive serialization.");
        assertNotNull(restoredCause, "The cause must survive serialization.");
        assertEquals(
                IllegalStateException.class, restoredCause.getClass(), "The cause type must survive serialization.");
        assertEquals(CAUSE_MESSAGE, restoredCause.getMessage(), "The cause message must survive serialization.");
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, CAUSE_METHOD, STORAGE_FILE, 7)},
                restoredCause.getStackTrace(),
                "The cause stack trace must survive serialization.");
        assertEquals(1, restoredSuppressed.length, "The suppressed exception count must survive serialization.");
        assertEquals(
                IllegalArgumentException.class,
                restoredSuppressed[0].getClass(),
                "The suppressed exception type must survive serialization.");
        assertEquals(
                SUPPRESSED_MESSAGE,
                restoredSuppressed[0].getMessage(),
                "The suppressed exception message must survive serialization.");
        assertArrayEquals(
                new StackTraceElement[] {new StackTraceElement(STORAGE_CLASS, SUPPRESSED_METHOD, STORAGE_FILE, 99)},
                restoredSuppressed[0].getStackTrace(),
                "The suppressed exception stack trace must survive serialization.");
    }

    private static QueueDeclarationConflictException conflictWithThrowableState(
            final QueueOptions existing, final QueueOptions requested) {
        final IllegalStateException cause;
        final IllegalArgumentException suppressed;
        final QueueDeclarationConflictException conflict;

        cause = new IllegalStateException(CAUSE_MESSAGE);
        suppressed = new IllegalArgumentException(SUPPRESSED_MESSAGE);
        conflict = new QueueDeclarationConflictException(QUEUE, existing, requested);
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
