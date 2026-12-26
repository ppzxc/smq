package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.util.Optional;
import java.util.OptionalInt;

public class QueueDeclarationConflictException extends SmqException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String queue;
    private transient QueueOptions existing;
    private transient QueueOptions requested;

    public QueueDeclarationConflictException(
            final String queue, final QueueOptions existing, final QueueOptions requested) {
        super("queue already declared with different options: " + queue + " (existing=" + existing + ", requested="
                + requested + ")");
        this.queue = queue;
        this.existing = existing;
        this.requested = requested;
    }

    public String queue() {
        return queue;
    }

    public QueueOptions existing() {
        return existing;
    }

    public QueueOptions requested() {
        return requested;
    }

    @Serial
    private void writeObject(final ObjectOutputStream out) throws IOException {
        out.defaultWriteObject();
        writeOptions(out, existing);
        writeOptions(out, requested);
    }

    @Serial
    private void readObject(final ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        existing = readOptions(in);
        requested = readOptions(in);
    }

    private static void writeOptions(final ObjectOutputStream out, final QueueOptions options) throws IOException {
        final Optional<String> deadLetterQueue;
        deadLetterQueue = options.deadLetterQueue();
        writeLimit(out, options.maxDeliveries());
        out.writeBoolean(deadLetterQueue.isPresent());
        if (deadLetterQueue.isPresent()) {
            out.writeUTF(deadLetterQueue.get());
        }
        out.writeBoolean(options.singleActiveConsumer());
        writeLimit(out, options.maxMessages());
    }

    private static void writeLimit(final ObjectOutputStream out, final OptionalInt limit) throws IOException {
        out.writeBoolean(limit.isPresent());
        if (limit.isPresent()) {
            out.writeInt(limit.getAsInt());
        }
    }

    private static QueueOptions readOptions(final ObjectInputStream in) throws IOException {
        return new QueueOptions(
                readLimit(in),
                in.readBoolean() ? Optional.of(in.readUTF()) : Optional.empty(),
                in.readBoolean(),
                readLimit(in));
    }

    private static OptionalInt readLimit(final ObjectInputStream in) throws IOException {
        return in.readBoolean() ? OptionalInt.of(in.readInt()) : OptionalInt.empty();
    }
}
