package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;

public final class SigkillWriterMain {

    private static final Duration LONG_LEASE = Duration.ofHours(1L);

    private SigkillWriterMain() {}

    public static void main(final String[] args) throws IOException, InterruptedException {
        if (args.length > 1) {
            settle(args[0], args[1]);
            return;
        }
        try (Smq smq = Smq.sqlite(Path.of(args[0]))
                .durability(Durability.PROCESS_CRASH)
                .open()) {
            final Queue q;
            q = smq.declare("q", QueueOptions.defaults());
            writeReady(System.out);

            for (long i = 0; ; i++) {
                publishNext(q, i, System.out);
            }
        }
    }

    private static void settle(final String database, final String mode) throws IOException, InterruptedException {
        try (Smq smq = Smq.sqlite(Path.of(database))
                .durability(Durability.PROCESS_CRASH)
                .leaseDuration(LONG_LEASE)
                .open()) {
            switch (mode) {
                case "ack" -> acknowledge(smq);
                case "nack" -> negativeAcknowledge(smq);
                case "reject" -> reject(smq);
                default -> throw new IllegalArgumentException("unknown settlement mode: " + mode);
            }
        }
    }

    private static void acknowledge(final Smq smq) throws IOException, InterruptedException {
        final Queue q;
        final Chunk chunk;
        final Outcomes outcomes;
        q = smq.declare("q", QueueOptions.defaults());
        q.publish(message("ack"));
        writeReady(System.out);
        chunk = q.pull(1, Duration.ZERO);
        outcomes = q.settle(chunk.ackAll());
        requireSuccess(outcomes);
        writeSettlement("ACK");
        awaitKill();
    }

    private static void negativeAcknowledge(final Smq smq) throws IOException, InterruptedException {
        final Queue q;
        final Chunk chunk;
        final Outcomes outcomes;
        q = smq.declare("q", QueueOptions.defaults());
        q.publish(message("nack"));
        writeReady(System.out);
        chunk = q.pull(1, Duration.ZERO);
        outcomes =
                q.settle(chunk.settle().nack(chunk.messages().getFirst().id()).build());
        requireSuccess(outcomes);
        writeSettlement("NACK");
        awaitKill();
    }

    private static void reject(final Smq smq) throws IOException, InterruptedException {
        final Queue q;
        final Chunk chunk;
        final Outcomes outcomes;
        smq.declare("q.dead", QueueOptions.defaults());
        q = smq.declare("q", QueueOptions.defaults().deadLetterQueue("q.dead"));
        q.publish(message("reject"));
        writeReady(System.out);
        chunk = q.pull(1, Duration.ZERO);
        outcomes =
                q.settle(chunk.settle().reject(chunk.messages().getFirst().id()).build());
        requireSuccess(outcomes);
        writeSettlement("REJECT");
        awaitKill();
    }

    private static void requireSuccess(final Outcomes outcomes) {
        if (!outcomes.allOk()) {
            throw new IllegalStateException("settlement did not succeed: " + outcomes);
        }
    }

    private static OutgoingMessage message(final String value) {
        return OutgoingMessage.of(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void writeSettlement(final String kind) throws IOException {
        ProcessOutput.writeLine(System.out, kind);
    }

    private static void awaitKill() throws InterruptedException {
        Thread.sleep(Duration.ofHours(1L).toMillis());
    }

    static void writeReady(final OutputStream out) throws IOException {
        ProcessOutput.writeLine(out, "READY");
    }

    static MessageId publishNext(final Queue queue, final long sequence, final OutputStream out) throws IOException {
        final MessageId id;
        id = queue.publish(message("m" + sequence));
        ProcessOutput.writeLine(out, Long.toString(id.value()));
        return id;
    }
}
