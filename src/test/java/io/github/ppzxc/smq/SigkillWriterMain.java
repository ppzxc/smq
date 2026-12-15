package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

public final class SigkillWriterMain {

    private SigkillWriterMain() {}

    public static void main(final String[] args) throws IOException {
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

    static void writeReady(final OutputStream out) throws IOException {
        ProcessOutput.writeLine(out, "READY");
    }

    static MessageId publishNext(final Queue queue, final long sequence, final OutputStream out) throws IOException {
        final MessageId id;
        id = queue.publish(OutgoingMessage.of(("m" + sequence).getBytes(StandardCharsets.UTF_8)));
        ProcessOutput.writeLine(out, Long.toString(id.value()));
        return id;
    }
}
