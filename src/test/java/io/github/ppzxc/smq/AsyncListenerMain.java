package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

public final class AsyncListenerMain {

    private AsyncListenerMain() {}

    public static void main(final String[] args) {
        final CompletableFuture<QueueListener> self;
        final Queue queue;
        self = new CompletableFuture<>();
        queue = Smq.inMemory().open().declare("q", QueueOptions.defaults());
        self.complete(queue.listenAsync(ListenerOptions.defaults(), message -> {
            try {
                ProcessOutput.writeLine(System.out, "HANDLED");
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
            self.join().stop();
            return CompletableFuture.completedFuture(null);
        }));
        queue.publish(OutgoingMessage.of(new byte[] {1}).withDelay(Duration.ofSeconds(1L)));
    }
}
