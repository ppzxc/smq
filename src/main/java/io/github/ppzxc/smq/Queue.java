package io.github.ppzxc.smq;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface Queue {

    String name();

    QueueOptions options();

    QueueCounts counts();

    default Optional<Instant> oldestReadyPublishedAt() {
        throw new UnsupportedOperationException();
    }

    List<MessageId> publish(List<OutgoingMessage> batch);

    MessageId publish(OutgoingMessage message);

    Chunk pull(int max, Duration wait) throws InterruptedException;

    Chunk pull(int max, Duration wait, Duration leaseDuration) throws InterruptedException;

    Outcomes settle(Settlement settlement);

    Extension extend(Chunk chunk, Duration leaseDuration);

    default long purge() {
        throw new UnsupportedOperationException();
    }

    default QueueListener listen(final ListenerOptions options, final MessageHandler handler) {
        return QueueListener.start(this, options, handler);
    }

    default QueueListener listenChunks(final ListenerOptions options, final ChunkHandler handler) {
        return QueueListener.startChunks(this, options, handler);
    }

    default QueueListener listenAsync(final ListenerOptions options, final AsyncMessageHandler handler) {
        return QueueListener.startAsync(this, options, handler);
    }
}
