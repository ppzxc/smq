package io.github.ppzxc.smq.testing;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Smq;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.function.Executable;

public enum ClosedOperation {
    QUEUE(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> smq.queue("q");
        }
    },
    ALTER(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> smq.alter("q", QueueOptions.defaults());
        }
    },
    DELETE(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> smq.delete("q");
        }
    },
    QUEUES(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return smq::queues;
        }
    },
    SNAPSHOT(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> smq.snapshot(dir.resolve("snapshot.db"));
        }
    },
    COUNTS(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return q::counts;
        }
    },
    OLDEST_READY(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return q::oldestReadyPublishedAt;
        }
    },
    PUBLISH(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.publish(OutgoingMessage.of("b".getBytes(StandardCharsets.UTF_8)));
        }
    },
    PUBLISH_EMPTY(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.publish(List.of());
        }
    },
    SETTLE(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.settle(chunk.ackAll());
        }
    },
    SETTLE_EMPTY(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.settle(empty.ackAll());
        }
    },
    EXTEND(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.extend(chunk, Duration.ofSeconds(1L));
        }
    },
    EXTEND_EMPTY(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.extend(empty, Duration.ofSeconds(1L));
        }
    },
    PURGE(IllegalStateException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return q::purge;
        }
    },
    INVALID_COUNT(IllegalArgumentException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.pull(0, Duration.ZERO);
        }
    },
    INVALID_WAIT(IllegalArgumentException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.pull(1, Duration.ofSeconds(-1L));
        }
    },
    INVALID_LEASE(IllegalArgumentException.class) {
        @Override
        public Executable call(final Smq smq, final Queue q, final Chunk chunk, final Chunk empty, final Path dir) {
            return () -> q.pull(1, Duration.ZERO, Duration.ZERO);
        }
    };

    private final Class<? extends RuntimeException> expected;

    ClosedOperation(final Class<? extends RuntimeException> expected) {
        this.expected = expected;
    }

    public Class<? extends RuntimeException> expected() {
        return this.expected;
    }

    public abstract Executable call(Smq smq, Queue q, Chunk chunk, Chunk empty, Path dir);
}
