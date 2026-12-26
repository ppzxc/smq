package io.github.ppzxc.smq;

import java.io.Serial;

public class QueueFullException extends SmqException {

    @Serial
    private static final long serialVersionUID = 6310727448152097361L;

    private final String queue;
    private final int limit;

    public QueueFullException(final String queue, final int limit) {
        super("queue is full: " + queue + " (limit=" + limit + ")");
        this.queue = queue;
        this.limit = limit;
    }

    public String queue() {
        return queue;
    }

    public int limit() {
        return limit;
    }
}
