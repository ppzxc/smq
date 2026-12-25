package io.github.ppzxc.smq;

import java.io.Serial;

public class NoDeadLetterQueueException extends SmqException {

    @Serial
    private static final long serialVersionUID = 5279873901683221732L;

    private final String queue;

    public NoDeadLetterQueueException(final String queue) {
        super("queue has no dead letter queue: " + queue);
        this.queue = queue;
    }

    public String queue() {
        return queue;
    }
}
