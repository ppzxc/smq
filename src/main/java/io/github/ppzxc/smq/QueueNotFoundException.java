package io.github.ppzxc.smq;

import java.io.Serial;

public class QueueNotFoundException extends SmqException {

    @Serial
    private static final long serialVersionUID = -6800916873134974611L;

    private final String queue;

    public QueueNotFoundException(final String queue) {
        super("queue not found: " + queue);
        this.queue = queue;
    }

    public String queue() {
        return queue;
    }
}
