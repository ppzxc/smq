package io.github.ppzxc.smq;

import java.io.Serial;

public class QueueInUseException extends SmqException {

    @Serial
    private static final long serialVersionUID = 3197986011394727886L;

    private final String queue;
    private final String referencedBy;

    public QueueInUseException(final String queue, final String referencedBy) {
        super("queue is in use as the dead letter queue of " + referencedBy + ": " + queue);
        this.queue = queue;
        this.referencedBy = referencedBy;
    }

    public String queue() {
        return queue;
    }

    public String referencedBy() {
        return referencedBy;
    }
}
