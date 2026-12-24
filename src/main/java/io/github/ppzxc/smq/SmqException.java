package io.github.ppzxc.smq;

import java.io.Serial;

public class SmqException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1048026100473283551L;

    public SmqException(final String message) {
        super(message);
    }

    public SmqException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
