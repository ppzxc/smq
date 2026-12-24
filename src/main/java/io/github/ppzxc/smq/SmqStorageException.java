package io.github.ppzxc.smq;

import java.io.Serial;

public class SmqStorageException extends SmqException {

    @Serial
    private static final long serialVersionUID = -9096095394303600970L;

    public SmqStorageException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
