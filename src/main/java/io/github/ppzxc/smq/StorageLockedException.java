package io.github.ppzxc.smq;

import java.io.Serial;

public class StorageLockedException extends SmqException {

    @Serial
    private static final long serialVersionUID = 8362544356090373049L;

    public StorageLockedException(final String message) {
        super(message);
    }

    public StorageLockedException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
