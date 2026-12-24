package io.github.ppzxc.smq;

import java.io.Serial;

public class IncompatibleStorageException extends SmqException {

    @Serial
    private static final long serialVersionUID = -6399969778122977680L;

    public IncompatibleStorageException(final String message) {
        super(message);
    }
}
