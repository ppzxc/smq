package io.github.ppzxc.smq;

import java.io.Serial;

public class RejectMessageException extends SmqException {

    @Serial
    private static final long serialVersionUID = 7365514086272921406L;

    public RejectMessageException(final String message) {
        super(message);
    }

    public RejectMessageException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
