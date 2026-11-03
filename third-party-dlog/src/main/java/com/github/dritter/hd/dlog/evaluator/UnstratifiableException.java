package com.github.dritter.hd.dlog.evaluator;

public final class UnstratifiableException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public UnstratifiableException(final String message) {
        super(message);
    }

    public UnstratifiableException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
