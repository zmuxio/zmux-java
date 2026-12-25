package io.zmux;

/**
 * The pipe was retired (or never joined); its handle no longer controls anything. The cause is the error that ended
 * the pipe, null when none did: a planned removal, a peer's request or an unknown pipe.
 */
public sealed class PipeGoneException extends PipeException permits PipeAbortedException {
    PipeGoneException(String message, Throwable cause) { super(message, cause); }
    public PipeGoneException(PipeId id, Throwable cause) {
        super("pipe " + id + " is gone", cause);
    }
}
