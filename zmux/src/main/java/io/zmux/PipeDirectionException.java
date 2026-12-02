package io.zmux;

/** This attachment does not have the direction required by the operation. */
public final class PipeDirectionException extends PipeException {
    public PipeDirectionException(PipeId id) {
        super("pipe " + id + " has no send direction");
    }
}
