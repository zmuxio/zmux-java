package io.zmux;

/** This endpoint does not hold the pipe, or released its hold while a wait for it settled ({@link ZmuxPipe#waitHeld()}). */
public final class PipeNotHeldException extends PipeException {
    public PipeNotHeldException(PipeId id) {
        super("pipe " + id + " is not held");
    }
}
