package io.zmux;

/** Reliable output was abandoned or carrier handoff could not be confirmed. */
public final class DrainIncompleteException extends ZmuxException {
    DrainIncompleteException() { super("reliable output handoff unconfirmed"); }

    DrainIncompleteException(SessionError terminal) {
        super("session drain incomplete", new SessionClosedException(terminal));
    }
}
