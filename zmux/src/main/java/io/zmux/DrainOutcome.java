package io.zmux;

/** Local disposition of reliable output at termination. */
public enum DrainOutcome {
    PENDING, HANDED_OFF, INCOMPLETE, UNKNOWN
}
