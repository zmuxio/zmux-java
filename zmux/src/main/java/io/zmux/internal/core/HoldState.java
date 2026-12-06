package io.zmux.internal.core;

/**
 * The activation hold of an attached pipe: the session core owns it and the
 * drivers read it. {@link #NONE} is both "never held" and the terminal {@code Released}.
 */
public enum HoldState {
    /** Not held, or released: reads and writes as usual. */
    NONE,
    /** Bootstrap only: the local transport parameters are the one record unit it may write; a pending close follows them. */
    PRESENTING,
    /** The hook runs: the pipe neither reads nor writes. */
    ACTIVATING,
    /** The hook failed: the pipe never writes again, CONNECTION_CLOSE included. */
    FAILED;

    /** The records the predicate distinguishes. */
    enum Kind { PARAMETERS, CLOSE, OTHER }

    /** The one predicate "may a pipe in this state write record r now"; the writer and the close wait both use it. */
    boolean mayWrite(Kind r) {
        return switch (this) {
            case NONE -> true;
            case PRESENTING -> r != Kind.OTHER;
            case ACTIVATING, FAILED -> false;
        };
    }
}
