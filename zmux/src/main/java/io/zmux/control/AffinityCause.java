package io.zmux.control;

/** Why a quota's anchor candidate changed. */
public enum AffinityCause {
    /** The binding derived the anchor from its existing members. */
    ADOPTED,
    /** The first member of a quota without an anchor confirmed. */
    INITIAL,
    /** A member started because the anchor was unavailable confirmed. */
    FAILOVER,
    /** A return replacement confirmed. */
    RETURN,
    /** The anchor left the quota's candidates. */
    REMOVED
}
