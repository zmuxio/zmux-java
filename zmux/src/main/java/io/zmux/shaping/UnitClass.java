package io.zmux.shaping;

/** The kinds of unit whose increment a budget prices; a class selects the charge of a unit that names none. */
public enum UnitClass {
    /** The accompanying padding of an ordinary record and the whole increment of a split group. */
    RECORD,
    /** The accompanying padding of a native datagram. */
    DATAGRAM,
    /** The cost of active cover. */
    COVER,
    /** The optional bytes of an Establish or Join message. */
    HANDSHAKE
}
