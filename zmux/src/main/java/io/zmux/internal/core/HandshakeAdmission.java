package io.zmux.internal.core;

/**
 * What a carrier brings to the attachment it is to start: the parameters record it bears, and the payments of that
 * record and of the handshake messages before it, reserved as a unit. The reservations are held until the attachment
 * takes them or fails; used once.
 */
public final class HandshakeAdmission {
    /** A carrier that brings nothing. */
    public static final HandshakeAdmission NONE = new HandshakeAdmission(OfferReceipt.NONE);

    private final OfferReceipt offer;
    private final HandshakeReceipts receipts;
    private final Accounts.Scope scope;
    /** One per message, then that of the offered record. */
    private final long[] payments;
    /** When each was dispatched, in microseconds of the session clock, in the same order. */
    private final long[] dispatched;
    /** Null when nothing is reserved: there is nothing to pay, or the admission was used. */
    private Shaping owner;

    /** Nothing is paid: the carrier bears offer at most. */
    HandshakeAdmission(OfferReceipt offer) { this(null, offer, HandshakeReceipts.NONE, null, new long[0], new long[0]); }

    HandshakeAdmission(Shaping owner, OfferReceipt offer, HandshakeReceipts receipts, Accounts.Scope scope, long[] payments, long[] dispatched) {
        this.owner = owner;
        this.offer = offer;
        this.receipts = receipts;
        this.scope = scope;
        this.payments = payments;
        this.dispatched = dispatched;
    }

    OfferReceipt offer() { return offer; }

    HandshakeReceipts receipts() { return receipts; }

    /** The accounts of the attachment; null when nothing is paid. */
    Accounts.Scope scope() { return scope; }

    long[] payments() { return payments; }

    long[] dispatched() { return dispatched; }

    /** The attachment that output observes takes everything over. */
    void transfer(OutputObservation output) {
        Shaping to = owner;
        owner = null;
        if (scope == null) output.handshake(offer.ordinary());
        else if (to != null) to.transferHandshake(this, output);
    }

    /** The attachment will not exist: the reservations return, and accounts no other payment opened leave no reading. */
    public void cancel() {
        Shaping from = owner;
        owner = null;
        if (from != null) from.cancelHandshake(this);
    }
}
