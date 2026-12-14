package io.zmux.internal.core;

import io.zmux.carrier.HandshakeCost;
import java.util.List;

/**
 * The Establish receipts of one carrier, admitted as a unit for the attachment it is to start: their reservations,
 * held until the attachment takes them or fails. Used once.
 */
public final class HandshakeAdmission {
    /** No receipts: nothing to transfer or give back. */
    static final HandshakeAdmission NONE = new HandshakeAdmission(null, false, List.of(), new long[0]);

    private final Accounts.Scope scope;
    private final boolean fresh;
    private final List<HandshakeCost.Unit> units;
    private final long[] payments;
    private boolean taken;

    /** fresh: scope was started for these receipts and ends with them unless an attachment takes it. */
    HandshakeAdmission(Accounts.Scope scope, boolean fresh, List<HandshakeCost.Unit> units, long[] payments) {
        this.scope = scope;
        this.fresh = fresh;
        this.units = units;
        this.payments = payments;
    }

    Accounts.Scope scope() { return scope; }

    boolean fresh() { return fresh; }

    List<HandshakeCost.Unit> units() { return units; }

    /** The reservation of receipt i; {@link Accounts#NONE} for one the attachment already holds. */
    long payment(int i) { return payments[i]; }

    /** Whether this is the first use: a transfer or a cancellation. */
    boolean take() {
        if (taken || units.isEmpty()) return false;
        taken = true;
        return true;
    }
}
