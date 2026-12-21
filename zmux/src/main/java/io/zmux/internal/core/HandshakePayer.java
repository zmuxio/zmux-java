package io.zmux.internal.core;

import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.UnitClass;
import java.util.ArrayList;
import java.util.List;

/**
 * Pays the padding of the messages one end sends in one handshake before its session exists, from the accounts a new
 * attachment starts with under the budget and limits of the handshake. Every payment stays a reservation here: the
 * ordinary bytes of a message become a baseline only where the session takes the receipts over, so that no message
 * gets more than it could have with all of them admitted together. Per message {@link #allowance}, {@link #pay} and,
 * once it is at the carrier, {@link #written}. One thread.
 */
public final class HandshakePayer {
    private final ShapingBudget budget;
    private final ShapingLimits limits;
    private final List<HandshakeReceipts.Message> messages = new ArrayList<>(2);
    private Accounts accounts;
    private Accounts.Scope scope;
    private ShapingReceipt payment;
    private int extra, allowance;
    private long delay;

    public HandshakePayer(ShapingBudget budget, ShapingLimits limits) {
        this.budget = budget;
        this.limits = limits;
    }

    public ShapingBudget budget() { return budget; }

    public ShapingLimits limits() { return limits; }

    /** What the charge of this name, null: the default of handshake messages, admits for the next message. */
    public long allowance(String charge) {
        if (accounts == null) {
            // The session clock does not run yet: the receipts are taken over in the bins of their own dispatch.
            accounts = new Accounts(() -> 0);
            accounts.install(budget, limits);
            scope = accounts.attach();
        }
        return accounts.room(scope, accounts.chains(charge, UnitClass.HANDSHAKE));
    }

    /** Pays bytes of padding of the next message, of at most the allowed ones, and notes how long shaping held it. */
    public void pay(String charge, int bytes, int allowed, long delayNanos) {
        if (bytes > allowed || (bytes != 0 && bytes > allowance(charge))) throw new IllegalStateException("handshake layout exceeds shaping allowance");
        extra = bytes;
        allowance = allowed;
        delay = delayNanos;
        payment = null;
        if (bytes == 0) return;
        long reserved = accounts.open(scope);
        accounts.admit(reserved, accounts.chains(charge, UnitClass.HANDSHAKE), bytes, true, 0, 0);
        payment = accounts.receipt(reserved);
    }

    /** The paid message of length encoded bytes went to the carrier at dispatchNanoTime. */
    public void written(long dispatchNanoTime, int length) {
        messages.add(new HandshakeReceipts.Message(dispatchNanoTime, (long) length - extra, extra, allowance, delay, payment));
        extra = allowance = 0;
        delay = 0;
        payment = null;
    }

    /** The padding the next message pays for. */
    public int extra() { return extra; }

    /** The receipts of the written messages. */
    public HandshakeReceipts receipts() { return HandshakeReceipts.of(messages); }
}
