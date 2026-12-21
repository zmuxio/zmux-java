package io.zmux.internal.core;

import io.zmux.shaping.Account;
import java.util.List;

/**
 * What an increment paid before the session that takes it over existed: the charge, resolved to its name, and every
 * account of its chains in paying order with the bytes it paid, accounts that paid none included. A record of a payment
 * made, not a claim to be divided anew: {@link Accounts#redeem} takes the same bytes from the same accounts or nothing.
 *
 * @param charge the name of the charge
 * @param shares the accounts of its chains; local accounts are not among them
 */
public record ShapingReceipt(String charge, List<Share> shares) {
    /** One account: the index of its chain, what identifies it and the bytes it paid. */
    public record Share(int chain, String account, Account.Scope scope, Account.Kind kind, long paid) {}

    public ShapingReceipt {
        java.util.Objects.requireNonNull(charge, "charge");
        shares = List.copyOf(shares);
    }

    /** The bytes of the increment: every chain paid all of them. */
    public long paid() {
        long paid = 0;
        for (Share share : shares) if (share.chain() == 0) paid += share.paid();
        return paid;
    }
}
