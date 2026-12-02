package io.zmux;

/**
 * Enables completed-record accounting. A positive source limit bounds the distinct physical
 * sources of each attachment. Zero allows any number. Strict accounting requires a source for
 * each attached direction.
 */
public record AccountingPolicy(boolean enabled, int sourceLimit, boolean strict) {
    public static final AccountingPolicy OFF = new AccountingPolicy(false, 0, false);

    public AccountingPolicy {
        if (sourceLimit < 0) throw new IllegalArgumentException("negative accounting source limit");
    }
}
