package io.zmux;

/**
 * Enables completed-record accounting. A positive source limit bounds the distinct physical
 * sources of each attachment. Zero allows any number. Strict accounting requires a source for
 * each attached direction.
 *
 * <p>Use {@code PipeIo.Capabilities.Builder.accountingSources} to identify each physical
 * carrier half. A zero source limit allows any number of distinct sources and strict
 * accounting requires one for each attached direction. Keep the ticket returned by
 * {@link ZmuxPipe#accounting()} to read final totals after the attachment and its lanes
 * have released their I/O.
 */
public record AccountingPolicy(boolean enabled, int sourceLimit, boolean strict) {
    public static final AccountingPolicy OFF = new AccountingPolicy(false, 0, false);

    public AccountingPolicy {
        if (sourceLimit < 0) throw new IllegalArgumentException("negative accounting source limit");
    }
}
