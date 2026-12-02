package io.zmux.shaping;

/** Cumulative unsigned byte counts for overhead grants and window-funded overhead at the carrier boundary. */
public record GrantStats(long grantedBytes, long grantedUsedBytes, long grantedExpiredBytes, long ongoingUsedBytes) {
    public static final GrantStats ZERO = new GrantStats(0, 0, 0, 0);
}
