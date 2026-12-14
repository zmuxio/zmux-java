package io.zmux.shaping;

import java.math.BigInteger;
import java.time.Duration;

/**
 * Direction-local readings. Byte counters are unsigned and saturating. An account is read at the instance a credit of
 * the reading shaper would act on: the direction's, or the one of the shaper's own attachment.
 */
public record ShapingMeters(long stallLeft, long stallSpentMicros, long earnedBytes, ShapingStats.Precision precision,
                            Duration maxAddedDelay, long generation, long wireOut,
                            java.util.function.IntToLongFunction windowOutput, Accounts accounts) {
    /**
     * The readings a condition takes of one account, at the time it is read. Those of the meters an event or a plan
     * view carries are valid only during the call that delivered them, on the session's owner; afterwards they
     * throw {@link IllegalStateException}.
     */
    public interface Accounts {
        /** What the account can pay now; 2^64-1 for an open account, 0 for one the budget does not define. */
        long left(AccountRef account);

        /** The proved bytes the account paid. */
        long consumed(AccountRef account);

        /** The own bytes proved in the account's scope. */
        long earned(AccountRef account);
    }

    private static final Accounts NO_ACCOUNTS = new Accounts() {
        @Override public long left(AccountRef account) { return 0; }
        @Override public long consumed(AccountRef account) { return 0; }
        @Override public long earned(AccountRef account) { return 0; }
    };

    public static final ShapingMeters ZERO = new ShapingMeters(0, 0, 0, ShapingStats.Precision.EXACT, Duration.ZERO, 0, 0,
            owner -> 0, NO_ACCOUNTS);

    public long windowOut(int owner) { return windowOutput.applyAsLong(owner); }

    /** The boundary where byte counts and local release times are measured. */
    public String boundary() { return "carrier_interface"; }

    /** What the account can pay now. */
    public long left(AccountRef account) { return accounts.left(account); }

    /** The proved bytes the account paid. */
    public long consumed(AccountRef account) { return accounts.consumed(account); }

    /** The account's consumed bytes per million own bytes proved in its scope. */
    public long ppm(AccountRef account) { return spentPpm(accounts.consumed(account), accounts.earned(account)); }

    /** added per million own bytes, unsigned; 2^64-1 when nothing was earned or the ratio does not fit. */
    public static long spentPpm(long added, long own) {
        if (added == 0) return 0;
        if (own == 0) return -1L;
        if (Long.compareUnsigned(added, Long.divideUnsigned(-1L, 1_000_000)) <= 0) {
            return Long.divideUnsigned(added * 1_000_000, own);
        }
        BigInteger ppm = unsigned(added).multiply(BigInteger.valueOf(1_000_000)).divide(unsigned(own));
        return ppm.bitLength() > 64 ? -1L : ppm.longValue();
    }

    private static BigInteger unsigned(long n) {
        BigInteger low = BigInteger.valueOf(n & Long.MAX_VALUE);
        return n < 0 ? low.setBit(63) : low;
    }
}
