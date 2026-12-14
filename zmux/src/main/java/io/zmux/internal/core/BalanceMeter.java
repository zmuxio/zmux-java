package io.zmux.internal.core;

import io.zmux.shaping.Account;

/** The arithmetic of a balance account: accrual with one carried remainder, capped at the ceiling. Owner thread only. */
public final class BalanceMeter {
    private static final long MILLION = 1_000_000;

    private Account parameters;
    private boolean initialized;
    private long level, remainder, lastUs;
    private final long[] fraction = new long[1];

    public BalanceMeter(long startUs) { lastUs = startUs; }

    /** Refill for unsigned d, sharing the fraction across refill sources. */
    static long refill(long d, long per, long[] rem) {
        long q = Long.divideUnsigned(d, MILLION), r = Long.remainderUnsigned(d, MILLION);
        long x = r * per + rem[0];
        rem[0] = x % MILLION;
        if (Math.unsignedMultiplyHigh(q, per) != 0) return -1L;
        return addSat(q * per, x / MILLION);
    }

    /** Unsigned saturating sum. */
    public static long addSat(long a, long b) {
        long s = a + b;
        return Long.compareUnsigned(s, a) < 0 ? -1L : s;
    }

    /** Accrues to us for the clock and for own newly proved bytes. */
    public void accrue(long us, long own) {
        level = projected(us, own);
        remainder = fraction[0];
        if (us > lastUs) lastUs = us;
    }

    private long projected(long us, long own) {
        Account p = parameters;
        fraction[0] = remainder;
        if (p == null || level >= p.ceiling()) return level;
        long add = refill(own, p.perMb(), fraction);
        long room = p.ceiling() - level;
        if (Long.compareUnsigned(add, room) < 0) {
            long elapsed = us > lastUs ? us - lastUs : 0;
            long more = refill(elapsed, p.perSec(), fraction);
            if (Long.compareUnsigned(more, room - add) < 0) return level + add + more;
        }
        fraction[0] = 0;
        return p.ceiling();
    }

    /** The balance as last accrued, whether or not parameters are in force. */
    public long level() { return level; }

    /** Whether the initial balance was granted. */
    public boolean initialized() { return initialized; }

    /** Takes up to n bytes of the accrued balance; the bytes taken. */
    public long take(long n) {
        long taken = Math.min(n, level);
        level -= taken;
        return taken;
    }

    /** Adds up to n bytes to the accrued balance, as far as the ceiling leaves room; the bytes kept. */
    public long put(long n) {
        if (parameters == null) return 0;
        long kept = Math.min(n, parameters.ceiling() - level);
        level += kept;
        if (kept != 0 && level == parameters.ceiling()) remainder = 0;
        return kept;
    }

    /** Empties the accrued balance; the bytes it held. */
    public long drain() {
        long held = level;
        level = 0;
        return held;
    }

    /**
     * Continues under next after accruing under the old parameters; null freezes the balance and discards its
     * remainder. The initial balance is granted with the first parameters that can hold one.
     */
    public void set(long us, Account next) {
        accrue(us, 0);
        parameters = next;
        if (next == null) {
            remainder = 0;
            return;
        }
        if (!initialized && next.ceiling() > 0) {
            level = next.initial();
            initialized = true;
        }
        if (level >= next.ceiling()) {
            level = next.ceiling();
            remainder = 0;
        }
    }
}
