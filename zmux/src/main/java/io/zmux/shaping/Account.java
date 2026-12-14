package io.zmux.shaping;

/**
 * A bounded source of bytes for shaping increments. The scope fixes where its instances live and which bytes they
 * see, the kind how much it can pay; the name it goes by belongs to the budget that defines it.
 *
 * @param scope where the account's instances live
 * @param kind how the account's capacity moves
 * @param ceiling a balance's cap, 0 to 2^53 bytes
 * @param initial a balance's first content, granted once per instance; at most the ceiling
 * @param perSec a balance's accrual per second of the session clock, 0 to 2^43 bytes
 * @param perMb a balance's accrual per 1,000,000 own bytes proved in its scope, 0 to 2^43 bytes
 * @param gated a balance that pays only from the tranches a shaper releases
 * @param windowSeconds a window's length, 1 to 2^32-1 seconds
 * @param extraBytesPpm a window's allowance per baseline byte, 0 to 1,000,000 ppm
 * @param floorBytes a window's allowance whatever its baseline, 0 to 2^53 bytes
 */
public record Account(Scope scope, Kind kind, long ceiling, long initial, long perSec, long perMb, boolean gated,
                      long windowSeconds, int extraBytesPpm, long floorBytes) {
    /** The largest ceiling and window floor. */
    public static final long MAX_BYTES = 1L << 53;
    /** The largest accrual rate. */
    public static final long MAX_RATE = 1L << 43;

    /** Where an account's instances live. */
    public enum Scope {
        /** One instance for the session's send direction. */
        DIRECTION,
        /** One instance for each outbound attachment. */
        PIPE
    }

    /** How an account's capacity moves. */
    public enum Kind {
        /** A balance that is supplied and spent. */
        BALANCE,
        /** An allowance relative to the baseline of a sliding window; it does not accumulate. */
        WINDOW,
        /** No bound; the account only meters. */
        OPEN
    }

    public Account {
        java.util.Objects.requireNonNull(scope, "scope");
        java.util.Objects.requireNonNull(kind, "kind");
        if (kind == Kind.BALANCE) {
            if (ceiling < 0 || ceiling > MAX_BYTES) throw new IllegalArgumentException("ceiling outside [0, 2^53]");
            if (initial < 0 || initial > ceiling) throw new IllegalArgumentException("initial outside [0, ceiling]");
            if (perSec < 0 || perSec > MAX_RATE) throw new IllegalArgumentException("per_sec outside [0, 2^43]");
            if (perMb < 0 || perMb > MAX_RATE) throw new IllegalArgumentException("per_mb outside [0, 2^43]");
        } else if ((ceiling | initial | perSec | perMb) != 0 || gated) {
            throw new IllegalArgumentException("balance parameters on another kind");
        }
        if (kind == Kind.WINDOW) {
            if (windowSeconds <= 0 || windowSeconds > 0xffff_ffffL) throw new IllegalArgumentException("window_seconds outside u32 range");
            if (extraBytesPpm < 0 || extraBytesPpm > 1_000_000) throw new IllegalArgumentException("extra_bytes_ppm outside [0, 1000000]");
            if (floorBytes < 0 || floorBytes > MAX_BYTES) throw new IllegalArgumentException("floor_bytes outside [0, 2^53]");
        } else if ((windowSeconds | extraBytesPpm | floorBytes) != 0) {
            throw new IllegalArgumentException("window parameters on another kind");
        }
    }

    /** A balance. */
    public static Account balance(Scope scope, long ceiling, long initial, long perSec, long perMb) {
        return new Account(scope, Kind.BALANCE, ceiling, initial, perSec, perMb, false, 0, 0, 0);
    }

    /** A window. */
    public static Account window(Scope scope, long windowSeconds, int extraBytesPpm, long floorBytes) {
        return new Account(scope, Kind.WINDOW, 0, 0, 0, 0, false, windowSeconds, extraBytesPpm, floorBytes);
    }

    /** An account without a bound. */
    public static Account open(Scope scope) { return new Account(scope, Kind.OPEN, 0, 0, 0, 0, false, 0, 0, 0); }

    /** This balance, paying only from released tranches or directly. */
    public Account withGated(boolean on) {
        return new Account(scope, kind, ceiling, initial, perSec, perMb, on, windowSeconds, extraBytesPpm, floorBytes);
    }

    /** A window's allowance for an unsigned baseline: the 128-bit product divided in base 2^32, at least the floor. */
    public long allowance(long baseline) {
        long high = Math.multiplyHigh(baseline, extraBytesPpm) + ((baseline >> 63) & extraBytesPpm);
        long low = baseline * extraBytesPpm;
        long top = (high << 32) | (low >>> 32);
        long bottom = (Long.remainderUnsigned(top, 1_000_000) << 32) | (low & 0xffff_ffffL);
        long ratio = (Long.divideUnsigned(top, 1_000_000) << 32) | (bottom / 1_000_000);
        return Long.compareUnsigned(ratio, floorBytes) < 0 ? floorBytes : ratio;
    }
}
