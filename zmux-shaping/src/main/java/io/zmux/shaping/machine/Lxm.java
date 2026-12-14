package io.zmux.shaping.machine;

import java.util.function.LongSupplier;

/**
 * The L64X256MixRandom generator of {@code java.util.random}, which Android lacks before API 35: a 64-bit LCG and
 * xoshiro256 1.0 mixed by Lea's 64-bit mixer. Its words equal the JDK generator's for the same 48 seed bytes. Not
 * thread-safe.
 */
final class Lxm implements LongSupplier {
    /** Bytes of the whole state: a, s and the 256-bit xoshiro part. */
    static final int SEED_BYTES = 48;
    private static final long M = 0xd1342543de82ef95L;

    private final long a;
    private long s, x0, x1, x2, x3;

    /** A generator of 48 seed bytes, read as six big-endian words a, s, x0..x3; x0..x3 must not all be zero. */
    Lxm(byte[] seed) {
        if (seed.length != SEED_BYTES) throw new IllegalArgumentException("seed of " + seed.length + " bytes");
        long[] w = new long[6];
        for (int j = 0; j < SEED_BYTES; j++) w[j >> 3] = (w[j >> 3] << 8) | (seed[j] & 0xff);
        if ((w[2] | w[3] | w[4] | w[5]) == 0) throw new IllegalArgumentException("all-zero xoshiro state");
        a = w[0] | 1;
        s = w[1];
        x0 = w[2]; x1 = w[3]; x2 = w[4]; x3 = w[5];
    }

    @Override public long getAsLong() {
        long z = s + x0;
        z = (z ^ (z >>> 32)) * 0xdaba0b6eb09322e3L;
        z = (z ^ (z >>> 32)) * 0xdaba0b6eb09322e3L;
        long result = z ^ (z >>> 32);
        s = M * s + a;
        long q0 = x0, q1 = x1, q2 = x2, q3 = x3;
        long t = q1 << 17;
        q2 ^= q0;
        q3 ^= q1;
        q1 ^= q2;
        q0 ^= q3;
        q2 ^= t;
        q3 = Long.rotateLeft(q3, 45);
        x0 = q0; x1 = q1; x2 = q2; x3 = q3;
        return result;
    }
}
