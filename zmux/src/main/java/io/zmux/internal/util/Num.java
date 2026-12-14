package io.zmux.internal.util;

/**
 * {@code Math.clamp} of JDK 21, with its overloads and its checks, for D8 and R8 versions that do not backport it to
 * Android (where it arrives with API 35).
 */
public final class Num {
    private Num() {}

    public static int clamp(long value, int min, int max) {
        if (min > max) throw new IllegalArgumentException(min + " > " + max);
        return (int) (value < min ? min : Math.min(value, max));
    }

    public static long clamp(long value, long min, long max) {
        if (min > max) throw new IllegalArgumentException(min + " > " + max);
        return value < min ? min : Math.min(value, max);
    }

    public static double clamp(double value, double min, double max) {
        if (!(min < max)) {
            if (Double.isNaN(min)) throw new IllegalArgumentException("min is NaN");
            if (Double.isNaN(max)) throw new IllegalArgumentException("max is NaN");
            if (Double.compare(min, max) > 0) throw new IllegalArgumentException(min + " > " + max);
        }
        double atLeastMin = Math.max(value, min);
        return Math.min(max, atLeastMin);
    }
}
