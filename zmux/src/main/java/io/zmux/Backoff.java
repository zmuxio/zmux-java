package io.zmux;

import io.zmux.internal.util.Num;
import java.time.Duration;
import java.util.Objects;

/**
 * The one retry backoff of zmux (carrier retries, physical connection pools and the exchange carrier): a wait
 * that starts at min after a failure and doubles up to max, each wait shortened by a random part
 * of up to jitter of it, and back to min after a success.
 *
 * @param min the first wait, positive
 * @param max the longest wait, at least min
 * @param jitter downward jitter in [0, 1]
 * @param upwardJitter upward jitter in [0, 1]
 */
public record Backoff(Duration min, Duration max, double jitter, double upwardJitter) {
    /** The default jitter: a wait is shortened by up to a fifth. */
    public static final double DEFAULT_JITTER = 0.2;
    /** The default min: the first wait after a failure. */
    public static final Duration DEFAULT_MIN = Duration.ofSeconds(1);
    /** The default max: the longest wait between failed attempts. */
    public static final Duration DEFAULT_MAX = Duration.ofSeconds(60);

    private static final Backoff DEFAULTS = new Backoff(DEFAULT_MIN, DEFAULT_MAX, DEFAULT_JITTER, 0);

    public Backoff {
        long lower = positiveNanos(min, "min");
        long upper = positiveNanos(max, "max");
        if (lower > upper) throw new IllegalArgumentException("backoff min above max");
        if (!(jitter >= 0 && jitter <= 1 && upwardJitter >= 0 && upwardJitter <= 1)) {
            throw new IllegalArgumentException("backoff jitter outside [0, 1]");
        }
        if (maximumWait(upper, upwardJitter).compareTo(java.math.BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
            throw new IllegalArgumentException("maximum backoff with jitter exceeds nanosecond range");
        }
    }

    private static java.math.BigDecimal maximumWait(long nominal, double up) {
        return java.math.BigDecimal.valueOf(nominal)
                .multiply(java.math.BigDecimal.ONE.add(java.math.BigDecimal.valueOf(up)));
    }

    long maximumWaitNanos() { return maximumWait(max.toNanos(), upwardJitter).longValue(); }

    private static long positiveNanos(Duration duration, String name) {
        long value;
        try {
            value = Objects.requireNonNull(duration, name).toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("backoff " + name + " exceeds nanosecond range", overflow);
        }
        if (value <= 0) throw new IllegalArgumentException("backoff " + name + " must be positive");
        return value;
    }

    long sample(long nominal, java.util.function.DoubleSupplier random) {
        return io.zmux.internal.spi.RetryTiming.sample(nominal, jitter, upwardJitter, random);
    }

    /**
     * The nominal wait after {@code previous} (nanoseconds; zero or less: none yet): min first, then doubled up to
     * max. The one doubling and clamping formula; callers keep no second one.
     */
    long nextNominal(long previous) {
        long lower = min.toNanos(), upper = max.toNanos();
        if (previous <= 0) return lower;
        long doubled = previous > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : previous * 2;
        // lower <= upper: the constructor refuses min above max.
        return Num.clamp(doubled, lower, upper);
    }

    /** The full-jitter wait of nominal for a uniform fraction u in [0, 1]: u x nominal, rounded down. */
    long fullJitter(long nominal, double u) {
        return io.zmux.internal.spi.RetryTiming.sample(nominal, 1, 0, u);
    }

    /** This backoff with the given first and longest waits. */
    public Backoff withRange(Duration min, Duration max) { return new Backoff(min, max, jitter, upwardJitter); }

    /** This backoff with the given downward jitter. */
    public Backoff withJitter(double jitter) { return new Backoff(min, max, jitter, upwardJitter); }

    /** This backoff with the given upward jitter. */
    public Backoff withUpwardJitter(double upwardJitter) { return new Backoff(min, max, jitter, upwardJitter); }

    /** {@link #DEFAULT_MIN}, {@link #DEFAULT_MAX}, {@link #DEFAULT_JITTER} and no upward jitter. */
    public static Backoff defaults() {
        return DEFAULTS;
    }
}
