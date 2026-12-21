package io.zmux.control;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Keeps a member quota on one carrier candidate at a time (the quota's anchor). A quota without affinity ranks
 * each start independently.
 *
 * <p>Starts of the quota run one at a time on its candidate; while one is in flight, each further due start counts
 * one in-flight suppression. When the quota count is raised during an attempt, the added demand is counted at the
 * next attempt.
 *
 * @param returnHold how long a better-ranked candidate must stay free of faults and ordinary cooldown before the
 *        quota returns to it; empty disables automatic return
 */
public record QuotaAffinity(Optional<Duration> returnHold) {
    /** The return hold selected when none is given. */
    public static final Duration DEFAULT_RETURN_HOLD = Duration.ofMinutes(10);

    public QuotaAffinity {
        Objects.requireNonNull(returnHold);
        if (returnHold.isPresent() && returnHold.get().isNegative()) throw new IllegalArgumentException("negative return hold");
    }

    /** Affinity with the default return hold of 10 minutes. */
    public static QuotaAffinity defaults() { return new QuotaAffinity(Optional.of(DEFAULT_RETURN_HOLD)); }

    /** Affinity returning after the given hold; zero leaves only the score condition. */
    public static QuotaAffinity returnHold(Duration hold) { return new QuotaAffinity(Optional.of(hold)); }

    /** Affinity that changes candidate only when the anchor is unavailable. */
    public static QuotaAffinity neverReturn() { return new QuotaAffinity(Optional.empty()); }
}
