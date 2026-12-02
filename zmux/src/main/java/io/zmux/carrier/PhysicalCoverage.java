package io.zmux.carrier;

import java.util.List;
import java.util.Objects;

/**
 * A snapshot of the known billed bytes of a {@link PhysicalLedger} together with what they cover. Known bytes never
 * stand alone: only {@link Precision#EXACT} states the whole attributed scope and interval. Application payload,
 * record and channel accounting and carrier sample counts cannot fill a gap.
 *
 * @param precision what the known bytes cover
 * @param scope the covered traffic scope of the counted legs, {@link #MIXED} if they differ, empty if none is counted
 * @param boundary the billed boundary of the counted legs, {@link #MIXED} if they differ, empty if none is counted
 * @param gaps the missing intervals and classes, and the invalid observations, of the counted legs
 * @param missingLegs the selected legs without any usable observation
 * @param knownBytes the sum over the counted legs of their observed increments, saturating at {@link Long#MAX_VALUE}
 * @param legsCounted the legs that contribute known bytes
 * @param finalCut whether every selected leg is closed: at a final provider cut, or finished
 */
public record PhysicalCoverage(Precision precision, String scope, String boundary, List<Gap> gaps,
                               List<PhysicalLeg> missingLegs, long knownBytes, int legsCounted, boolean finalCut) {
    /** The scope or boundary reported when the counted legs differ. */
    public static final String MIXED = "mixed";

    /** What a known byte count covers. */
    public enum Precision {
        /** No usable physical input. */
        UNAVAILABLE,
        /** The known bytes, with missing classes, intervals, legs or tail. */
        LOWER_BOUND,
        /** The entire attributed scope and interval; a known complete zero is exact. */
        EXACT
    }

    /** Why a leg's coverage is incomplete or invalid. */
    public enum Reason {
        /** Traffic before the first sample of a restarted generation that did not start at zero. */
        HEAD,
        /** Traffic after the last sample of a generation that was not closed by a final cut. */
        TAIL,
        /** A counter fell within its generation without a reset; nothing was subtracted. */
        COUNTER_REGRESSION,
        /** Observers were exchanged without a common cut and the same boundary, scope and classes. */
        OBSERVER_CUT,
        /** The leg's known bytes saturated. */
        OVERFLOW,
        /** The provider reported traffic missing from its observation; {@link Gap#traffic()} names it. */
        MISSING_TRAFFIC
    }

    /**
     * One gap of a leg.
     *
     * @param leg the leg
     * @param generation the counter generation the gap belongs to
     * @param observer the observer that was authoritative then
     * @param reason the cause
     * @param traffic the missing class or interval for {@link Reason#MISSING_TRAFFIC}, otherwise empty
     */
    public record Gap(PhysicalLeg leg, long generation, String observer, Reason reason, String traffic) {
        public Gap {
            Objects.requireNonNull(leg);
            Objects.requireNonNull(observer);
            Objects.requireNonNull(reason);
            Objects.requireNonNull(traffic);
        }
    }

    public PhysicalCoverage {
        Objects.requireNonNull(precision);
        Objects.requireNonNull(scope);
        Objects.requireNonNull(boundary);
        gaps = List.copyOf(gaps);
        missingLegs = List.copyOf(missingLegs);
    }
}
