package io.zmux.control;

import io.zmux.Direction;

import java.util.List;
import java.util.Objects;

/**
 * A host's eligibility snapshot for {@link SessionControl#updateEligibility}: it replaces every earlier one on the
 * binding. {@code generation} is a nonzero, caller-assigned network generation; a newer one may clear every earlier
 * fact, retry times included, and restart {@code sequence} at any positive value. Within a generation
 * {@code sequence} strictly increases.
 */
public record EligibilityUpdate(long generation, long sequence, List<Qualification> qualifications) {
    /** A host assessment of one local direction of a registered candidate. */
    public enum State { UNKNOWN, HEALTHY, DEGRADED }

    /**
     * The assessment of a candidate's local {@code direction}, bound to current quality {@code evidence} of this
     * binding observed in that direction on an attachment of a member of the candidate; local measurements and
     * admitted peer reports alike. UNKNOWN may carry no evidence. {@code retryAt}, valid only for DEGRADED, is an
     * absolute ordinary retry time in the controller's clock domain; null lets the evidence's validity bound the
     * degradation. Once accepted, a retry time outlives the attachment and its evidence.
     */
    public record Qualification(String candidate, Direction direction, State state, SessionTarget.QualityInput evidence,
                                Long retryAt) {
        public Qualification {
            Objects.requireNonNull(candidate, "candidate");
            Objects.requireNonNull(direction, "direction");
            Objects.requireNonNull(state, "state");
        }
    }

    public EligibilityUpdate {
        qualifications = List.copyOf(qualifications);
    }
}
