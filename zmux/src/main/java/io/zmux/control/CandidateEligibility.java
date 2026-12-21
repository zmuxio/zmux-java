package io.zmux.control;

import io.zmux.CapacitySnapshot;
import io.zmux.Direction;
import io.zmux.Directions;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * The direction degradations a binding accepted, immutable: the host's single eligibility input. A degraded
 * candidate ranks after the others of its stage and tier; for an ordinary start it is also a hard gate checked with
 * ordinary cooldown ({@code cooling}), with its end as the next retry. Hard recovery uses it for ranking only.
 */
final class CandidateEligibility {
    static final CandidateEligibility NONE = new CandidateEligibility(0, 0, Map.of());

    private record Key(String candidate, Direction direction) {}

    /** The policy revision and Join authorization generation a retry time was accepted under. */
    private record Scope(long policyRevision, long authGeneration) {
        static Scope of(CapacitySnapshot capacity) { return new Scope(capacity.policyRevision(), capacity.authGeneration()); }
    }

    /** Evidence-based degradation ({@code evidence} non-null) and an accepted retry time (null: none). */
    private record Fact(SessionTarget.QualityInput evidence, Long retryAt, Scope scope) {
        boolean retryActive(Scope current, long now) { return retryAt != null && now < retryAt && scope.equals(current); }
    }

    /** What the update check needs from the session owner. */
    interface Context {
        long binding();
        long now();
        CapacitySnapshot capacity();
        Candidate candidate(String id);
        int candidates();
        boolean validQualityInput(SessionTarget.QualityInput input);
    }

    private final long generation, sequence;
    private final Map<Key, Fact> facts;

    private CandidateEligibility(long generation, long sequence, Map<Key, Fact> facts) {
        this.generation = generation;
        this.sequence = sequence;
        this.facts = facts;
    }

    static Directions directions(Direction direction) {
        return direction == Direction.OUTBOUND ? Directions.SEND : Directions.RECEIVE;
    }

    /** The state after {@code update}; throws without a change when the update is invalid, late or stale. */
    CandidateEligibility apply(EligibilityUpdate update, Context context) {
        if (update.generation() == 0 || update.sequence() == 0) throw new IllegalArgumentException("zero eligibility generation or sequence");
        if (Long.compareUnsigned(update.generation(), generation) < 0
                || (update.generation() == generation && Long.compareUnsigned(update.sequence(), sequence) <= 0)) {
            throw new SessionController.EligibilityOrderException();
        }
        if (update.qualifications().size() > 2 * context.candidates()) throw new IllegalArgumentException("too many qualifications");
        long now = context.now();
        var capacity = context.capacity();
        var scope = Scope.of(capacity);
        var next = new HashMap<Key, Fact>();
        if (update.generation() == generation) {
            // Accepted retry times stay within the generation; evidence-based degradation is replaced.
            facts.forEach((key, fact) -> {
                if (fact.retryActive(scope, now)) next.put(key, new Fact(null, fact.retryAt(), fact.scope()));
            });
        }
        var seen = new HashSet<Key>();
        for (var q : update.qualifications()) {
            var candidate = context.candidate(q.candidate());
            var key = new Key(q.candidate(), q.direction());
            if (candidate == null || !SessionController.includes(candidate.member().directions(), directions(q.direction()))
                    || (q.retryAt() != null && q.state() != EligibilityUpdate.State.DEGRADED) || !seen.add(key)) {
                throw new IllegalArgumentException("invalid qualification for " + q.candidate() + " " + q.direction());
            }
            if ((q.state() != EligibilityUpdate.State.UNKNOWN || q.evidence() != null) && !current(q, context, capacity, now)) {
                throw new SessionController.StaleDecisionException();
            }
            switch (q.state()) {
                case UNKNOWN -> {
                    // Evidence-based degradation is gone already; a retry time carried over from this generation stays.
                }
                case HEALTHY -> next.remove(key);
                case DEGRADED -> {
                    if (q.retryAt() == null) {
                        next.compute(key, (k, kept) ->
                                new Fact(q.evidence(), kept == null ? null : kept.retryAt(), kept == null ? scope : kept.scope()));
                    } else if (now < q.retryAt()) {
                        next.put(key, new Fact(null, q.retryAt(), scope));
                    } else {
                        next.remove(key);
                    }
                }
            }
        }
        next.values().removeIf(fact -> fact.evidence() == null && fact.retryAt() == null);
        return new CandidateEligibility(update.generation(), update.sequence(), Map.copyOf(next));
    }

    /** Whether the evidence is this binding's, in the assessed direction, current and from a member of the candidate. */
    private static boolean current(EligibilityUpdate.Qualification q, Context context, CapacitySnapshot capacity, long now) {
        var evidence = q.evidence();
        if (evidence == null || evidence.binding() != context.binding() || evidence.direction() != q.direction()
                || now >= evidence.validUntil() || !context.validQualityInput(evidence)) return false;
        return capacity.members().stream().anyMatch(member -> member.id().equals(evidence.member())
                && q.candidate().equals(member.candidate()) && member.pipes().contains(evidence.pipe()));
    }

    /**
     * The end of the candidate's degradation in a direction of {@code need} (the earliest among its degraded
     * directions), or 0 when none of them is degraded. Evidence-based degradation lasts while the evidence is valid
     * and its member remains in {@code capacity}.
     */
    long degradedUntil(Candidate candidate, Directions need, long now, CapacitySnapshot capacity) {
        if (facts.isEmpty()) return 0;
        var scope = Scope.of(capacity);
        long until = 0;
        for (var direction : Direction.values()) {
            if (!SessionController.includes(need, directions(direction))
                    || !SessionController.includes(candidate.member().directions(), directions(direction))) continue;
            var fact = facts.get(new Key(candidate.id(), direction));
            if (fact == null) continue;
            long end = fact.retryActive(scope, now) ? fact.retryAt() : 0;
            var evidence = fact.evidence();
            if (evidence != null && now < evidence.validUntil() && evidence.validUntil() > end
                    && capacity.members().stream().anyMatch(member -> member.id().equals(evidence.member()))) {
                end = evidence.validUntil();
            }
            if (end > now) until = until == 0 ? end : Math.min(until, end);
        }
        return until;
    }

    /** The {@code candidates} degraded in a direction of {@code need}. */
    Set<String> degraded(Iterable<Candidate> candidates, Directions need, long now, CapacitySnapshot capacity) {
        if (facts.isEmpty()) return Set.of();
        var degraded = new HashSet<String>();
        for (var candidate : candidates) if (degradedUntil(candidate, need, now, capacity) != 0) degraded.add(candidate.id());
        return java.util.Collections.unmodifiableSet(degraded);
    }
}
