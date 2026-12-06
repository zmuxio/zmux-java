package io.zmux;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Versioned member quotas and replacement intents for a managed session. */
public record SessionTarget(long revision, List<Group> groups, List<Replacement> replace) {
    public SessionTarget {
        groups = List.copyOf(groups);
        replace = List.copyOf(replace);
    }

    public static SessionTarget empty() { return new SessionTarget(0, List.of(), List.of()); }

    /** A named pool with a cap on logical members per replacement batch. */
    public record Group(String id, List<Quota> quotas, Rotation rotation, int maxReplaceBatch) {
        public Group(String id, List<Quota> quotas, Rotation rotation) {
            this(id, quotas, rotation, 1);
        }

        public Group {
            if (Objects.requireNonNull(id).isEmpty()) throw new IllegalArgumentException("empty target group");
            quotas = List.copyOf(quotas);
            Objects.requireNonNull(rotation);
            if (maxReplaceBatch < 1) throw new IllegalArgumentException("nonpositive replacement batch size");
        }
    }

    /** Limits counting from confirmation or completed record I/O. Zero leaves a limit unset. */
    public record Rotation(Duration maxAge, long sendBytes, long receiveBytes) {
        public static final Rotation NONE = new Rotation(Duration.ZERO, 0, 0);

        public Rotation {
            if (Objects.requireNonNull(maxAge).isNegative() || sendBytes < 0 || receiveBytes < 0) {
                throw new IllegalArgumentException("negative rotation limit");
            }
        }
    }

    /** Scheduling settings for one local direction. */
    public record PathPreference(long tier, boolean standby, long weight) {
        public PathPreference {
            if (tier < 0 || tier > io.zmux.internal.wire.VarInt.MAX || weight < 0) {
                throw new IllegalArgumentException("invalid path preference");
            }
        }
    }

    /** Overrides a candidate's send and receive settings independently. */
    public record Preferences(PathPreference send, PathPreference receive) {
        /** These preferences with both directions standby, tier and weight kept. */
        Preferences asStandby() {
            return new Preferences(new PathPreference(send.tier(), true, send.weight()),
                    new PathPreference(receive.tier(), true, receive.weight()));
        }
    }

    /**
     * A count of complete members covering the given directions from the listed candidates. A quota with
     * {@linkplain QuotaAffinity affinity} keeps its members on one candidate at a time.
     *
     * <p>A nonzero {@code primaryPercent} keeps {@code max(1, floor(n * primaryPercent / 100))} of the {@code n}
     * complete members matched to the quota as primaries and marks every direction of the others standby. It decides
     * how many members carry traffic, not how traffic is split among them (that is the weight). Zero, the default,
     * leaves every member with its candidate's preferences. It can be changed online with a new target revision and
     * then rewrites the standby flags of the existing members in place.
     */
    public record Quota(String id, int count, Directions directions, List<String> candidates,
                        Map<String, Preferences> preferences, Optional<QuotaAffinity> affinity, int primaryPercent) {
        public Quota {
            if (Objects.requireNonNull(id).isEmpty() || count < 0 || Objects.requireNonNull(directions) == Directions.NONE
                    || primaryPercent < 0 || primaryPercent > 100) {
                throw new IllegalArgumentException("invalid member quota");
            }
            candidates = List.copyOf(candidates);
            preferences = Map.copyOf(preferences);
            Objects.requireNonNull(affinity);
            if (!preferences.isEmpty() && !new java.util.HashSet<>(candidates).containsAll(preferences.keySet())) throw new IllegalArgumentException("preference for an unlisted candidate");
            if (count > 0 && candidates.isEmpty()) throw new IllegalArgumentException("quota has no candidate");
        }

        /** Starts a quota with no candidates, a zero count and both directions. */
        public static Builder builder(String id) { return new Builder(id); }

        /** Assembles a {@link Quota}; affinity is off unless set. */
        public static final class Builder {
            private final String id;
            private int count;
            private Directions directions = Directions.BOTH;
            private List<String> candidates = List.of();
            private Map<String, Preferences> preferences = Map.of();
            private QuotaAffinity affinity;
            private int primaryPercent;

            private Builder(String id) { this.id = Objects.requireNonNull(id); }

            public Builder count(int count) { this.count = count; return this; }
            public Builder directions(Directions directions) { this.directions = Objects.requireNonNull(directions); return this; }
            public Builder candidates(List<String> candidates) { this.candidates = List.copyOf(candidates); return this; }
            public Builder candidates(String... candidates) { return candidates(List.of(candidates)); }
            public Builder preferences(Map<String, Preferences> preferences) { this.preferences = Map.copyOf(preferences); return this; }
            /**
             * Enables carrier affinity. Starts then run one at a time on the anchor; a count raised during an
             * attempt is counted for in-flight suppressions at the next attempt.
             */
            public Builder affinity(QuotaAffinity affinity) { this.affinity = Objects.requireNonNull(affinity); return this; }

            /**
             * Sets the primary percent, 0 (off) to 100.
             *
             * @throws IllegalArgumentException the percent is outside 0..100
             */
            public Builder primaryPercent(int primaryPercent) {
                if (primaryPercent < 0 || primaryPercent > 100) throw new IllegalArgumentException("invalid primary percent");
                this.primaryPercent = primaryPercent;
                return this;
            }

            public Quota build() {
                return new Quota(id, count, directions, candidates, preferences, Optional.ofNullable(affinity), primaryPercent);
            }
        }
    }

    /** A stable intent to replace the specified members, optionally after advancing the Join epoch. */
    public record Replacement(String id, Set<MemberId> members, long minEpoch, List<QualityInput> evidence,
                              List<CandidateAvoidance> avoid) {
        public Replacement(String id, Set<MemberId> members, long minEpoch, List<QualityInput> evidence) {
            this(id, members, minEpoch, evidence, List.of());
        }

        public Replacement {
            if (Objects.requireNonNull(id).isEmpty() || minEpoch < 0) throw new IllegalArgumentException("invalid replacement intent");
            members = Set.copyOf(members);
            evidence = List.copyOf(evidence);
            avoid = List.copyOf(avoid);
            for (var input : evidence) if (!members.contains(input.member())) throw new IllegalArgumentException("unrelated quality input");
        }
    }

    /** A registered candidate to skip for this replacement, with an optional expiry in controller clock time. */
    public record CandidateAvoidance(String candidate, java.util.OptionalLong until) {
        public CandidateAvoidance {
            if (Objects.requireNonNull(candidate).isEmpty()) throw new IllegalArgumentException("empty candidate");
            Objects.requireNonNull(until);
        }
    }

    /** Original observation relied on by a quality-driven replacement. */
    public record QualityInput(long binding, long targetRevision, MemberId member, PipeId pipe, Direction direction,
                               long generation, Field field, long sampleIdentity, long sampledAt, long validUntil,
                               CarrierId connection, long counterGeneration) {
        /** The directional observation used to make a replacement decision. */
        public enum Field { HEALTH, CURRENT_RTT, BASELINE_RTT, DELIVERY, LOSS, LOAD, QUEUE_DELAY }

        /** Whether this input still refers to the same directional health episode. */
        public boolean matches(PipeHealth pipeHealth) {
            return io.zmux.internal.core.PathEvidence.matches(pipeHealth, direction, generation);
        }

        /** The precise field observation and original validity selected from the member view. */
        public CapacitySnapshot.QualitySample observation() {
            return new CapacitySnapshot.QualitySample(field, sampleIdentity, sampledAt, validUntil, connection, counterGeneration);
        }

    }

}
