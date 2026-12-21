package io.zmux.control;

import io.zmux.CapacitySnapshot;
import io.zmux.CarrierCredential;
import io.zmux.CarrierId;
import io.zmux.Direction;
import io.zmux.Directions;
import io.zmux.MemberId;
import io.zmux.PipeHealth;
import io.zmux.PipeId;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Versioned member quotas and replacement intents for a managed session.
 *
 * <p>Raise the target revision when changing quotas. A group can rotate members by age,
 * sent bytes or received bytes. A replacement must settle in all expected directions
 * before its old member drains. A quota can override both the local sending preference
 * and the receive preference requested of the peer.
 */
public final class SessionTarget {
    private final long revision;
    private final List<Group> groups;
    private final List<Replacement> replace;
    private final CarrierCredential credential;

    private SessionTarget(Builder builder) {
        revision = builder.revision;
        groups = builder.groups;
        replace = builder.replace;
        credential = builder.credential;
    }

    public long revision() { return revision; }
    public List<Group> groups() { return groups; }
    public List<Replacement> replace() { return replace; }
    public CarrierCredential credential() { return credential; }

    @Override public boolean equals(Object other) {
        return other instanceof SessionTarget that
                && revision == that.revision
                && Objects.equals(groups, that.groups)
                && Objects.equals(replace, that.replace)
                && Objects.equals(credential, that.credential);
    }

    @Override public int hashCode() {
        return Objects.hash(revision, groups, replace, credential);
    }

    public static Builder builder(long revision) { return new Builder(revision); }

    /** Builds an immutable {@link SessionTarget}. */
    public static final class Builder {
        private final long revision;
        private List<Group> groups = List.of();
        private List<Replacement> replace = List.of();
        private CarrierCredential credential = CarrierCredential.NONE;

        private Builder(long revision) {
            this.revision = revision;
        }
        public Builder groups(List<Group> value) { groups = List.copyOf(value); return this; }
        public Builder replace(List<Replacement> value) { replace = List.copyOf(value); return this; }
        public Builder credential(CarrierCredential value) { credential = Objects.requireNonNull(value); return this; }
        public SessionTarget build() { return new SessionTarget(this); }
    }

    /** A named pool with a cap on logical members per replacement batch. */
    public record Group(String id, List<Quota> quotas, Rotation rotation, int maxReplaceBatch) {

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
