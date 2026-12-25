package io.zmux.internal.core;

import io.zmux.CapacityLimits;
import io.zmux.Direction;
import io.zmux.PipeHealth;
import io.zmux.Directions;
import io.zmux.MemberId;
import io.zmux.PipeId;
import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Seq;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Projects attachment ownership and commits planned drains on the session owner. */
public final class SessionCapacity {

    /** The owner’s membership, coverage and reservations at one observation. */
    public record Snapshot(long observed, long policyRevision, long authGeneration, long epoch, Directions required,
                           Directions covered, Directions stable, List<MemberView> members, int envelope,
                           int localAttachments, int peerAttachments, int reserved, int pendingPeerJoins,
                           int localCarriers, int authorizationExecutions, CapacityLimits limits, Map<String, Directions> topology) {
        public Snapshot { members = List.copyOf(members); }
    }

    /** One member’s attachments and contribution to coverage. */
    public record MemberView(MemberId id, String candidate, boolean kept, List<PipeId> pipes, Directions expected, Directions covered,
                             Directions stable, boolean complete, boolean draining, long joinedAt, boolean rotationDue,
                             List<Path> paths) {
        public MemberView { pipes = List.copyOf(pipes); paths = List.copyOf(paths); }
    }

    /** One attachment’s health and current outbound evidence. */
    public record Path(PipeId pipe, boolean held, PipeHealth health, PathEvidence outbound, PathEvidence.Loss loss,
                       List<PathEvidence.Sample> samples, io.zmux.PeerReceiveQuality inbound) {}

    /** The carrier registration and layout attributed to a live member. */
    public record CandidateIdentity(String key, io.zmux.CarrierKind kind, String variant, List<Directions> layout) {
        public CandidateIdentity {
            Objects.requireNonNull(key);
            Objects.requireNonNull(kind);
            Objects.requireNonNull(variant);
            layout = List.copyOf(layout);
        }

        /** Whether {@code other} registers the same carrier kind, variant and layout; the cache key is not compared. */
        boolean sameRegistration(CandidateIdentity other) {
            return kind == other.kind && variant.equals(other.variant) && layout.equals(other.layout);
        }
    }

    /** Pipes that are to form one member of a candidate, which its controller may drain unless {@code keep} is set. */
    public record Attribution(String candidate, CandidateIdentity identity, List<PipeId> pipes, boolean keep) {
        public Attribution {
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(identity);
            pipes = List.copyOf(pipes);
        }
    }

    private final Session session;
    private long observed;
    private java.util.function.Consumer<MemberHealth> feedback;

    void feedback(java.util.function.Consumer<MemberHealth> observer) { feedback = observer; }

    /** One owner-committed change to a tracked member’s coverage or fault state. */
    public record MemberHealth(MemberId id, String candidate, Directions expected, Directions covered,
                               Directions stable, long at, boolean failed, boolean retired, io.zmux.carrier.CarrierFaultException.Episode episode) {}

    void holdChanged(PathSession path, Pipe pipe) {
        changed();
        publishMemberHealth(path, pipe, false, null);
    }

    void healthChanged(PathSession path, Pipe changed, io.zmux.PipeHealth before, io.zmux.PipeHealth after) {
        boolean endedStall = before != null && before.send().state() == io.zmux.DirectionHealth.State.UNAVAILABLE
                && (before.send().reason() == io.zmux.DirectionHealth.Reason.ACK_STALL
                    || before.send().reason() == io.zmux.DirectionHealth.Reason.WRITE_STALL)
                && after.send().state() == io.zmux.DirectionHealth.State.ENDED;
        boolean failed = before != null && !endedStall
                && (failed(before.send(), after.send()) || failed(before.receive(), after.receive()));
        var fault = failed ? io.zmux.carrier.CarrierFaultException.episodeOf(after.failure()) : null;
        publishMemberHealth(path, changed, failed, fault != null && fault.connection() == changed.conn() ? fault : null);
    }

    private void publishMemberHealth(PathSession path, Pipe changed, boolean failed,
                                     io.zmux.carrier.CarrierFaultException.Episode episode) {
        if (feedback == null) return;
        Member member = changed.member();
        if (member.candidate.isEmpty()) return;
        int covered = 0, stable = 0;
        boolean retired = true;
        for (PipeId id : member.pipes) {
            Pipe pipe = session.pipes.get(id.value());
            if (pipe == null || pipe.mp().retired()) continue;
            retired = false;
            int directions = path.joins.confirmedCoverage(pipe);
            covered |= directions;
            var health = pipe.mp().projection.snapshot();
            if (health != null) stable |= stableCoverage(directions, health);
        }
        if (failed) member.faultReported = true;
        feedback.accept(new MemberHealth(member.id, member.candidate, directions(member.expected), directions(covered),
                directions(stable), session.now(), failed, retired, episode));
    }

    private static int stableCoverage(int covered, PipeHealth health) {
        int settled = (health.send().settled() ? Action.DIR_OUT : 0) | (health.receive().settled() ? Action.DIR_IN : 0);
        return covered & settled;
    }

    private static int servingDirections(PipeHealth health) {
        if (!health.peerAttached()) return 0;
        return (health.send().serves() ? Action.DIR_OUT : 0) | (health.receive().serves() ? Action.DIR_IN : 0);
    }

    private static boolean failed(io.zmux.DirectionHealth before, io.zmux.DirectionHealth after) {
        if (!before.serves() || (after.state() != io.zmux.DirectionHealth.State.ENDED
                && after.state() != io.zmux.DirectionHealth.State.UNAVAILABLE)) return false;
        return switch (after.reason()) {
            case ACK_STALL, WRITE_STALL, INBOUND_SILENCE, CARRIER_ERROR, UNEXPECTED_EOF -> true;
            default -> false;
        };
    }
    private final WaitList watchers = new WaitList();
    private java.util.Map<MemberId, DrainClaim> drainClaims;

    SessionCapacity(Session session) { this.session = session; }

    long observed() { return observed; }

    void changed() {
        if (observed != -1L) observed++;
        if (!watchers.isEmpty()) watchers.wakeEvery(session.outbox);
    }

    boolean waitForChange(long since, Waiter waiter) {
        if (observed != since) return true;
        watchers.add(waiter);
        return false;
    }

    void withdraw(Waiter waiter) { watchers.remove(waiter); }

    /** Ownership of the members selected by one uncommitted change. */
    public static final class DrainClaim {
        private final Set<MemberId> members;

        private DrainClaim(Set<MemberId> members) { this.members = Set.copyOf(members); }
    }

    /**
     * The capacity changes the host began: how many are unfinished, and a turn that moves whenever one begins or ends,
     * so that two equal readings have seen the same changes.
     */
    public record HostChanges(int unfinished, long turn) {
        static final HostChanges NONE = new HostChanges(0, 0);
    }

    private HostChanges hostChanges = HostChanges.NONE;

    HostChanges hostChanges() { return hostChanges; }

    void hostChangeBegan() { hostChanges = new HostChanges(hostChanges.unfinished + 1, hostChanges.turn + 1); }

    /** Reports the end as a change of capacity: it may leave a surplus that no other event reports. */
    void hostChangeEnded() {
        hostChanges = new HostChanges(hostChanges.unfinished - 1, hostChanges.turn + 1);
        changed();
    }

    boolean drainClaimAvailable(Set<MemberId> members) {
        return drainClaims == null || members.stream().noneMatch(drainClaims::containsKey);
    }

    DrainClaim claimDrain(Set<MemberId> members) {
        if (drainClaims == null) drainClaims = new java.util.HashMap<>();
        var claim = new DrainClaim(members);
        for (var id : members) drainClaims.put(id, claim);
        changed();
        return claim;
    }

    void releaseDrain(DrainClaim claim) {
        boolean released = false;
        for (var id : claim.members) released |= drainClaims.remove(id, claim);
        if (released) changed();
    }

    void invalidateDrains() {
        if (drainClaims != null) drainClaims.clear();
    }

    /** A checked attribution: its pipes in attachment order and the members they belong to now. */
    private record Assignment(Attribution attribution, List<Pipe> pipes, Set<Member> sources) {}

    /** What keeps a valid change of an attribution from being applied. */
    public enum Conflict {
        /** The member already carries the candidate under another registration. */
        REGISTRATION,
        /** An unfinished capacity change added a member or is going to drain it. */
        CHANGE
    }

    /**
     * Checked attributions, to be applied in the same owner turn unless {@code conflict} is set. The changes that hold
     * {@code superseded} end first.
     */
    public static final class Attributions {
        private final List<Assignment> assignments;
        private final Conflict conflict;
        private final Set<DrainClaim> superseded;

        private Attributions(List<Assignment> assignments, Conflict conflict, Set<DrainClaim> superseded) {
            this.assignments = assignments;
            this.conflict = conflict;
            this.superseded = superseded;
        }

        /** The conflict of the first attribution that has one, or null. */
        public Conflict conflict() { return conflict; }

        /** The binding's own drains that would retire a member now kept. */
        public Set<DrainClaim> superseded() { return superseded; }
    }

    /**
     * Checks every attribution and changes nothing. The drains {@code withdrawn} end before they are applied;
     * {@code own} are those of the binding that asks, which give way to a member it now keeps.
     */
    Attributions check(List<Attribution> attributions, java.util.Collection<DrainClaim> withdrawn,
                       java.util.Collection<DrainClaim> own) throws io.zmux.PipeGoneException {
        var named = new java.util.HashSet<PipeId>();
        var assignments = new ArrayList<Assignment>(attributions.size());
        var superseded = new java.util.LinkedHashSet<DrainClaim>();
        for (var attribution : attributions) {
            var assignment = check(attribution, named);
            for (Member member : assignment.sources) {
                boolean attributed = !member.candidate.isEmpty();
                if (attributed && member.registeredOtherwise(attribution.candidate, attribution.identity)) {
                    return new Attributions(List.of(), Conflict.REGISTRATION, Set.of());
                }
                if (attributed && member.kept == attribution.keep) continue;
                if (attributed) requireNotDraining(member);
                var drain = drainOf(member);
                boolean yields = attributed && holds(own, drain);
                if (member.pending || (drain != null && !yields && !holds(withdrawn, drain))) {
                    return new Attributions(List.of(), Conflict.CHANGE, Set.of());
                }
                if (yields && attribution.keep) superseded.add(drain);
            }
            assignments.add(assignment);
        }
        return new Attributions(assignments, null, superseded);
    }

    /** The unfinished drain that is going to retire the member, or null. */
    private DrainClaim drainOf(Member member) { return drainClaims == null ? null : drainClaims.get(member.id); }

    /** Whether {@code drains} has the claim; never without one, which an immutable collection refuses to look up. */
    public static boolean holds(java.util.Collection<DrainClaim> drains, DrainClaim claim) {
        return claim != null && drains.contains(claim);
    }

    private void requireNotDraining(Member member) {
        for (Pipe pipe : livePipes(member)) {
            if (pipe.mp() != null && pipe.mp().health.draining()) {
                throw new IllegalArgumentException("member " + member.id.value() + " is draining");
            }
        }
    }

    private List<Pipe> livePipes(Member member) {
        return session.pipes.all().stream().filter(pipe -> pipe.member() == member && (pipe.mp() == null || !pipe.mp().retired()))
                .collect(Lists.toList());
    }

    /** The live member {@code id}, or null. */
    private Member live(MemberId id) {
        for (Pipe pipe : session.pipes.all()) {
            if (pipe.member().id.equals(id) && (pipe.mp() == null || !pipe.mp().retired())) return pipe.member();
        }
        return null;
    }

    /**
     * A checked return of a member to the host, to be applied in the same owner turn unless {@code conflict} is set.
     * The change that holds {@code superseded}, when not null, ends first.
     */
    public static final class Return {
        private final Member member;
        private final Conflict conflict;
        private final DrainClaim superseded;

        private Return(Member member, Conflict conflict, DrainClaim superseded) {
            this.member = member;
            this.conflict = conflict;
            this.superseded = superseded;
        }

        /** Whether the member has a candidate to lose. */
        public boolean changes() { return !member.candidate.isEmpty(); }

        public Conflict conflict() { return conflict; }

        /** The binding's own drain of the member, or null. */
        public DrainClaim superseded() { return superseded; }
    }

    /** Checks the return of a member and changes nothing; null without such a member. {@code own} is as in {@link #check}. */
    Return checkReturn(MemberId id, java.util.Collection<DrainClaim> own) {
        var member = live(id);
        if (member == null) return null;
        if (member.candidate.isEmpty()) return new Return(member, null, null);
        requireNotDraining(member);
        var drain = drainOf(member);
        if (member.pending || (drain != null && !holds(own, drain))) return new Return(member, Conflict.CHANGE, null);
        return new Return(member, null, drain);
    }

    /**
     * Applies a checked return and gives the member's pipes: the caller applies the topology to them and reports the
     * change. The pipes keep the settings in force, but a later quota applies its own again.
     */
    List<Pipe> giveBack(Return checked) {
        var member = checked.member;
        member.candidate = "";
        member.identity = null;
        member.kept = false;
        member.preferences = null;
        member.rotation(0, 0);
        return livePipes(member);
    }

    /**
     * Applies checked attributions; this cannot fail. Returns the pipes whose attribution changed: the caller applies
     * the topology to them and reports the change.
     */
    List<Pipe> attribute(Attributions checked) {
        var changed = new ArrayList<Pipe>();
        for (var assignment : checked.assignments) if (assign(assignment)) changed.addAll(assignment.pipes);
        return changed;
    }

    private Assignment check(Attribution attribution, Set<PipeId> named) throws io.zmux.PipeGoneException {
        var claimed = matchLayout(attribution, named);
        var pipes = new ArrayList<Pipe>(claimed.size());
        var sources = new java.util.LinkedHashSet<Member>();
        for (Pipe pipe : session.pipes.all()) {
            if (!claimed.contains(pipe)) continue;
            pipes.add(pipe);
            sources.add(pipe.member());
        }
        // The one member of this candidate already: only its keep can change.
        boolean attributed = sources.size() == 1 && Seq.first(sources).candidate.equals(attribution.candidate)
                && session.pipes.all().stream().allMatch(pipe -> pipe.member() != Seq.first(sources) || claimed.contains(pipe));
        if (!attributed) {
            for (Pipe pipe : pipes) requireClaimable(pipe);
            for (Member member : sources) requireClaimable(member, pipes);
        }
        return new Assignment(attribution, pipes, sources);
    }

    /** The claimed pipes, whose carriers and directions match the registration one to one. */
    private Set<Pipe> matchLayout(Attribution attribution, Set<PipeId> named) throws io.zmux.PipeGoneException {
        var identity = attribution.identity;
        var layout = new ArrayList<>(identity.layout);
        var claimed = new java.util.HashSet<Pipe>();
        boolean fits = true;
        for (PipeId id : attribution.pipes) {
            if (!named.add(id)) throw new IllegalArgumentException("pipe " + id + " is claimed more than once");
            Pipe pipe = session.pipes.get(id.value());
            if (pipe == null) throw new io.zmux.PipeGoneException(id, null);
            if (pipe.mp() != null && pipe.mp().retired()) throw pipe.receipt.gone();
            if (identity.kind != pipe.carrier() || !identity.variant.equals(pipe.variant())) {
                throw new IllegalArgumentException("candidate " + attribution.candidate + " has carrier " + identity.kind + " variant '"
                        + identity.variant + "', pipe " + id + " has carrier " + pipe.carrier() + " variant '" + pipe.variant() + "'");
            }
            fits &= layout.remove(directions(configuredDirections(pipe)));
            claimed.add(pipe);
        }
        if (!fits || !layout.isEmpty()) {
            throw new IllegalArgumentException("the claimed pipes do not match the layout of candidate " + attribution.candidate);
        }
        return claimed;
    }

    private void requireClaimable(Pipe pipe) {
        Attach attach = pipe.mp();
        // Pipe 0 belongs to both ends; any other pipe to the end that joined it.
        if (attach != null && pipe.id != 0 && !attach.joinerLocal) {
            throw new IllegalArgumentException("pipe " + pipe.id + " was joined by the peer");
        }
        if (attach != null && attach.health.draining()) throw new IllegalArgumentException("pipe " + pipe.id + " is draining");
        int working = session.path() instanceof PathSession path ? path.joins.workingDirections(pipe)
                : servingDirections(session.pipeHealth(pipe));
        if (working != configuredDirections(pipe)) {
            throw new IllegalArgumentException("pipe " + pipe.id + " is not confirmed in every direction");
        }
    }

    /** Requires a whole member without a candidate. */
    private static void requireClaimable(Member member, List<Pipe> claimed) {
        int named = 0;
        for (Pipe pipe : claimed) if (pipe.member() == member) named++;
        if (named != member.expectedAttachments) {
            throw new IllegalArgumentException("member " + member.id.value() + " has further pipes or is incomplete");
        }
        if (!member.candidate.isEmpty()) {
            throw new IllegalArgumentException("member " + member.id.value() + " already belongs to candidate " + member.candidate);
        }
    }

    /** Forms the member; false when nothing changed. */
    private boolean assign(Assignment assignment) {
        var member = java.util.Collections.min(assignment.sources, java.util.Comparator.comparing(source -> source.id.value(), Long::compareUnsigned));
        // A change that named the candidate itself recorded no registration.
        if (member.identity == null) member.identity = assignment.attribution.identity;
        boolean keepChanged = member.kept != assignment.attribution.keep;
        member.kept = assignment.attribution.keep;
        if (!member.candidate.isEmpty()) return keepChanged;
        member.candidate(assignment.attribution.candidate);
        for (Member source : assignment.sources) member.joinedAt = Math.min(member.joinedAt, source.joinedAt);
        // An unattributed member has no quota, so there are no preferences or rotation counts to merge.
        member.pipes.clear();
        member.expected = 0;
        for (Pipe pipe : assignment.pipes) {
            member.pipes.add(PipeId.of(pipe.id));
            member.expected |= configuredDirections(pipe);
        }
        member.expectedAttachments = assignment.pipes.size();
        session.pipes.regroup(assignment.pipes, member);
        return true;
    }

    /** The session's side of a member. Its layout is fixed when its first carrier is handed over, or by the claim that forms it. */
    public static final class Member {
        private final MemberId id;
        private String candidate;
        private CandidateIdentity identity;
        private boolean faultReported;
        private boolean pending;
        private boolean kept;
        private int expected;
        private int expectedAttachments;
        private final List<PipeId> pipes = new ArrayList<>();
        private Tiers.PipeSettings preferences;
        private long joinedAt = Time.NEVER;
        private long sent, received, sendLimit, receiveLimit;

        boolean rotationDue() { return (sendLimit > 0 && sent >= sendLimit) || (receiveLimit > 0 && received >= receiveLimit); }

        boolean rotating() { return sendLimit > 0 || receiveLimit > 0; }

        void rotation(long send, long receive) {
            if (send != sendLimit && sendLimit == 0) sent = 0;
            if (receive != receiveLimit && receiveLimit == 0) received = 0;
            sendLimit = send;
            receiveLimit = receive;
        }

        boolean record(boolean sending, long bytes) {
            if (!rotating()) return false;
            boolean before = rotationDue();
            if (sending) sent = Time.add(sent, bytes);
            else received = Time.add(received, bytes);
            return !before && rotationDue();
        }

        void confirmed(long now) {
            if (joinedAt == Time.NEVER) joinedAt = now;
        }

        Member(MemberId id, String candidate, int expected, int expectedAttachments) {
            this.id = id;
            this.candidate = candidate;
            this.expected = expected;
            this.expectedAttachments = expectedAttachments;
        }

        /** The stable ID allocated by the session owner. */
        public MemberId id() { return id; }

        public void attribute(CandidateIdentity identity) { this.identity = identity; }

        /** Whether an unfinished change added this member and may still roll it back. */
        public void pending(boolean value) { pending = value; }

        void checkIdentity(String candidate, CandidateIdentity next) {
            if (registeredOtherwise(candidate, next)) throw new IllegalArgumentException("live candidate identity changed");
        }

        /** The key is the member's own attribution: another key (a rekeyed candidate, another controller) is no change. */
        private boolean registeredOtherwise(String candidate, CandidateIdentity next) {
            return this.candidate.equals(candidate) && identity != null && !identity.sameRegistration(next);
        }

        public boolean faultReported() { return faultReported; }

        String candidate() { return candidate; }
        void candidate(String source) { candidate = source; }

        void joined(PipeId pipe) { pipes.add(pipe); }
    }

    private static final class Coverage {
        private int covered;
        private int stable;
        private final List<Path> paths = new ArrayList<>();
        private int fullAttachments;
        private int attached;
        private boolean draining;

        void include(int service, int settled) {
            covered |= service;
            stable |= settled;
        }
    }

    Snapshot snapshot(int carriers, int authorizationExecutions) {
        var members = new LinkedHashMap<Member, Coverage>();
        var total = new Coverage();
        PathSession path = session.path() instanceof PathSession multipath ? multipath : null;
        int local = 0, peer = 0;
        for (Pipe pipe : session.pipes.all()) {
            Attach attach = pipe.mp();
            if (attach == null ? !session.established() : attach.retired()) continue;
            if (attach == null ? session.initiator() : attach.joinerLocal) {
                if (attach == null || !attach.joining.held()) local++;
            } else peer++;
            var health = session.pipeHealth(pipe);
            int covered, attached;
            if (path != null) {
                attached = path.joins.attachedCoverage(pipe);
                covered = pipe.held() ? 0 : attached;
            } else covered = attached = servingDirections(health);
            int stable = stableCoverage(covered, health);
            var member = members.computeIfAbsent(pipe.member(), key -> new Coverage());
            var quality = pipe.out() == null ? null : pipe.out().snd.quality(health.send(), session.now(), session.config());
            var loss = quality == null ? null : session.publishedLoss(pipe.id);
            if (quality != null) pipe.out().snd.qualityEvidence.observe(quality, loss, session.now());
            var receive = session.peerQuality() == null || pipe.in() == null ? null
                    : session.peerQuality().view(pipe, session.now(), session.config().rttEvidenceValidity());
            List<PathEvidence.Sample> samples = quality == null ? List.of()
                    : pipe.out().snd.qualityEvidence.latest(session.conn.receiveAccount());
            if (session.peerQuality() != null) {
                for (var sample : samples) session.peerQuality().track(sample.validUntil());
            }
            member.paths.add(new Path(PipeId.of(pipe.id), pipe.held(), health, quality, loss, samples, receive));
            member.include(covered, stable);
            member.draining |= attach != null && attach.health.draining();
            // Completeness looks through a hold; service and coverage do not.
            member.attached |= attached;
            if (attached == configuredDirections(pipe)) member.fullAttachments++;
            total.include(covered, stable);
        }
        List<MemberView> views = new ArrayList<>(members.size());
        members.forEach((member, coverage) -> views.add(new MemberView(member.id, member.candidate, member.kept, member.pipes,
                directions(member.expected), directions(coverage.covered), directions(coverage.stable),
                coverage.fullAttachments == member.expectedAttachments && coverage.attached == member.expected, coverage.draining,
                member.joinedAt, member.rotationDue(), coverage.paths)));
        long epoch = 0;
        int pending = 0, reserved = 0;
        if (path != null) {
            epoch = path.joins.epoch();
            pending = path.joins.pendingPeerJoins();
            reserved = path.joins.reservedJoins();
        }
        var policy = session.sessionPolicy();
        return new Snapshot(observed, policy.revision(), session.authGeneration(), epoch, Directions.BOTH,
                directions(total.covered), directions(total.stable), views, session.config().sessionPolicy().limits().attachmentLimit(),
                local, peer, reserved, pending, carriers, authorizationExecutions, policy.limits(), policy.topology());
    }

    boolean validQualityInput(MemberId member, PipeId id, Direction direction, long generation, PathEvidence.Sample sample) {
        var pipe = session.pipes.get(id.value());
        if (pipe == null || (pipe.mp() != null && pipe.mp().retired()) || !pipe.member().id().equals(member)) return false;
        long now = session.now();
        if (direction == Direction.INBOUND && sample.field() != PathEvidence.Field.HEALTH) {
            return pipe.in() != null && generation == pipe.id && pipe.in().quality() != null && now >= sample.sampledAt()
                    && pipe.in().quality().evidence.contains(sample, now);
        }
        var health = session.pipeHealth(pipe);
        if (!PathEvidence.matches(health, direction, generation)) return false;
        if (sample.field() == PathEvidence.Field.HEALTH) return true;
        if (pipe.out() == null || direction != Direction.OUTBOUND || now < sample.sampledAt()) return false;
        var evidence = pipe.out().snd.qualityEvidence;
        evidence.observe(pipe.out().snd.quality(health.send(), now, session.config()), session.publishedLoss(pipe.id), now);
        return evidence.contains(sample, now);
    }

    /** Applies a quota's settings; false for a member that is gone or without a candidate, whose settings are the host's. */
    boolean setMemberPolicy(PathSession path, MemberId id, Tiers.PipeSettings next, long sendLimit, long receiveLimit) {
        var member = live(id);
        if (member == null || member.candidate.isEmpty()) return false;
        member.rotation(sendLimit, receiveLimit);
        if (next.equals(member.preferences)) return true;
        member.preferences = next;
        for (PipeId pipeId : member.pipes) {
            Pipe pipe = session.pipes.get(pipeId.value());
            if (pipe == null) continue;
            if (pipe.out() == null) {
                path.tiers.setPipe(pipe.id, next.toBuilder().sendPriority(null).sendStandby(null).weight(null).build());
            } else if (pipe.in() == null) {
                path.tiers.setPipe(pipe.id, next.toBuilder().recvPriority(null).recvStandby(null).build());
            } else path.tiers.setPipe(pipe.id, next);
        }
        return true;
    }

    boolean drain(PathSession path, Set<MemberId> ids, long minimumEpoch,
                  java.util.function.Predicate<List<PipeId>> beforeDrain) {
        if (path.joins.epoch() < minimumEpoch) return false;
        var selected = new ArrayList<Pipe>();
        var found = new java.util.HashSet<MemberId>();
        int remaining = 0;
        for (Pipe pipe : session.pipes.all()) {
            if (pipe.mp().retired()) continue;
            MemberId member = pipe.member().id();
            if (ids.contains(member)) {
                found.add(member);
                if (!pipe.mp().health.draining()) selected.add(pipe);
            } else {
                remaining |= path.joins.confirmedCoverage(pipe);
            }
        }
        if (!found.equals(ids)) return false;
        if (remaining != Action.DIR_BIDI && selected.stream().anyMatch(pipe -> !pipe.held())) return false;
        if (beforeDrain != null && !beforeDrain.test(selected.stream().map(pipe -> new PipeId(pipe.id)).collect(Lists.toList()))) return false;
        for (Pipe pipe : selected) path.health.removePipe(pipe.id, true);
        return true;
    }

    boolean drainPipe(PathSession path, long id) {
        Pipe selected = session.pipes.get(id);
        if (selected == null || selected.mp().retired()) return false;
        if (selected.mp().health.draining()) return true;
        if (drainClaims != null && drainClaims.containsKey(selected.member().id())) return false;
        if (selected.held()) return path.health.removePipe(id, true);
        int remaining = 0;
        for (Pipe pipe : session.pipes.all()) {
            if (pipe != selected) remaining |= path.joins.confirmedCoverage(pipe);
            if (remaining == Action.DIR_BIDI) return path.health.removePipe(id, true);
        }
        return false;
    }

    boolean rollback(PathSession path, MemberId member) {
        int remaining = 0;
        var selected = new ArrayList<Pipe>();
        for (Pipe pipe : session.pipes.all()) {
            if (pipe.mp().retired()) continue;
            if (pipe.member().id().equals(member)) selected.add(pipe);
            else remaining |= path.joins.confirmedCoverage(pipe);
        }
        // Preserve just the confirmed attachments that still supply unique service.
        boolean complete = true;
        for (Pipe pipe : selected) {
            int coverage = path.joins.confirmedCoverage(pipe);
            if ((coverage & ~remaining) != 0) {
                remaining |= coverage;
                complete = false;
            } else {
                path.health.removePipe(pipe.id, coverage != 0);
            }
        }
        return complete;
    }

    private static Directions directions(int mask) {
        return switch (mask) {
            case Action.DIR_IN -> Directions.RECEIVE;
            case Action.DIR_OUT -> Directions.SEND;
            case Action.DIR_BIDI -> Directions.BOTH;
            default -> Directions.NONE;
        };
    }

    static int configuredDirections(Pipe pipe) {
        return (pipe.in() == null ? 0 : Action.DIR_IN) | (pipe.out() == null ? 0 : Action.DIR_OUT);
    }
}
