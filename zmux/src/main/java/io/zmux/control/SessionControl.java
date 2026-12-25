package io.zmux.control;

import io.zmux.Attempt;

import io.zmux.CapacityChange;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.CapacityChangeException;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.Directions;
import io.zmux.JoinTimeoutException;
import io.zmux.MemberId;
import io.zmux.MemberSpec;
import io.zmux.SessionClosedException;
import io.zmux.SessionEvent;
import io.zmux.ZmuxException;
import io.zmux.ZmuxSession;

import io.zmux.internal.util.Seq;
import java.io.IOException;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import io.zmux.internal.core.SessionCapacity;
import io.zmux.internal.core.Time;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.util.Bytes;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Lists;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/** The target binding of one session. The session retains its attached carriers when the binding stops. */
public final class SessionControl implements AutoCloseable {
    /**
     * What prevents further progress: one closed set, the same in every binding, each with a stable name
     * ({@link #reason()}). {@link #NONE} is no block.
     */
    public enum Blocking {
        /** Nothing blocks. */
        NONE,
        /** The host or protocol has no room for another attachment. */
        BLOCKED_CAPACITY,
        /** The domain has no free opener slot. */
        BLOCKED_EXECUTION,
        /** The domain has too few attachment cleanup permits. */
        BLOCKED_CLEANUP,
        /** The domain cannot accept another pending owner. */
        QUEUE_FULL,
        /** No complete replacement fits the available Join headroom. */
        NO_JOIN_CAPACITY,
        /** Authorization or the current directional topology excludes the requested directions. */
        UNAUTHORIZED,
        /** No registered candidate can supply the required member. */
        NO_ELIGIBLE_CANDIDATE,
        /** Every remaining candidate is avoided by a replace intent. */
        CANDIDATE_AVOIDED,
        /** A candidate waits for its recovery time. */
        RECOVERY_WAIT,
        /** A candidate waits for its ordinary cooldown or, for an ordinary start, the end of a direction degradation. */
        COOLING,
        /** A candidate waits for the peer's authenticated retry time. */
        PEER_RETRY,
        /** A candidate waits for its Join refusal backoff. */
        REFUSAL_BACKOFF,
        /** The host requires a later start for the candidate. */
        DIAL_AFTER,
        /** Further starts wait for the attempt in flight on the same key. */
        IN_FLIGHT,
        /** A started member waits for confirmation. */
        CONFIRMATION,
        /** A replacement waits for its new member to become stable. */
        STABILITY,
        /** A proposed retirement would remove required coverage. */
        COVERAGE,
        /** A change waits for the session's epoch to advance. */
        EPOCH,
        /** A newer target revision superseded the work. */
        STALE_TARGET,
        /** A quality-driven replacement needs fresh observations. */
        STALE_DECISION,
        /** No time remains for an attempt. */
        DEADLINE,
        /** The binding stopped or the controller no longer accepts work. */
        OWNER_CLOSED;

        /**
         * The stable name ({@code blocked_capacity}, {@code cooling}, ...); empty for {@link #NONE}, which is the
         * absence of a block and has no name (the other bindings report none: no block at all).
         */
        public java.util.Optional<String> reason() {
            return this == NONE ? java.util.Optional.empty() : java.util.Optional.of(name().toLowerCase(java.util.Locale.ROOT));
        }

        /** The reason a start blocked by the cache's {@code suppression} reports: the one table of the two. */
        static Blocking of(CarrierCache.Suppression suppression) {
            return switch (suppression) {
                case ALREADY_IN_FLIGHT -> IN_FLIGHT;
                case RECOVERY_WAIT -> RECOVERY_WAIT;
                case COOLING -> COOLING;
                case PEER_RETRY -> PEER_RETRY;
                case REFUSAL_BACKOFF -> REFUSAL_BACKOFF;
                case DIAL_AFTER -> DIAL_AFTER;
                case COVERAGE -> NO_ELIGIBLE_CANDIDATE;
                case UNAUTHORIZED -> UNAUTHORIZED;
                case DEADLINE -> DEADLINE;
                case STALE -> STALE_TARGET;
                case CANDIDATE_AVOIDED -> CANDIDATE_AVOIDED;
            };
        }
    }

    /** The last committed controller observation, with the anchor of each quota that has carrier affinity. */
    public record Snapshot(long generation, Long predecessor, long targetRevision, CapacitySnapshot capacity, Blocking blocked,
                           List<Long> attempts, Long nextRetry, SessionController.Occupancy occupancy, List<AnchorView> anchors,
                           List<ReplacementState> replacements, List<QuotaRoles> roles) {
        public Snapshot {
            attempts = List.copyOf(attempts);
            anchors = List.copyOf(anchors);
            replacements = List.copyOf(replacements);
            roles = List.copyOf(roles);
        }
    }

    /**
     * A quota with a primary percent and its primary and standby members as last applied, each in member ID order.
     * The roles are process-local: a new binding derives them again.
     */
    public record QuotaRoles(String group, String quota, int primaryPercent, List<MemberId> primary, List<MemberId> standby) {
        public QuotaRoles {
            Objects.requireNonNull(group);
            Objects.requireNonNull(quota);
            primary = List.copyOf(primary);
            standby = List.copyOf(standby);
        }
    }

    /** Whether the controller still needs to settle a member's replacement. */
    public enum ReplacementOutcome { PENDING, DONE, ABANDONED }
    /** The member and coverage observations that explain a replacement outcome. */
    public enum ReplacementReason { PRESENT, DRAINING, AWAITING_COVERAGE, RETIRED, GONE }

    /** The owner-observed outcome of one member named by a replacement intent. */
    public record ReplacementState(String intent, MemberId member, ReplacementOutcome state, ReplacementReason reason) {}

    /**
     * A quota's anchor candidate, the candidate it would return to and when that return becomes eligible in owner
     * time (empty when unknown or already eligible from the start).
     */
    public record AnchorView(String group, String quota, java.util.Optional<String> anchor,
                             java.util.Optional<String> returnCandidate, java.util.Optional<Long> returnEligibleAt) {}

    private record Target(SessionTarget value, CompletableFuture<Void> changed) {}
    private record Slot(SessionTarget.Group group, SessionTarget.Quota quota) {}
    private record Provision(Candidate candidate, SessionTarget.Quota quota) {}
    private record Recovery(Provision provision, Transaction change, Opening attempt) {
        void closeChange() { change.close(); }
        void cancelUnneeded() { change.cancelUnneeded(); }
    }
    private record RecoveryStart(Recovery recovery, Blocking blocked) {}
    /**
     * One recovery start opportunity: the first available candidate and the blocked prefix of its ranking.
     * If none is available, the plan also carries the next retry and includes every blocked candidate.
     */
    private record RecoveryPlan(Provision available, Long retry, Blocking blocked,
                                List<SessionController.BlockedStart> suppressed) {}
    private record ReplacementPlan(LinkedHashSet<MemberId> retire, Map<String, Long> avoid, long epoch, boolean stale) {}
    /**
     * A member's applied preferences, the quota it is matched to, whether that quota has a primary ratio, and whether
     * the ratio keeps the member standby.
     */
    private record MemberPolicy(SessionTarget.Preferences preferences, SessionTarget.Rotation rotation, QuotaAnchors.Key quota,
                                boolean ratio, boolean standby) {
        /** Whether applying this policy over {@code previous} flips a role: a member of a ratio quota joins standby. */
        boolean flips(MemberPolicy previous) {
            return previous != null ? previous.standby != standby : ratio && !standby;
        }
    }
    private record Plan(List<Provision> add, Set<MemberId> drain, long epoch,
                        Blocking blocked, Long retry, String pool, int heldBehind, QuotaAnchors.Start start) {
        Plan(List<Provision> add, Set<MemberId> drain, long epoch, Blocking blocked, Long retry, String pool) {
            this(add, drain, epoch, blocked, retry, pool, 0, null);
        }
    }

    private final long generation;
    private final Long predecessor;
    private final SessionController controller;
    private final SessionController.Owner owner;
    private final ZmuxSession session;
    private final java.util.concurrent.ConcurrentHashMap<String, Long> dialAfter;
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private final CompletableFuture<Void> stop = new CompletableFuture<>();
    private final Thread worker;
    private final MemberFeedback feedback;
    // The active resume grace deadline, recorded on the session owner.
    private volatile long grace = Time.NEVER;
    private Runnable unwatchSuspension = () -> {};
    private volatile Target target;
    private volatile Snapshot snapshot;
    private CompletableFuture<Snapshot> nextSnapshot;
    private Throwable snapshotFailure;
    // Only the session owner mutates the registered batches.
    private final Set<Transaction> changes = new LinkedHashSet<>();
    private String lastPool;
    private long epochRequested;
    private boolean requestedEpoch;
    // The applied member policies; their standby flags are the primary ratio's only state.
    private volatile Map<MemberId, MemberPolicy> installed = Map.of();
    // Capacity notifications sent for role flips; read by tests only.
    private final java.util.concurrent.atomic.AtomicLong roleNotifications = new java.util.concurrent.atomic.AtomicLong();
    private final QuotaAnchors anchors;
    // Replacement intents whose members all drained; each re-derives the anchors once.
    private final Set<String> readopted = new java.util.HashSet<>();
    private volatile List<AnchorView> anchorViews = List.of();
    // The worker records successful drain commits, then publishes their outcomes with capacity.
    private final Set<MemberId> replaced = new java.util.HashSet<>();
    // The capacity the planner last read; anchor availability applies its topology.
    private volatile CapacitySnapshot planned;
    // The host's capacity changes as of planned.
    private volatile SessionCapacity.HostChanges plannedHost;
    // The host's accepted direction degradations; replaced whole on the session owner.
    private volatile CandidateEligibility eligibility = CandidateEligibility.NONE;
    // Per quota with affinity: outstanding starts already charged one in-flight suppression.

    SessionControl(SessionController controller, SessionController.Owner owner, ZmuxSession session, SessionTarget target, CapacitySnapshot initial, long generation, Long predecessor) {
        this.generation = generation;
        this.predecessor = predecessor;
        this.controller = controller;
        this.owner = owner;
        this.session = session;
        dialAfter = new java.util.concurrent.ConcurrentHashMap<>(controller.initialDialAfter());
        this.target = new Target(target, new CompletableFuture<>());
        snapshot = new Snapshot(generation, predecessor, target.revision(), initial, Blocking.NONE, List.of(), null,
                owner.occupancy(), List.of(), replacements(target, initial), roles(target, initial));
        planned = initial;
        anchors = new QuotaAnchors(QuotaAnchors.ports(controller, () -> planned, this::after,
                (candidate, need, now) -> eligibility.degradedUntil(candidate, need, now, planned)));
        feedback = new MemberFeedback(controller, session);
        worker = ZmuxThreads.unstarted("zmux-session-control", this::run);
    }

    ZmuxSession session() { return session; }
    SessionController controller() { return controller; }
    long generation() { return generation; }

    long revision() { return target.value().revision(); }

    final class Fence {
        private final Target desired;

        private Fence(Target desired) { this.desired = desired; }

        long generation() { return generation; }
        long revision() { return desired.value().revision(); }

        /**
         * Whether a plan of the last pass may still drain the members: the target names each for replacement, or it is the
         * controller's to drain and no change of the host is unfinished or began since the pass.
         */
        boolean mayDrain(CapacitySnapshot capacity, Set<MemberId> members) {
            var host = ACCESS.driver(session).core().hostChanges();
            boolean undisturbed = host.unfinished() == 0 && host.equals(plannedHost);
            return capacity.members().stream().filter(member -> members.contains(member.id()) && !named(member.id()))
                    .allMatch(member -> undisturbed && !member.kept() && !member.candidate().isEmpty());
        }

        /** Whether a replacement intent of the target names the member. */
        private boolean named(MemberId member) {
            return desired.value().replace().stream().anyMatch(intent -> intent.members().contains(member));
        }

        /** Whether the retirement this target asked for still holds: the owner-side drain admission. */
        boolean evidenceValid(CapacitySnapshot capacity) {
            return SessionControl.this.evidenceValid(desired.value(), capacity);
        }

        boolean current() {
            return ACCESS.binding(session).control.get() == SessionControl.this && target == desired && !stop.isDone();
        }

        Object submit(io.zmux.internal.loop.Operation.Step step, Object stale) throws IOException {
            return ACCESS.run(session, op -> current() ? step.attempt(op) : stale);
        }

        void commit(Runnable step) {
            if (current()) step.run();
        }

        void track(Transaction change) { changes.add(change); }
        void untrack(Transaction change) { changes.remove(change); }

        void demand() {
            var capacity = ACCESS.capacity(session);
            owner.recoveryDemand(wanted(capacity, missing(capacity)));
        }
    }

    Fence fence() { return new Fence(target); }

    /**
     * The controller's candidates changed cache keys: the recovery demand follows the new keys, start
     * suppressions of keys no candidate uses any longer are dropped, and the binding plans again.
     */
    void rekeyed() {
        try {
            new Fence(target).submit(op -> {
                fence().demand();
                return null;
            }, null);
        } catch (IOException ended) {
            // The session is gone: its binding withdraws the demand itself.
        }
    }

    // One transaction owns the staggered alternatives and their absolute deadline.
    final class RecoveryBatch {
        private final Fence fence;
        private final Set<Transaction> active = new LinkedHashSet<>();
        private long id;
        private long deadline = Time.NEVER;
        private boolean adopted, closed;
        private CapacityChange.Status lastRollback;

        private RecoveryBatch(Fence fence) { this.fence = fence; }

        long bound(long end) { return Math.min(deadline, end); }

        long reserve(Transaction change, long end, int attachments) {
            active.add(change);
            if (id == 0) {
                id = ACCESS.binding(session).nextCapacityBatch();
                deadline = end;
                ACCESS.driver(session).controlEvent(new SessionEvent.BatchReserved(generation, fence.revision(), id,
                        ACCESS.driver(session).core().now(), deadline, attachments));
            }
            return id;
        }

        void tighten(long cutoff) {
            if (cutoff >= deadline) return;
            deadline = cutoff;
            for (var change : active) change.tightenDeadline(cutoff);
        }

        void remove(Transaction change, CapacityChange.Status status) {
            active.remove(change);
            if (status != CapacityChange.Status.COMMITTED) lastRollback = status;
        }

        /** The candidates of the batch's attempts that have an ID and no result yet. */
        List<String> running() {
            var result = new ArrayList<String>();
            for (var change : active) {
                var attempt = change.attempt();
                if (attempt != null && attempt.id() != 0 && attempt.result() == null) result.add(attempt.snapshot().candidate());
            }
            return result;
        }

        Directions need(CapacitySnapshot capacity) {
            var need = capacity.required();
            for (var member : capacity.members()) {
                if (active.stream().noneMatch(change -> change.owns(member.id()))) need = difference(need, member.covered());
            }
            return need;
        }

        void confirmed(Transaction change) {
            adopted = true;
            change.terminateOnOwner(CapacityChange.Status.COMMITTED, null);
            var remaining = need(ACCESS.capacity(session));
            for (var other : List.copyOf(active)) {
                if (!intersects(remaining, other.supplies())) other.terminateOnOwner(CapacityChange.Status.CANCELLED,
                        Attempt.Disposition.NO_LONGER_NEEDED);
            }
            fence.demand();
        }

        void close(CapacityChange.Status reason) {
            if (closed) return;
            closed = true;
            boolean rolledBack = !adopted || !active.isEmpty();
            for (var change : List.copyOf(active)) change.terminateOnOwner(reason, null);
            if (id != 0 && rolledBack) ACCESS.driver(session).controlEvent(new SessionEvent.BatchRolledBack(
                    generation, fence.revision(), id, ACCESS.driver(session).core().now(), lastRollback == null ? reason : lastRollback));
            if (recoveryBatch == this) recoveryBatch = null;
        }
    }

    private RecoveryBatch recoveryBatch;

    /** The live recovery transaction: its batch, the directions it still needs and its running candidates. */
    record RecoveryView(long batch, Directions need, List<String> attempts) {}

    /** The live recovery transaction as the session owner sees it, or null when none runs. */
    RecoveryView recoveryView() throws IOException {
        return (RecoveryView) ACCESS.run(session, op -> {
            var live = recoveryBatch;
            return live == null ? null : new RecoveryView(live.id, live.need(ACCESS.capacity(session)), live.running());
        });
    }

    private void terminateChanges(CapacityChange.Status reason) {
        if (recoveryBatch != null) recoveryBatch.close(reason);
        for (var change : List.copyOf(changes)) change.terminateOnOwner(reason, null);
    }

    void install(SessionControl previous) {
        ACCESS.driver(session).post(() -> {
            unwatchSuspension = ACCESS.driver(session).core().watchSuspension(deadline -> grace = deadline);
            grace = ACCESS.driver(session).core().recoveryCutoff(0);
        });
        fence().demand();
        if (previous == null) feedback.start();
        else {
            feedback.takeOver(previous.feedback);
            owner.inheritOpportunities(previous.owner, previous.target.value(), target.value());
            previous.revoke();
        }
    }

    private Set<Candidate> wanted(CapacitySnapshot capacity, Directions need) {
        var result = new LinkedHashSet<Candidate>();
        for (var c : controller.candidates()) {
            if (c.opener().isPresent() && !c.attachments().isEmpty() && intersects(need, c.member().directions()) && allowed(capacity, c)) result.add(c);
        }
        return result;
    }

    /** The binding's outage journal after recording the current coverage, or null without one. */
    CarrierCache.Outage outageForAttempt() { return feedback.outage(); }

    void detach() {
        revoke();
        ACCESS.driver(session).post(() -> unwatchSuspension.run());
        feedback.close();
    }

    /** Withdraws the unfinished changes of the current binding; on the owner. */
    void withdrawChanges() { fence().commit(() -> terminateChanges(CapacityChange.Status.CANCELLED)); }

    private void revoke() {
        withdrawChanges();
        stop.complete(null);
        owner.recoveryDemand(Set.of());
        owner.withdraw();
        ACCESS.driver(session).publishCompletion(() -> done.complete(null));
    }

    void start() { worker.start(); }

    /** Validates and publishes an entire new target revision. */
    public synchronized void setTarget(SessionTarget next) throws IOException {
        if (!fence().current()) throw new SessionController.StaleBindingException();
        controller.validate(Objects.requireNonNull(next));
        controller.checkEnvelope(next, session.membership().capacity());
        var current = target;
        if (next.equals(current.value())) return;
        if (Long.compareUnsigned(next.revision(), current.value().revision()) <= 0) {
            throw new IllegalArgumentException("stale or conflicting target revision " + Long.toUnsignedString(current.value().revision()));
        }
        new Fence(current).submit(op -> {
            for (var replacement : next.replace()) for (var input : replacement.evidence()) {
                if (input.binding() != generation || input.targetRevision() != current.value().revision()
                        || !ACCESS.valid(session, input)) {
                    return new SessionController.StaleDecisionException();
                }
            }
            try { owner.enqueue(); } catch (IllegalStateException unavailable) { return unavailable; }
            var installed = new Target(next, new CompletableFuture<>());
            var renewed = new Fence(installed);
            var explicit = new LinkedHashSet<MemberId>();
            if (renewsReplacement(current.value(), next)) {
                for (var intent : next.replace()) explicit.addAll(intent.members());
            }
            if (recoveryBatch != null) recoveryBatch.close(CapacityChange.Status.STALE_TARGET);
            for (var change : List.copyOf(changes)) {
                if (!change.renewReplacement(renewed, explicit)) change.terminateOnOwner(CapacityChange.Status.STALE_TARGET, null);
            }
            target = installed;
            fence().demand();
            ACCESS.driver(session).core().targetChanged(generation, next.revision(), false, null);
            return null;
        }, new SessionController.StaleBindingException());
        current.changed().complete(null);
    }

    private static boolean renewsReplacement(SessionTarget current, SessionTarget next) {
        if (!current.groups().equals(next.groups()) || current.replace().size() != next.replace().size()) return false;
        for (int i = 0; i < current.replace().size(); i++) {
            var old = current.replace().get(i);
            var fresh = next.replace().get(i);
            if (!old.id().equals(fresh.id()) || !old.members().equals(fresh.members())
                    || old.minEpoch() != fresh.minEpoch() || !old.avoid().equals(fresh.avoid())) return false;
        }
        return true;
    }

    /**
     * Attributes confirmed pipes, such as one the host added after the binding, to a registered candidate as one
     * member. The controller then treats the member as one it opened: it fills quotas, rotates and drains once the
     * target no longer wants it. Claiming a member of the same candidate again succeeds without a change,
     * whatever its state, and with another {@code keep} only sets that; keeping it withdraws this binding's own unfinished
     * change that would drain it. A refused claim changes nothing either. A claim starts nothing and leaves an attempt already
     * running alone.
     *
     * @throws io.zmux.NoEligibleCandidateException if the candidate is unregistered
     * @throws io.zmux.PipeGoneException if a pipe is unknown or gone
     * @throws io.zmux.CapacityChangeException if an unfinished capacity change added a member or is going to drain it
     *         ({@link io.zmux.CapacityChangeException.Reason#BLOCKED_CAPACITY})
     * @throws IllegalArgumentException if a pipe is named twice, was joined by the peer, is draining, is not confirmed
     *         or differs from the candidate in kind or variant; if the pipes do not match its layout one to one; or if
     *         they are not whole members without a candidate; or if the claim changes {@code keep} of a draining member
     * @throws SessionController.StaleDecisionException if the member was attributed under another registration of the
     *         candidate
     * @throws SessionController.StaleBindingException if this binding no longer owns the session
     */
    public synchronized void claim(MemberClaim claim) throws IOException {
        Objects.requireNonNull(claim);
        fence().submit(op -> {
            try {
                var checked = controller.check(session, List.of(claim), null, List.of(), drains());
                withdraw(checked.superseded());
                ACCESS.driver(session).core().attributeMembers(checked);
            } catch (IllegalArgumentException | SessionController.StaleDecisionException | ZmuxException refused) {
                return refused;
            }
            feedback.track();
            return null;
        }, new SessionController.StaleBindingException());
    }

    /**
     * Returns an attributed member to the host. It keeps its pipes, ID, join time and the pipe settings in force, and
     * loses its candidate and {@code keep}: it fills no quota, reports nothing to the carrier cache, does not rotate and
     * is not drained. This binding's own unfinished change that would drain it is withdrawn first, and the quota it
     * filled is filled again. A member without a candidate is the host's already, which succeeds without a change.
     *
     * @throws io.zmux.CapacityChangeException if the member is unknown
     *         ({@link io.zmux.CapacityChangeException.Reason#UNKNOWN_MEMBER}), or if an unfinished capacity change added it
     *         or one of the host is going to drain it ({@link io.zmux.CapacityChangeException.Reason#BLOCKED_CAPACITY})
     * @throws IllegalArgumentException if the member is draining
     * @throws SessionController.StaleBindingException if this binding no longer owns the session
     */
    public synchronized void unclaim(MemberId member) throws IOException {
        Objects.requireNonNull(member);
        fence().submit(op -> {
            var core = ACCESS.driver(session).core();
            SessionCapacity.Return checked;
            try {
                checked = core.checkReturn(member, drains());
                if (checked == null) return new CapacityChangeException(CapacityChangeException.Reason.UNKNOWN_MEMBER);
                SessionController.refuse(checked.conflict());
            } catch (IllegalArgumentException | CapacityChangeException refused) {
                return refused;
            }
            if (!checked.changes()) return null;
            if (checked.superseded() != null) withdraw(Set.of(checked.superseded()));
            feedback.forget(member);
            // A later claim gets its quota's settings again.
            var policies = new LinkedHashMap<>(installed);
            policies.remove(member);
            installed = Map.copyOf(policies);
            core.returnMember(checked);
            return null;
        }, new SessionController.StaleBindingException());
    }

    /** Ends this binding's unfinished changes that hold one of {@code drains}; on the owner. The planner plans again. */
    private void withdraw(Set<SessionCapacity.DrainClaim> drains) {
        for (var change : List.copyOf(changes)) {
            if (SessionCapacity.holds(drains, change.drainClaim())) {
                change.terminateOnOwner(CapacityChange.Status.CANCELLED, Attempt.Disposition.NO_LONGER_NEEDED);
            }
        }
    }

    /** Sets this session's earliest start for a candidate in the controller clock domain. Zero clears it. */
    public synchronized void setDialAfter(String candidate, long earliestStart) throws IOException {
        fence().submit(op -> {
            if (controller.candidate(candidate) == null) return new IllegalArgumentException("unknown DialAfter candidate");
            if (earliestStart == 0) dialAfter.remove(candidate);
            else dialAfter.put(candidate, earliestStart);
            controller.scheduleChanged();
            return null;
        }, new SessionController.StaleBindingException());
    }

    /**
     * The one writer of {@link #eligibility}: runs only on the session owner, so its read-then-replace is not raced;
     * other threads only read the published snapshot.
     */
    private void replaceEligibility(EligibilityUpdate update, CandidateEligibility.Context context) {
        var current = eligibility;
        var next = current.apply(update, context);
        eligibility = next;
    }

    private long after(Candidate candidate) { return dialAfter.getOrDefault(candidate.id(), 0L); }

    /**
     * Validates and publishes one eligibility snapshot atomically, replacing every earlier one on this binding;
     * facts belong to the binding across target updates. An invalid entry or duplicate key is an
     * {@link IllegalArgumentException}, a late update an {@link SessionController.EligibilityOrderException} and
     * evidence that is not current a {@link SessionController.StaleDecisionException}; a refused update changes
     * nothing. An omitted or UNKNOWN entry clears evidence-based degradation and keeps an accepted retry time; a
     * HEALTHY one clears both for its direction. An accepted retry time lasts until it is reached, cleared by HEALTHY
     * evidence, or invalidated by a new generation, policy revision or Join authorization generation.
     *
     * <p>A degraded needed direction ranks the candidate after the others of its stage and tier in every ranking, and
     * blocks an ordinary start (growth, affinity, upgrade) as {@link Blocking#COOLING} until it ends. Hard recovery
     * may still use it. Starts already under way are not affected.
     */
    public synchronized void updateEligibility(EligibilityUpdate update) throws IOException {
        Objects.requireNonNull(update);
        var context = new CandidateEligibility.Context() {
            @Override public long binding() { return generation; }
            @Override public long now() { return controller.clock().now(); }
            @Override public CapacitySnapshot capacity() { return ACCESS.capacity(session); }
            @Override public Candidate candidate(String id) { return controller.candidate(id); }
            @Override public int candidates() { return controller.candidates().size(); }
            @Override public boolean validQualityInput(SessionTarget.QualityInput input) { return ACCESS.valid(session, input); }
        };
        fence().submit(op -> {
            try {
                replaceEligibility(update, context);
            } catch (IllegalArgumentException | IllegalStateException refused) {
                return refused;
            }
            controller.scheduleChanged();
            return null;
        }, new SessionController.StaleBindingException());
    }

    /** The end of the candidate's degradation in a direction of {@code need}, or 0. */
    private long degradedUntil(Candidate candidate, Directions need) {
        return eligibility.degradedUntil(candidate, need, controller.clock().now(), planned);
    }

    private Set<String> degraded(java.util.Collection<String> ids, Directions need) {
        var candidates = ids.stream().map(controller::candidate).filter(Objects::nonNull).collect(Lists.toList());
        return eligibility.degraded(candidates, need, controller.clock().now(), planned);
    }

    /** The session's own gates of an ordinary start ({@code need} non-null) or of a recovery start. */
    private CarrierCache.HostGates host(Candidate candidate, Directions need) {
        return new CarrierCache.HostGates() {
            @Override public long dialAfter() { return after(candidate); }
            @Override public long degradedUntil() { return need == null ? 0 : SessionControl.this.degradedUntil(candidate, need); }
            @Override public long refusalUntil() { return ACCESS.driver(session).core().joinRefusalUntil(); }
        };
    }

    public Snapshot snapshot() { return snapshot; }

    /** Waits for a publication after the observed snapshot, or for the binding to close. */
    synchronized CompletableFuture<Snapshot> awaitSnapshotChange(Snapshot observed) {
        if (snapshot != observed) return CompletableFuture.completedFuture(snapshot);
        if (snapshotFailure != null) return Futures.failed(snapshotFailure);
        if (nextSnapshot == null) nextSnapshot = new CompletableFuture<>();
        return Futures.copy(nextSnapshot);
    }

    public CompletableFuture<Void> done() { return Futures.copy(done); }

    synchronized SessionControl replaceWith(SessionController replacement, SessionTarget target, List<MemberClaim> claims) throws IOException {
        return replacement.bind(session, target, claims, null, replacement.new Owner(), this);
    }

    /** The drains of this binding's unfinished changes, which end with the binding; on the owner. */
    List<SessionCapacity.DrainClaim> drains() {
        return changes.stream().map(Transaction::drainClaim).filter(Objects::nonNull).collect(Lists.toList());
    }

    /** Releases this binding if it still owns the session. */
    public synchronized void release() throws IOException {
        fence().submit(op -> {
            detach();
            ACCESS.binding(session).control.set(null);
            return null;
        }, new SessionController.StaleBindingException());
    }

    @Override public void close() {
        try { release(); }
        catch (SessionController.StaleBindingException | SessionClosedException ended) { /* Already released. */ }
        catch (IOException failure) { throw new java.io.UncheckedIOException(failure); }
    }

    private void run() {
        Throwable failure = null;
        try {
            while (!stop.isDone() && !session.isClosed()) {
                if (executing != null) {
                    resume();
                    continue;
                }
                if (recovering != null) {
                    resumeRecovery();
                    continue;
                }
                Target desired = target;
                long seen = controller.changes().version();
                var capacity = (CapacitySnapshot) ACCESS.run(session, op -> {
                    plannedHost = ACCESS.driver(session).core().hostChanges();
                    return ACCESS.capacity(session);
                });
                planned = capacity;
                Directions need = missing(capacity);
                owner.prepare(desired.value().revision());
                new Fence(desired).submit(op -> {
                    fence().demand();
                    return null;
                }, null);
                var recovery = need == Directions.NONE ? null : recoveryPlan(desired, capacity, need, Set.of());
                if (recovery != null && recovery.available() != null) {
                    // The recovery runs over the following passes, one wait each.
                    recovering = beginRecovery(desired, seen);
                    continue;
                }
                var suppressed = new ArrayList<SessionController.BlockedStart>();
                var policies = new LinkedHashMap<MemberId, MemberPolicy>();
                Plan plan;
                if (recovery == null) {
                    // The choice is pure: the snapshot and anchor observations are applied before it, and what it
                    // decides (member policies, blocked starts) after it, here, in one place.
                    observeAnchors(desired, capacity.members());
                    var unsettled = new LinkedHashSet<MemberId>();
                    plan = plan(desired, capacity, suppressed, policies, unsettled);
                    applyMemberPolicies(desired, policies);
                    observeStability(desired, unsettled);
                    if (plan.epoch() <= capacity.epoch()) suppress(desired, suppressed);
                } else {
                    suppress(desired, recovery.suppressed());
                    plan = new Plan(List.of(), Set.of(), 0, Blocking.NO_ELIGIBLE_CANDIDATE, recovery.retry(), null);
                }
                var blocked = plan.blocked();
                Long retry = earliest(plan.retry(), recovery == null ? null : recovery.retry());
                if (blocked == Blocking.NO_ELIGIBLE_CANDIDATE && recovery != null) blocked = recovery.blocked();
                if (plan.add().isEmpty() && plan.drain().isEmpty() && blocked != Blocking.NONE) {
                    blocked = pendingBlock(desired, blocked);
                }
                // A plan that acts publishes its own outcome, so that no pass shows the demand unblocked before its admission.
                if (plan.epoch() > capacity.epoch() || (plan.add().isEmpty() && plan.drain().isEmpty())) {
                    publish(desired, capacity, blocked, List.of(), retry);
                }
                if (plan.epoch() > capacity.epoch()) {
                    if (!requestedEpoch || epochRequested != capacity.epoch()) {
                        new Fence(desired).submit(op -> {
                            var current = ACCESS.capacity(session);
                            if (current.epoch() == capacity.epoch() && missing(current) == Directions.NONE
                                    && evidenceValid(desired.value(), current)) {
                                ACCESS.driver(session).core().advanceEpoch();
                                requestedEpoch = true;
                                epochRequested = capacity.epoch();
                            }
                            return null;
                        }, null);
                    }
                    publish(desired, capacity, Blocking.EPOCH, List.of());
                } else if (!plan.add().isEmpty() || !plan.drain().isEmpty()) {
                    // The execution runs over the following passes, one wait each.
                    executing = admitExecution(desired, capacity, plan, seen, retry);
                    continue;
                } else {
                    if (blocked == Blocking.NONE) new Fence(desired).submit(op -> {
                        owner.withdraw();
                        owner.endOpportunities();
                        return null;
                    }, null);
                }
                // Any session change after the capacity this pass planned from ends the wait at once.
                await(desired, waitsFor(blocked, capacity.observed(), seen, retry));
            }
        } catch (SessionClosedException closed) {
            // Closing the session also stops its binding.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            failure = interrupted;
        } catch (ExecutionException error) {
            if (!(error.getCause() instanceof SessionClosedException)) failure = error;
        } catch (IOException | RuntimeException error) {
            failure = error;
        } finally {
            if (executing != null) {
                executing.close();
                executing = null;
            }
            if (recovering != null) endRecovery();
            controller.unbind(session, this);
            var closed = failure == null ? new IllegalStateException("control binding stopped") : failure;
            CompletableFuture<Snapshot> unpublished;
            synchronized (this) {
                unpublished = nextSnapshot;
                nextSnapshot = null;
                snapshotFailure = closed;
            }
            if (unpublished != null) unpublished.completeExceptionally(closed);
            if (failure == null) done.complete(null);
            else done.completeExceptionally(failure);
        }
    }

    private void publish(Target desired, CapacitySnapshot capacity, Blocking blocked, List<Long> attempts) {
        publish(desired, capacity, blocked, attempts, null);
    }

    private void publish(Target desired, CapacitySnapshot capacity, Blocking blocked, List<Long> attempts, Long retry) {
        CompletableFuture<Snapshot> published;
        Snapshot value;
        synchronized (this) {
            if (!new Fence(desired).current()) return;
            value = new Snapshot(generation, predecessor, desired.value().revision(), capacity, blocked, attempts, retry,
                    owner.occupancy(), anchorViews, replacements(desired.value(), capacity), roles(desired.value(), capacity));
            snapshot = value;
            published = nextSnapshot;
            nextSnapshot = null;
        }
        if (published != null) published.complete(value);
    }

    private ReplacementState replacement(SessionTarget.Replacement intent, MemberId id, CapacitySnapshot capacity) {
        for (var member : capacity.members()) {
            if (member.id().equals(id)) return new ReplacementState(intent.id(), id, ReplacementOutcome.PENDING,
                    member.draining() ? ReplacementReason.DRAINING : ReplacementReason.PRESENT);
        }
        if (!replaced.contains(id)) return new ReplacementState(intent.id(), id, ReplacementOutcome.ABANDONED, ReplacementReason.GONE);
        if (missing(capacity) != Directions.NONE) {
            return new ReplacementState(intent.id(), id, ReplacementOutcome.PENDING, ReplacementReason.AWAITING_COVERAGE);
        }
        return new ReplacementState(intent.id(), id, ReplacementOutcome.DONE, ReplacementReason.RETIRED);
    }

    private List<ReplacementState> replacements(SessionTarget desired, CapacitySnapshot capacity) {
        return desired.replace().stream().flatMap(intent -> intent.members().stream()
                .map(id -> replacement(intent, id, capacity))).collect(Lists.toList());
    }

    private boolean evidenceValid(SessionTarget desired, CapacitySnapshot capacity) {
        return desired.replace().stream()
                .filter(intent -> intent.members().stream()
                        .anyMatch(id -> replacement(intent, id, capacity).state() == ReplacementOutcome.PENDING))
                .flatMap(intent -> intent.evidence().stream()).allMatch(input -> ACCESS.valid(session, input));
    }

    /** Counts starts of candidates blocked for one reason, the reason the snapshot reports. */
    private void suppress(Target desired, List<Candidate> candidates, Blocking reason) throws IOException {
        if (candidates.isEmpty()) return;
        new Fence(desired).submit(op -> {
            for (var candidate : candidates) owner.suppressDue(candidate, reason, 0);
            return null;
        }, null);
    }

    private void suppress(Target desired, List<SessionController.BlockedStart> starts) throws IOException {
        if (starts.isEmpty()) return;
        new Fence(desired).submit(op -> {
            long cutoff = recoveryCutoff();
            for (var start : starts) owner.suppressDue(start.candidate(), Blocking.of(start.reason()), 0, cutoff);
            return null;
        }, null);
    }

    private ReplacementPlan planReplacements(Target targetAtPlan, List<CapacitySnapshot.Member> members) throws IOException {
        var retire = new LinkedHashSet<MemberId>();
        var avoid = new java.util.HashMap<String, Long>();
        long epoch = 0;
        boolean stale = false;
        for (var replacement : targetAtPlan.value().replace()) {
            if (members.stream().noneMatch(member -> !member.draining() && replacement.members().contains(member.id()))) continue;
            if (!replacement.evidence().isEmpty() && !Boolean.TRUE.equals(new Fence(targetAtPlan).submit(
                    op -> replacement.evidence().stream().allMatch(input -> ACCESS.valid(session, input)), false))) {
                stale = true;
                continue;
            }
            for (var entry : replacement.avoid()) avoid.merge(entry.candidate(), entry.until().orElse(Time.NEVER), Math::max);
            for (var member : members) if (!member.draining() && replacement.members().contains(member.id())) {
                retire.add(member.id());
                epoch = Math.max(epoch, replacement.minEpoch());
            }
        }
        return new ReplacementPlan(retire, avoid, epoch, stale);
    }

    /**
     * The candidate choice of one pass: a pure function of the target, the capacity snapshot and the anchor and cache
     * views. It records nothing: it returns the plan and adds the blocked starts to suppressed, the member
     * policies to policies and the members that only have to settle for a move to unsettled, for its caller to apply.
     */
    private Plan plan(Target targetAtPlan, CapacitySnapshot capacity, List<SessionController.BlockedStart> suppressed,
                      Map<MemberId, MemberPolicy> policies, Set<MemberId> unsettled) throws IOException {
        var pass = new PlanPass(targetAtPlan, capacity, suppressed, policies, unsettled);
        pass.matchMembers();
        assignRoles(pass.slots, pass.matches, pass.members, policies, pass.now, unsettled);
        pass.pivot = pass.firstSlotAfterLastPool();
        return pass.deficit() ? pass.growDeficit() : pass.maintainFilled();
    }

    /**
     * The state of one {@link #plan} pass: the slots of the target, the members matched to them and the retry hints
     * collected on the way. A step returns a plan to stop the pass, or null to go on with the next slot.
     */
    private final class PlanPass {
        private final SessionTarget desired;
        private final CapacitySnapshot capacity;
        private final List<SessionController.BlockedStart> suppressed;
        private final Map<MemberId, MemberPolicy> policies;
        private final Set<MemberId> unsettled;
        private final boolean recovering;
        // Rotation, surplus, upgrades and affinity wait while a change of the host is unfinished: a member it adds is
        // beyond the quota until the change commits. The end of the change wakes the planner.
        private final boolean hostChanging = plannedHost.unfinished() != 0;
        private final List<CapacitySnapshot.Member> members;
        private final ReplacementPlan replacement;
        private final LinkedHashSet<MemberId> retire;
        private final long epoch;
        private final List<Slot> slots = new ArrayList<>();
        private final int[] matches;
        private final boolean[] fulfilled;
        private final int[] memberForSlot;
        private final long now;
        private final long refusal;
        private final LinkedHashSet<QuotaAnchors.Key> anchored = new LinkedHashSet<>();
        private Long retry;
        private Long hostRetry;
        private Blocking noCandidate = Blocking.NO_ELIGIBLE_CANDIDATE;
        private Blocking first;
        private int pivot;

        PlanPass(Target targetAtPlan, CapacitySnapshot capacity, List<SessionController.BlockedStart> suppressed,
                 Map<MemberId, MemberPolicy> policies, Set<MemberId> unsettled) throws IOException {
            this.desired = targetAtPlan.value();
            this.capacity = capacity;
            this.suppressed = suppressed;
            this.policies = policies;
            this.unsettled = unsettled;
            this.recovering = missing(capacity) != Directions.NONE;
            this.members = capacity.members();
            this.replacement = planReplacements(targetAtPlan, members);
            this.retire = replacement.retire();
            this.epoch = replacement.epoch();
            desired.groups().stream().sorted(Comparator.comparing(SessionTarget.Group::id)).forEach(group ->
                group.quotas().stream().sorted(Comparator.comparing(SessionTarget.Quota::id)).forEach(quota -> {
                    for (int i = 0; i < Math.min(quota.count(), members.size() + 1L); i++) slots.add(new Slot(group, quota));
                }));
            matches = new int[members.size()];
            java.util.Arrays.fill(matches, -1);
            // A maximum matching with as many kept members as it can hold: an augmenting path never releases a member.
            for (int i = 0; i < matches.length; i++) if (members.get(i).kept()) place(i, new boolean[slots.size()]);
            for (int i = 0; i < slots.size(); i++) if (!filled(i)) match(i, new boolean[matches.length]);
            fulfilled = new boolean[slots.size()];
            memberForSlot = new int[slots.size()];
            now = controller.clock().now();
            refusal = joinRefusalUntil(targetAtPlan);
        }

        private boolean filled(int slot) {
            for (int match : matches) if (match == slot) return true;
            return false;
        }

        private boolean fits(int slot, CapacitySnapshot.Member member) {
            var quota = slots.get(slot).quota();
            return !retire.contains(member.id()) && quota.candidates().contains(member.candidate())
                    && SessionController.includes(member.expected(), quota.directions()) && member.complete();
        }

        /** Gives the member a slot, moving members already placed among the slots. */
        private boolean place(int member, boolean[] seen) {
            for (int slot = 0; slot < seen.length; slot++) {
                if (seen[slot] || !fits(slot, members.get(member))) continue;
                seen[slot] = true;
                int holder = 0;
                while (holder < matches.length && matches[holder] != slot) holder++;
                if (holder == matches.length || place(holder, seen)) {
                    matches[member] = slot;
                    return true;
                }
            }
            return false;
        }

        /** Gives the slot a member, moving members already placed among the slots. */
        private boolean match(int slot, boolean[] seen) {
            for (int i = 0; i < members.size(); i++) {
                if (seen[i] || !fits(slot, members.get(i))) continue;
                seen[i] = true;
                if (matches[i] < 0 || match(matches[i], seen)) {
                    matches[i] = slot;
                    return true;
                }
            }
            return false;
        }

        /** Records each matched member's policy and whether its slot is filled, and retires the managed members that match nothing. */
        void matchMembers() {
            for (int i = 0; i < matches.length; i++) {
                var member = members.get(i);
                if (matches[i] >= 0) {
                    var slot = slots.get(matches[i]);
                    memberForSlot[matches[i]] = i;
                    var candidate = controller.candidate(member.candidate());
                    var rotation = slot.group().rotation();
                    policies.put(member.id(), new MemberPolicy(candidate.preferences(slot.quota()), rotation,
                            new QuotaAnchors.Key(slot.group().id(), slot.quota().id()), slot.quota().primaryPercent() != 0, false));
                    if (member.kept()) {
                        fulfilled[matches[i]] = true;
                        continue;
                    }
                    long ageDue = rotation.maxAge().isZero() ? Time.NEVER : Time.add(member.joinedAt(), Time.nanos(rotation.maxAge()));
                    if (member.rotationDue() || ageDue <= now) {
                        if (!recovering && !hostChanging) retire.add(member.id());
                        else fulfilled[matches[i]] = true;
                    } else {
                        fulfilled[matches[i]] = true;
                        if (ageDue != Time.NEVER) retry = earliest(retry, ageDue);
                    }
                } else if (!hostChanging && !desired.groups().isEmpty() && !member.draining() && !member.kept() && !member.candidate().isEmpty()) retire.add(member.id());
            }
        }

        /** The rotation start: the first slot after the group the last start came from. */
        int firstSlotAfterLastPool() {
            int start = 0;
            if (lastPool != null) {
                while (start < slots.size() && slots.get(start).group().id().compareTo(lastPool) <= 0) start++;
            }
            return start;
        }

        boolean deficit() {
            for (boolean matched : fulfilled) if (!matched) return true;
            return false;
        }

        private int slotAt(int offset) { return (pivot + offset) % slots.size(); }

        /** Every slot is filled: maintain the anchored quotas, upgrade members, else only drain one stale member. */
        Plan maintainFilled() {
            if (!recovering && !hostChanging && retire.isEmpty()) {
                for (int offset = 0; offset < slots.size(); offset++) {
                    int i = slotAt(offset);
                    var plan = QuotaAnchors.enabled(slots.get(i).quota()) ? maintainAnchored(slots.get(i)) : upgradeMember(i);
                    if (plan != null) return plan;
                }
            }
            var blocked = replacement.stale() ? Blocking.STALE_DECISION : recovering ? Blocking.NO_ELIGIBLE_CANDIDATE : Blocking.NONE;
            if (hostRetry != null && (retry == null || hostRetry <= retry)) blocked = Blocking.DIAL_AFTER;
            return new Plan(List.of(), recovering || retire.isEmpty() ? Set.of() : Set.of(Seq.first(retire)),
                    epoch, blocked, earliest(retry, hostRetry), null);
        }

        private Plan maintainAnchored(Slot slot) {
            var quota = slot.quota();
            var key = new QuotaAnchors.Key(slot.group().id(), quota.id());
            if (!anchored.add(key)) return null;
            var matched = new ArrayList<CapacitySnapshot.Member>();
            for (int m = 0; m < matches.length; m++) {
                if (matches[m] >= 0 && slots.get(matches[m]).group() == slot.group() && slots.get(matches[m]).quota() == quota) {
                    matched.add(members.get(m));
                }
            }
            var maintenance = anchors.maintain(key, quota, matched, suppressed, unsettled);
            if (maintenance == null) return null;
            if (maintenance.add() != null) {
                return new Plan(List.of(new Provision(maintenance.add(), quota)), Set.of(maintenance.drain()), 0,
                        Blocking.NONE, retry, slot.group().id(), 0, maintenance.start());
            }
            if (maintenance.hostWait()) hostRetry = earliest(hostRetry, maintenance.retry());
            else retry = earliest(retry, maintenance.retry());
            return null;
        }

        private Plan upgradeMember(int i) {
            var quota = slots.get(i).quota();
            var member = members.get(memberForSlot[i]);
            if (member.kept()) return null;
            var degradedUpgrades = degraded(quota.candidates(), quota.directions());
            var upgrades = controller.upgrades(controller.candidate(member.candidate()), quota, capacity, degradedUpgrades);
            if (member.stable() != member.expected()) {
                if (!upgrades.isEmpty()) unsettled.add(member.id());
                return null;
            }
            for (var upgrade : upgrades) {
                var gate = controller.gate(upgrade, false, Time.NEVER, after(upgrade),
                        degradedUntil(upgrade, quota.directions()), refusal, false);
                if (gate.reason() == null) {
                    return new Plan(List.of(new Provision(upgrade, quota)), Set.of(member.id()), 0, Blocking.NONE, retry,
                            slots.get(i).group().id());
                }
                suppressed.add(new SessionController.BlockedStart(upgrade, gate.reason(), gate.next()));
                if (gate.reason() == CarrierCache.Suppression.DIAL_AFTER) hostRetry = earliest(hostRetry, gate.next());
                else retry = earliest(retry, gate.next());
            }
            return null;
        }

        /** Some slot is unfilled: start a candidate for the first one that can take it, else report why none can. */
        Plan growDeficit() throws IOException {
            for (int offset = 0; offset < slots.size(); offset++) {
                int i = slotAt(offset);
                if (fulfilled[i]) continue;
                Slot slot = slots.get(i);
                var plan = QuotaAnchors.enabled(slot.quota()) ? growAnchored(slot) : startRanked(slot);
                if (plan != null) return plan;
            }
            // The first-ranked blocked candidate's first failing gate; an affinity quota's host wait or avoidance otherwise.
            Blocking blocked = replacement.stale() ? Blocking.STALE_DECISION : first != null ? first
                    : hostRetry != null && (retry == null || hostRetry <= retry) ? Blocking.DIAL_AFTER
                    : noCandidate;
            return new Plan(List.of(), Set.of(), epoch, blocked, earliest(retry, hostRetry), null);
        }

        private Plan growAnchored(Slot slot) throws IOException {
            var key = new QuotaAnchors.Key(slot.group().id(), slot.quota().id());
            if (!anchored.add(key)) return null;
            var growth = anchors.growth(key, slot.quota(), replacement.avoid(), suppressed);
            if (growth.avoided()) noCandidate = Blocking.CANDIDATE_AVOIDED;
            if (growth.candidate() != null) {
                // Every other unfilled slot of the quota uses the same candidate and waits for this start.
                // (Slots are bounded by the member count; the quota's own count is the outstanding demand.)
                int unfilled = slot.quota().count();
                for (int j = 0; j < slots.size(); j++) {
                    if (fulfilled[j] && slots.get(j).group() == slot.group() && slots.get(j).quota() == slot.quota()) unfilled--;
                }
                return startCandidate(slot, growth.candidate(), unfilled, growth.start());
            }
            if (growth.hostWait()) hostRetry = earliest(hostRetry, growth.retry());
            else retry = earliest(retry, growth.retry());
            return null;
        }

        private Plan startRanked(Slot slot) throws IOException {
            var directions = slot.quota().directions();
            for (var candidate : controller.ranked(slot.quota().candidates(), false, now, Set.of(),
                    degraded(slot.quota().candidates(), directions))) {
                if (candidate.opener().isEmpty()) continue;
                var gate = controller.gate(candidate, false, Time.NEVER, after(candidate),
                        recovering ? 0 : degradedUntil(candidate, directions), refusal, false);
                if (!passesGates(candidate, gate)) continue;
                return startCandidate(slot, candidate, 0, null);
            }
            return null;
        }

        /**
         * The hard gates in their fixed order: authorization, avoidance, then the timed gates. A refusal records its
         * suppression and retry, and the first refusal's reason.
         */
        private boolean passesGates(Candidate candidate, CarrierCache.Gate gate) {
            if (!allowed(capacity, candidate)) {
                suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.UNAUTHORIZED, gate.next()));
                retry = earliest(retry, gate.next());
                if (first == null) first = Blocking.UNAUTHORIZED;
                return false;
            }
            Long until = replacement.avoid().get(candidate.id());
            if (!recovering && until != null && now < until) {
                Long wake = later(gate.next(), until == Time.NEVER ? null : until);
                suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.CANDIDATE_AVOIDED, wake));
                retry = earliest(retry, wake);
                noCandidate = Blocking.CANDIDATE_AVOIDED;
                if (first == null) first = Blocking.CANDIDATE_AVOIDED;
                return false;
            }
            if (gate.reason() != null) {
                suppressed.add(new SessionController.BlockedStart(candidate, gate.reason(), gate.next()));
                retry = earliest(retry, gate.next());
                if (first == null) first = Blocking.of(gate.reason());
                return false;
            }
            return true;
        }

        /**
         * The plan that starts an open candidate, however its quota chose it: plain while recovering or nothing retires,
         * else a bounded replacement batch; null when the join room admits none. What the start leaves of sameCandidate,
         * the slots that only this candidate may fill, waits behind it. {@code start} is the start's effect on its quota's
         * anchor, null without affinity.
         */
        private Plan startCandidate(Slot slot, Candidate candidate, int sameCandidate, QuotaAnchors.Start start)
                throws IOException {
            Long wake = earliest(retry, hostRetry);
            var provision = new Provision(candidate, slot.quota());
            if (recovering || retire.isEmpty()) {
                return new Plan(List.of(provision), Set.of(), epoch, Blocking.NONE, wake, slot.group().id(),
                        Math.max(0, sameCandidate - 1), start);
            }
            long count = slot.group().quotas().stream().mapToLong(SessionTarget.Quota::count).sum();
            int missing = 0;
            for (int j = 0; j < slots.size(); j++) {
                if (!fulfilled[j] && slots.get(j).equals(slot)) missing++;
            }
            int limit = (int) Math.min((count + 1) / 2, slot.group().maxReplaceBatch());
            int batchSize = Math.min(Math.min(limit, missing), retire.size());
            int attachments = candidate.member().attachments().size();
            // The room depends on the drained prefix: only its local attachments return a steady slot.
            while (batchSize > 0 && ACCESS.room(session, prefix(retire, batchSize)) < batchSize * attachments) {
                batchSize--;
            }
            if (batchSize == 0) {
                // The join room admits no replacement for this group: the pass goes on to the next short group, and
                // blocks as NO_JOIN_CAPACITY only when none can start.
                if (first == null) first = Blocking.NO_JOIN_CAPACITY;
                return null;
            }
            var drains = prefix(retire, batchSize);
            return new Plan(java.util.Collections.nCopies(batchSize, provision), drains, epoch,
                    Blocking.NONE, wake, slot.group().id(), Math.max(0, sameCandidate - batchSize), start);
        }
    }

    /** Asks for the evidence that settles these members: an idle pipe is otherwise probed late or never. */
    private void observeStability(Target desired, Set<MemberId> unsettled) throws IOException {
        if (unsettled.isEmpty()) return;
        new Fence(desired).submit(op -> {
            for (var member : ACCESS.capacity(session).members()) {
                if (!unsettled.contains(member.id())) continue;
                for (var pipe : member.pipes()) ACCESS.driver(session).core().observeStability(pipe.value());
            }
            return null;
        }, null);
    }

    /** Applies the anchor commit points on the owner, publishing each change in the same commit. */
    private void observeAnchors(Target targetAtPlan, List<CapacitySnapshot.Member> members) throws IOException {
        var desired = targetAtPlan.value();
        anchors.retarget(desired);
        for (var replacement : desired.replace()) {
            if (readopted.contains(replacement.id())) continue;
            if (members.stream().noneMatch(member -> !member.draining() && replacement.members().contains(member.id()))) {
                readopted.add(replacement.id());
                anchors.readopt();
            }
        }
        new Fence(targetAtPlan).submit(op -> {
            for (var change : anchors.observe(desired, members)) {
                ACCESS.driver(session).controlEvent(new SessionEvent.QuotaCarrierChanged(generation, desired.revision(), 0,
                        ACCESS.driver(session).core().now(), change.key().group(), change.key().quota(), java.util.Optional.ofNullable(change.from()),
                        java.util.Optional.ofNullable(change.to()), change.cause(), java.util.Optional.ofNullable(change.blocker()).map(AffinityBlocker::of)));
                controller.countSwitch(change.cause());
            }
            return null;
        }, null);
        anchorViews = anchors.views(desired);
    }

    static Directions missing(CapacitySnapshot capacity) {
        return difference(capacity.required(), capacity.covered());
    }

    private static Directions union(Directions first, Directions second) {
        if (first == Directions.NONE || first == second) return second;
        return second == Directions.NONE ? first : Directions.BOTH;
    }

    private static Directions difference(Directions required, Directions covered) {
        boolean send = required.sends() && !covered.sends();
        boolean receive = required.receives() && !covered.receives();
        if (send) return receive ? Directions.BOTH : Directions.SEND;
        return receive ? Directions.RECEIVE : Directions.NONE;
    }

    static boolean intersects(Directions first, Directions second) {
        return (first.sends() && second.sends()) || (first.receives() && second.receives());
    }

    private long joinRefusalUntil(Target desired) throws IOException {
        return (long) new Fence(desired).submit(op -> ACCESS.driver(session).core().joinRefusalUntil(), 0L);
    }

    private RecoveryPlan recoveryPlan(Target desired, CapacitySnapshot capacity, Directions need, Set<String> skipped) throws IOException {
        var ids = controller.candidates().stream().map(Candidate::id).collect(Lists.toList());
        var suppressed = new ArrayList<SessionController.BlockedStart>();
        Long retry = null;
        Blocking first = null;
        long now = controller.clock().now();
        long cutoff = recoveryCutoff();
        long refusal = joinRefusalUntil(desired);
        var avoid = planReplacements(desired, capacity.members()).avoid();
        for (var candidate : controller.ranked(ids, true, now, anchors.anchors(), degraded(ids, need))) {
            if (candidate.opener().isEmpty() || candidate.attachments().isEmpty() || !intersects(need, candidate.member().directions())) continue;
            boolean allowed = allowed(capacity, candidate);
            if (skipped.contains(candidate.id())) {
                if (!allowed && first == null) first = Blocking.UNAUTHORIZED;
                continue;
            }
            var gate = controller.gate(candidate, true, cutoff, after(candidate), 0, refusal, true);
            Long until = avoid.get(candidate.id());
            if (!allowed) {
                gate = new CarrierCache.Gate(CarrierCache.Suppression.UNAUTHORIZED, gate.next());
            } else if (until != null && now < until) {
                gate = new CarrierCache.Gate(CarrierCache.Suppression.CANDIDATE_AVOIDED,
                        later(gate.next(), until == Time.NEVER ? null : until));
            }
            if (gate.reason() == null) {
                return new RecoveryPlan(new Provision(candidate, quotaFor(desired.value(), candidate)), null, Blocking.NONE, suppressed);
            }
            retry = earliest(retry, gate.next());
            if (first == null) first = Blocking.of(gate.reason());
            suppressed.add(new SessionController.BlockedStart(candidate, gate.reason(), gate.next()));
        }
        return new RecoveryPlan(null, retry, first != null ? first : Blocking.NO_ELIGIBLE_CANDIDATE, suppressed);
    }

    /** Required service still missing after adopting the confirmed alternatives. */
    static final class RecoveryNeed {
        private Directions missing;

        RecoveryNeed(Directions missing) { this.missing = missing; }

        Directions missing() { return missing; }
        boolean includes(Directions supplied) { return intersects(missing, supplied); }
        void confirmed(Directions supplied) { missing = difference(missing, supplied); }
    }

    private static Directions recoveryNeed(CapacitySnapshot capacity, List<Recovery> running) {
        if (running.isEmpty()) return missing(capacity);
        var need = capacity.required();
        for (var member : capacity.members()) {
            if (running.stream().noneMatch(work -> work.attempt().member().equals(member.id()))) {
                need = difference(need, member.covered());
            }
        }
        return need;
    }

    /**
     * A recovery under way, carried from pass to pass: its batch, its running attempts and its pacing. Each pass
     * advances it and names at most one wait; the worker owns it.
     */
    private static final class Recovering {
        final Target desired;
        /** The change version the pass that began the recovery read. */
        final long seen;
        final Fence fence;
        final RecoveryBatch batch;
        final List<Recovery> running = new ArrayList<>();
        final Set<String> launched = new LinkedHashSet<>();
        boolean retryRound;
        long stagger;
        Opening awaitingStart;
        /** Set once the recovery ends, after the wait its last pass names; {@code retry} is its retry time. */
        boolean ended;
        Long retry;

        Recovering(Target desired, long seen, Fence fence, RecoveryBatch batch) {
            this.desired = desired;
            this.seen = seen;
            this.fence = fence;
            this.batch = batch;
        }
    }

    private Recovering recovering;

    private Recovering beginRecovery(Target desired, long seen) throws IOException {
        var fence = new Fence(desired);
        var batch = new RecoveryBatch(fence);
        fence.submit(op -> { recoveryBatch = batch; return null; }, null);
        return new Recovering(desired, seen, fence, batch);
    }

    private void endRecovery() {
        var recovery = recovering;
        recovering = null;
        owner.recoveryStagger(0);
        ACCESS.driver(session).post(() -> recovery.fence.commit(() -> recovery.batch.close(CapacityChange.Status.CANCELLED)));
    }

    /** One pass of the current recovery: at most one wait; once it ended, the wait of the pass that planned it. */
    private void resumeRecovery() throws IOException, InterruptedException, ExecutionException {
        var recovery = recovering;
        if (!recovery.ended) {
            var wait = recoverPass(recovery);
            if (wait != null) {
                await(wait.target(), wait.waits());
                return;
            }
        }
        endRecovery();
        Long retry = recovery.retry;
        if (retry != null && recovery.desired == target) {
            var latest = session.membership().capacity();
            if (missing(latest) != Directions.NONE)
                await(recovery.desired, waitsFor(snapshot.blocked(), latest.observed(), recovery.seen, retry));
        }
    }

    private static Step.Wait endsRecovery(Recovering recovery, Long retry, Step.Wait wait) {
        recovery.ended = true;
        recovery.retry = retry;
        return wait;
    }

    /** Advances the recovery once: the wait it names, or null when it ended without one. */
    private Step.Wait recoverPass(Recovering recovery) throws IOException {
        var desired = recovery.desired;
        if (desired != target || stop.isDone()) return endsRecovery(recovery, null, null);
        var running = recovery.running;
        long seen = controller.changes().version();
        var capacity = session.membership().capacity();
        planned = capacity;
        var need = new RecoveryNeed(recoveryNeed(capacity, running));
        var awaitingStart = recovery.awaitingStart;
        if (awaitingStart != null) {
            Long started = awaitingStart.openerStartedAt();
            if (started != null) {
                recovery.stagger = Time.add(started, BootstrapRace.STAGGER_NANOS);
                recovery.awaitingStart = null;
            } else if (awaitingStart.result() != null) recovery.awaitingStart = null;
        }
        var finishedAt = new LinkedHashMap<Recovery, Long>();
        for (var work : running) finishedAt.put(work, work.attempt().finishedAt());
        running.sort(Comparator.comparing(finishedAt::get, Comparator.nullsLast(Long::compare)));
        for (var it = running.iterator(); it.hasNext();) {
            var work = it.next();
            var result = work.attempt().result();
            if (result == null && need.includes(work.provision().candidate().member().directions())) continue;
            if (result != null && result.disposition() == Attempt.Disposition.CONFIRMED) {
                anchors.recovered(desired.value(), work.provision().candidate(), work.attempt().member());
                var covered = session.membership().capacity().members().stream().filter(member -> member.id().equals(result.member()))
                        .map(CapacitySnapshot.Member::covered).findFirst().orElse(Directions.NONE);
                need.confirmed(covered);
            } else if (result != null) {
                if (result.disposition() == Attempt.Disposition.DIAL_AFTER) recovery.launched.remove(work.provision().candidate().id());
                // Every failure drew a recovery retry; the next round waits for it.
                recovery.retryRound |= recoveryFailed(result.disposition());
                Directions failed = work.provision().candidate().member().directions();
                Directions remaining = Directions.NONE;
                for (var other : running) {
                    if (other == work || other.attempt().result() != null) continue;
                    var supplied = other.provision().candidate().member().directions();
                    remaining = union(remaining, supplied);
                }
                if (intersects(difference(need.missing(), remaining), failed)) recovery.stagger = 0;
            } else work.cancelUnneeded();
            if (recovery.awaitingStart == work.attempt()) recovery.awaitingStart = null;
            work.closeChange();
            it.remove();
        }
        if (need.missing() == Directions.NONE) return endsRecovery(recovery, null, null);
        long stagger = recovery.stagger;
        owner.recoveryStagger(stagger);
        long now = controller.clock().now();
        // A start held by its race stagger counts no suppression: the key owner's counter judges that.
        var skipped = new java.util.HashSet<>(recovery.launched);
        var plan = recoveryPlan(desired, capacity, need.missing(), skipped);
        Long retry = plan.retry();
        Blocking blocked = plan.blocked();
        if (recovery.awaitingStart == null && now >= stagger) {
            while (true) {
                suppress(desired, plan.suppressed());
                var provision = plan.available();
                if (provision == null) break;
                var started = startRecovery(desired, capacity, need.missing(), provision, recovery.batch);
                if (started.blocked() != Blocking.NONE) {
                    blocked = started.blocked();
                    if (blocked == Blocking.BLOCKED_CLEANUP || blocked == Blocking.BLOCKED_EXECUTION || blocked == Blocking.QUEUE_FULL) break;
                }
                Recovery work = started.recovery();
                if (work != null) {
                    running.add(work);
                    recovery.launched.add(provision.candidate().id());
                    recovery.awaitingStart = work.attempt();
                    break;
                }
                skipped.add(provision.candidate().id());
                plan = recoveryPlan(desired, capacity, need.missing(), skipped);
                retry = earliest(retry, plan.retry());
                if (plan.blocked() != Blocking.NO_ELIGIBLE_CANDIDATE) blocked = plan.blocked();
            }
        }
        if (stagger > now) {
            if (plan.available() != null) retry = stagger;
            else if (retry != null) retry = Math.max(retry, stagger);
        }
        if (running.isEmpty()) {
            if (recovery.launched.isEmpty()) {
                publish(desired, capacity, blocked, List.of(), retry);
                return new Step.Wait(desired, waitsFor(blocked, capacity.observed(), seen, retry));
            }
            Step.Wait wait = null;
            if (!recovery.retryRound) {
                var current = session.membership().capacity();
                if (missing(current) == need.missing()) {
                    publish(desired, current, blocked, List.of(), retry);
                    wait = new Step.Wait(desired, waitsFor(blocked, capacity.observed(), seen, retry));
                }
            }
            return endsRecovery(recovery, retry, wait);
        }
        var ids = running.stream().map(work -> work.attempt().id()).filter(id -> id != 0).collect(Lists.toList());
        publish(desired, capacity, Blocking.CONFIRMATION, ids, retry);
        var changed = new ArrayList<CompletableFuture<?>>();
        if (recovery.awaitingStart != null) changed.add(recovery.awaitingStart.opening());
        for (var work : running) changed.add(work.attempt().decided());
        return new Step.Wait(desired, waitsFor(Blocking.CONFIRMATION, capacity.observed(), seen, retry, changed));
    }

    private RecoveryStart startRecovery(Target desired, CapacitySnapshot capacity, Directions need, Provision provision, RecoveryBatch batch) throws IOException {
        var request = ChangeRequest.builder(capacity.policyRevision(), capacity.observed(), controller.timeout()).add(List.of(provision.candidate().member(provision.quota()))).credential(desired.value().credential()).build();
        var admitted = admit(desired, request, provision.candidate(), batch);
        if (admitted.refused()) return new RecoveryStart(null, admitted.blocked());
        return launchRecovery(desired, need, provision, admitted.change());
    }

    /**
     * Starts the recovery's attempt on an admitted change: a successful start transfers the change to the recovery
     * tracked by the owner; a failed one cancels it here.
     */
    private RecoveryStart launchRecovery(Target desired, Directions need, Provision provision, Transaction change)
            throws IOException {
        try {
            if (need == Directions.BOTH) need = provision.candidate().member().directions();
            return new RecoveryStart(new Recovery(provision, change, startAttempt(change,
                    0, provision.candidate(), need, Attempt.Cause.RECOVERY, host(provision.candidate(), null))), Blocking.NONE);
        } catch (CapacityChangeException blocked) {
            change.cancel();
            suppress(desired, List.of(provision.candidate()), blocking(blocked));
            return new RecoveryStart(null, blocking(blocked));
        } catch (IOException | RuntimeException | Error failure) {
            change.cancel();
            throw failure;
        }
    }

    private Transaction.ControlledChange admit(Target desired, ChangeRequest request,
                                                  Candidate candidate, RecoveryBatch recovery) throws IOException {
        try {
            return Transaction.begin(session, request, owner, candidate, recovery != null,
                    host(candidate, recovery != null || request.add().isEmpty() ? null : Seq.first(request.add()).directions()),
                    new Fence(desired), recovery);
        } catch (SessionController.QueueFullException full) {
            return refusedAdmission(desired, candidate, Blocking.QUEUE_FULL);
        } catch (CapacityChangeException blocked) {
            return refusedAdmission(desired, candidate, blocking(blocked));
        }
    }

    /** A refused admission: its start counted under the reason the snapshot reports, the one classification. */
    private Transaction.ControlledChange refusedAdmission(Target desired, Candidate candidate,
                                                            Blocking reason) throws IOException {
        new Fence(desired).submit(op -> {
            owner.blocked();
            if (candidate != null) owner.suppressDue(candidate, reason, 0, recoveryCutoff());
            return null;
        }, null);
        return new Transaction.ControlledChange(null, reason);
    }

    private Blocking pendingBlock(Target desired, Blocking blocked) throws IOException {
        return (Blocking) new Fence(desired).submit(op -> owner.blocked() ? blocked : Blocking.OWNER_CLOSED, blocked);
    }

    private void applyMemberPolicies(Target targetAtPlan, Map<MemberId, MemberPolicy> policies) throws IOException {
        if (stop.isDone() || target != targetAtPlan || installed.equals(policies)) return;
        new Fence(targetAtPlan).submit(op -> {
            var previous = installed;
            var applied = new LinkedHashMap<MemberId, MemberPolicy>();
            boolean flipped = false;
            for (var entry : policies.entrySet()) {
                var policy = entry.getValue();
                var send = policy.preferences().send();
                var receive = policy.preferences().receive();
                var settings = io.zmux.internal.core.Tiers.PipeSettings.builder()
                        .sendPriority(send.tier()).sendStandby(send.standby()).weight(send.weight())
                        .recvPriority(receive.tier()).recvStandby(receive.standby()).build();
                // The member may have ended or been returned to the host since the pass read it.
                if (!ACCESS.driver(session).core().setMemberPolicy(entry.getKey(), settings,
                        policy.rotation().sendBytes(), policy.rotation().receiveBytes())) continue;
                applied.put(entry.getKey(), policy);
                flipped |= policy.flips(previous.get(entry.getKey()));
            }
            installed = Map.copyOf(applied);
            // A role flip is a capacity change: hosts watching capacity see it without another event.
            if (flipped) {
                ACCESS.driver(session).core().notifyCapacity();
                roleNotifications.incrementAndGet();
            }
            return null;
        }, null);
    }

    /**
     * Marks standby the members that the primary ratio of their quota keeps standby, starting from the roles last
     * applied. A held or draining member keeps its role and is not counted.
     */
    private void assignRoles(List<Slot> slots, int[] matches, List<CapacitySnapshot.Member> members,
                             Map<MemberId, MemberPolicy> policies, long now, Set<MemberId> unsettled) {
        var byQuota = new LinkedHashMap<QuotaAnchors.Key, List<CapacitySnapshot.Member>>();
        var quotas = new java.util.HashMap<QuotaAnchors.Key, SessionTarget.Quota>();
        for (int i = 0; i < matches.length; i++) {
            if (matches[i] < 0) continue;
            var slot = slots.get(matches[i]);
            if (slot.quota().primaryPercent() == 0) continue;
            var key = new QuotaAnchors.Key(slot.group().id(), slot.quota().id());
            quotas.put(key, slot.quota());
            byQuota.computeIfAbsent(key, k -> new ArrayList<>()).add(members.get(i));
        }
        var previous = installed;
        byQuota.forEach((key, matched) -> {
            var quota = quotas.get(key);
            var degraded = degraded(quota.candidates(), quota.directions());
            var ranking = new PrimaryRoles.Ranking(controller.ranked(quota.candidates(), false, now, Set.of(), Set.of()),
                    controller.choice() == SessionController.Choice.D160, (x, y) -> controller.upgradeGate(x, y, now),
                    candidate -> controller.retryDelay(candidate) != 0, degraded::contains);
            var inputs = matched.stream().map(member -> {
                var prior = previous.get(member.id());
                return new PrimaryRoles.Member(member.id(), member.candidate(), member.stable() == member.expected(),
                        member.heldAttachments() > 0 || member.draining(), prior != null && key.equals(prior.quota()) && !prior.standby());
            }).collect(Lists.toList());
            var primaries = PrimaryRoles.primaries(quota.primaryPercent(), ranking, inputs, unsettled);
            for (var member : matched) {
                if (primaries.contains(member.id())) continue;
                policies.compute(member.id(), (id, policy) -> {
                    var held = Objects.requireNonNull(policy, "every matched member has a policy");
                    return new MemberPolicy(held.preferences().asStandby(), held.rotation(), key, true, true);
                });
            }
        });
    }

    /**
     * The roles last applied for each quota of {@code value} with a primary percent, in group then quota ID byte
     * order, without the members {@code capacity} shows draining.
     */
    private List<QuotaRoles> roles(SessionTarget value, CapacitySnapshot capacity) {
        var applied = installed;
        var draining = new java.util.HashSet<MemberId>();
        for (var member : capacity.members()) if (member.draining()) draining.add(member.id());
        var out = new ArrayList<QuotaRoles>();
        for (var group : value.groups()) {
            for (var quota : group.quotas()) {
                if (quota.primaryPercent() == 0) continue;
                var key = new QuotaAnchors.Key(group.id(), quota.id());
                var primary = new ArrayList<MemberId>();
                var standby = new ArrayList<MemberId>();
                applied.forEach((id, policy) -> {
                    if (key.equals(policy.quota()) && !draining.contains(id)) (policy.standby() ? standby : primary).add(id);
                });
                primary.sort(Comparator.comparingLong(MemberId::value));
                standby.sort(Comparator.comparingLong(MemberId::value));
                out.add(new QuotaRoles(group.id(), quota.id(), quota.primaryPercent(), primary, standby));
            }
        }
        out.sort(Comparator.comparing(QuotaRoles::group, SessionControl::utf8Order).thenComparing(QuotaRoles::quota, SessionControl::utf8Order));
        return out;
    }

    /** The capacity notifications this binding sent for role flips. */
    long roleNotifications() { return roleNotifications.get(); }

    private static int utf8Order(String a, String b) {
        return Bytes.compareUnsigned(a.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                b.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static Long earliest(Long first, Long second) {
        return first == null || (second != null && second < first) ? second : first;
    }

    private static Long later(Long first, Long second) {
        return first == null || (second != null && second > first) ? second : first;
    }

    private static Blocking blocking(CapacityChangeException blocked) {
        return switch (blocked.reason()) {
            case EXPIRED -> Blocking.DEADLINE;
            case STALE_POLICY -> Blocking.UNAUTHORIZED;
            case BLOCKED_CAPACITY -> Blocking.BLOCKED_CAPACITY;
            case UNKNOWN_MEMBER -> Blocking.STALE_TARGET;
        };
    }

    private static SessionTarget.Quota quotaFor(SessionTarget target, Candidate candidate) {
        return target.groups().stream().flatMap(group -> group.quotas().stream())
                .filter(quota -> quota.count() > 0 && quota.candidates().contains(candidate.id())).findFirst().orElse(null);
    }

    /** The first {@code n} members, in retirement order. */
    private static LinkedHashSet<MemberId> prefix(Set<MemberId> retire, int n) {
        return retire.stream().limit(n).collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private static boolean allowed(CapacitySnapshot capacity, Candidate candidate) {
        return SessionController.includes(capacity.topology().getOrDefault(candidate.id(), Directions.BOTH),
                candidate.member().directions());
    }

    /**
     * A plan's capacity change under way, carried from pass to pass: its admission, its members' attempts in order,
     * then its commit. Each pass advances it as far as it can and names one wait; the worker owns it.
     */
    private static final class Execution implements AutoCloseable {
        final Target desired;
        final CapacitySnapshot capacity;
        final Plan plan;
        final long seen;
        final Long retry;
        final Transaction change;
        final List<MemberSpec> additions;
        final List<Long> started = new ArrayList<>();
        final List<Opening> attempts = new ArrayList<>();
        List<Long> ids = List.of();
        int index;
        Opening attempt;
        boolean reported;

        Execution(Target desired, CapacitySnapshot capacity, Plan plan, long seen, Long retry, Transaction change,
                  List<MemberSpec> additions) {
            this.desired = desired;
            this.capacity = capacity;
            this.plan = plan;
            this.seen = seen;
            this.retry = retry;
            this.change = change;
            this.additions = additions;
        }

        @Override public void close() { if (change != null) change.close(); }
    }

    /** What one pass of an execution leads to. */
    private sealed interface Step {
        /** The execution ended; plan again at once. */
        record Done() implements Step {}
        /** The execution ended with the block it published; wait as the pass that planned it. */
        record Blocked() implements Step {}
        /** The execution goes on after this wait, under {@code target}. */
        record Wait(Target target, Waits waits) implements Step {}
        /** The execution goes on at once (its batch moved to a renewed target). */
        record Again() implements Step {}
    }

    private Execution executing;

    /** One pass of the current execution: at most one wait, then the main loop plans again or resumes. */
    private void resume() throws IOException, InterruptedException, ExecutionException {
        var execution = executing;
        var step = advance(execution);
        switch (step) {
            case Step.Wait wait -> await(wait.target(), wait.waits());
            case Step.Again ignored -> { }
            case Step.Done ignored -> end();
            case Step.Blocked ignored -> {
                end();
                // As the pass that planned it: blocked by what the execution published.
                await(execution.desired, waitsFor(snapshot.blocked(), execution.capacity.observed(), execution.seen,
                        earliest(execution.retry, snapshot.nextRetry())));
            }
        }
    }

    private void end() throws IOException {
        var execution = executing;
        executing = null;
        execution.close();
        var start = execution.plan.start();
        if (start == null || execution.attempts.isEmpty()) return;
        // The close is queued on the owner: after one more owner turn no opener of this execution starts.
        session.membership().capacity();
        var members = execution.attempts.stream().filter(attempt -> attempt.openerStartedAt() != null).map(Opening::member)
                .collect(java.util.stream.Collectors.toSet());
        if (!members.isEmpty()) anchors.started(start, members);
    }

    /** Admits the plan's change, or publishes why it cannot start: the returned execution then ends at its first pass. */
    private Execution admitExecution(Target desired, CapacitySnapshot capacity, Plan plan, long seen, Long retry)
            throws IOException {
        // A member started for a quota with a primary ratio serves as standby until an evaluation admits it.
        var additions = plan.add().stream().map(provision ->
                provision.candidate().member(provision.quota(), provision.quota().primaryPercent() != 0)).collect(Lists.toList());
        if (!plan.drain().isEmpty() && !additions.isEmpty()
                && ACCESS.room(session, plan.drain()) < additions.stream().mapToInt(member -> member.attachments().size()).sum()) {
            publish(desired, capacity, Blocking.NO_JOIN_CAPACITY, List.of());
            return new Execution(desired, capacity, plan, seen, retry, null, additions);
        }
        var request = ChangeRequest.builder(capacity.policyRevision(), capacity.observed(), controller.timeout()).add(additions).drain(plan.drain()).minEpoch(plan.epoch()).credential(desired.value().credential()).build();
        var candidate = plan.add().isEmpty() ? null : Seq.first(plan.add()).candidate();
        var admitted = admit(desired, request, candidate, null);
        if (admitted.refused()) {
            Long after = null;
            if (admitted.blocked() == Blocking.DIAL_AFTER) {
                assert candidate != null : "only an addition can be delayed before dialing";
                after = after(candidate);
            }
            publish(desired, capacity, admitted.blocked(), List.of(), after);
        } else if (candidate != null) lastPool = plan.pool();
        return new Execution(desired, capacity, plan, seen, retry, admitted.change(), additions);
    }

    private Step advance(Execution execution) throws IOException {
        if (execution.change == null) return new Step.Blocked();
        // Read before the state below: a change after these readings ends the wait this pass names.
        long seen = controller.changes().version();
        long observed = session.membership().capacity().observed();
        var desired = execution.desired;
        var change = execution.change;
        var plan = execution.plan;
        try {
            while (execution.index < execution.additions.size()) {
                var adding = Objects.requireNonNull(Seq.first(plan.add()).candidate(), "a plan with additions has a candidate");
                if (execution.attempt == null) {
                    execution.attempt = startAttempt(change, execution.index, adding, null,
                            plan.drain().isEmpty() ? Attempt.Cause.GROWTH : Attempt.Cause.REPLACE,
                            host(adding, execution.additions.get(execution.index).directions()));
                    execution.attempts.add(execution.attempt);
                    execution.reported = false;
                }
                var attempt = execution.attempt;
                if (!execution.reported) {
                    if (!attempt.opening().isDone() && !attempt.decided().isDone() && !desired.changed().isDone()) {
                        return new Step.Wait(desired, waitsFor(Blocking.IN_FLIGHT, observed, seen, null,
                                List.of(attempt.opening(), attempt.decided())));
                    }
                    if (attempt.id() != 0) execution.started.add(attempt.id());
                    // The quota's further starts wait behind this attempt: reported once it started, in its opportunity.
                    if (plan.heldBehind() > 0 && attempt.id() != 0) owner.suppressWaiting(adding, plan.heldBehind());
                    execution.ids = List.copyOf(execution.started);
                    publish(desired, session.membership().capacity(), plan.heldBehind() > 0 ? Blocking.IN_FLIGHT : Blocking.CONFIRMATION,
                            execution.ids);
                    execution.reported = true;
                }
                if (!attempt.decided().isDone() && !desired.changed().isDone()) {
                    return new Step.Wait(desired, waitsFor(Blocking.CONFIRMATION, observed, seen, null, List.of(attempt.decided())));
                }
                if (desired.changed().isDone() && change.controllerFence().desired == desired) return new Step.Done();
                var outcome = attempt.result();
                assert outcome != null : "the attempt publishes its result before deciding";
                if (outcome.disposition() != Attempt.Disposition.CONFIRMED) return new Step.Done();
                execution.index++;
                execution.attempt = null;
            }
            var active = change.controllerFence().desired;
            var result = change.commitControlled();
            if (active != change.controllerFence().desired) return new Step.Again();
            if (result == null) return new Step.Done();
            var ids = execution.ids;
            var done = List.<CompletableFuture<?>>of(change.done());
            return switch (result.status()) {
                case COMMITTED -> {
                    for (var intent : active.value().replace()) for (var id : result.draining()) {
                        if (intent.members().contains(id)) replaced.add(id);
                    }
                    yield new Step.Done();
                }
                case STALE_DECISION -> {
                    if (change.terminated()) yield new Step.Done();
                    publish(active, result.capacity(), Blocking.STALE_DECISION, ids);
                    yield new Step.Wait(active, waitsFor(Blocking.STALE_DECISION, result.capacity().observed(), seen, null, done));
                }
                case EXPIRED, STALE_POLICY, STALE_TARGET, ATTEMPT_FAILED, CANCELLED, SESSION_CLOSED -> new Step.Done();
                case BLOCKED_CLEANUP, QUEUE_FULL -> {
                    var held = result.status() == CapacityChange.Status.QUEUE_FULL ? Blocking.QUEUE_FULL : Blocking.BLOCKED_CLEANUP;
                    publish(active, result.capacity(), held, ids);
                    yield new Step.Wait(active, waitsFor(held, result.capacity().observed(), seen, null, done));
                }
                case BLOCKED_COVERAGE -> {
                    publish(active, result.capacity(), Blocking.COVERAGE, ids);
                    yield new Step.Blocked();
                }
                case WAITING_STABILITY, WAITING_CONFIRMATION -> {
                    publish(active, result.capacity(), Blocking.STABILITY, ids);
                    yield new Step.Wait(active, waitsFor(Blocking.STABILITY, result.capacity().observed(), seen, null, done));
                }
                case WAITING_EPOCH -> {
                    publish(active, result.capacity(), Blocking.EPOCH, ids);
                    yield new Step.Wait(active, waitsFor(Blocking.EPOCH, result.capacity().observed(), seen, null, done));
                }
            };
        } catch (Transaction.MemberRefused refused) {
            // The grant recorded its suppression and kept the owner's place: it waits like a refused first member.
            publish(desired, execution.capacity, refused.blocked, List.of());
            return new Step.Blocked();
        } catch (CapacityChangeException blocked) {
            suppress(desired, plan.add().stream().map(Provision::candidate).collect(Lists.toList()), blocking(blocked));
            publish(desired, execution.capacity, blocking(blocked), List.of());
            return new Step.Blocked();
        }
    }

    private static Opening startAttempt(Transaction change, int index, Candidate candidate,
                                 Directions need, Attempt.Cause cause, CarrierCache.HostGates host) throws IOException {
        CarrierOpener opener = open -> {
            var result = candidate.opener().orElseThrow().open(open);
            return new CarrierOpener.Opened(result.carriers().stream()
                    .map(io -> io.withCarrier(candidate.kind()).withVariant(candidate.variant())).collect(Lists.toList()), result.failure());
        };
        return change.startControllerMember(index, opener, need, cause, candidate, host);
    }

    /** Whether the attempt failed to deliver; recovery pacing advances on every such failure. */
    static boolean recoveryFailed(Attempt.Disposition disposition) {
        return switch (disposition) {
            case DIAL_FAILED, HOOK_FAILED, DEADLINE, JOIN_REFUSED, CONFIRMATION_FAILED -> true;
            case CONFIRMED, CANCELLED, NO_LONGER_NEEDED, SESSION_CLOSED, DIAL_AFTER -> false;
        };
    }

    /**
     * The latest recovery start that leaves a full attempt before the resume grace expires, while the session is
     * suspended with a known deadline, or {@link Time#NEVER}. It matches {@code Session.recoveryCutoff} on the
     * owner, which the reservation applies.
     */
    long recoveryCutoff() {
        long deadline = grace;
        return deadline == Time.NEVER || !ACCESS.driver(session).info().suspended() ? Time.NEVER
                : Time.sub(deadline, Time.nanos(controller.timeout()));
    }

    static boolean candidateFailed(Attempt.Result result) {
        return switch (result.disposition()) {
            case DIAL_FAILED -> true;
            case CONFIRMATION_FAILED, JOIN_REFUSED, DEADLINE -> {
                boolean transport = false;
                for (Throwable cause = result.error(); cause != null; cause = cause.getCause()) {
                    if (cause instanceof io.zmux.carrier.CarrierFaultException || cause instanceof java.io.EOFException
                            || cause instanceof java.net.SocketException
                            // A local interrupt or close (AsynchronousCloseException, including
                            // ClosedByInterruptException) is not a carrier failure.
                            || (cause instanceof java.nio.channels.ClosedChannelException
                                && !(cause instanceof java.nio.channels.AsynchronousCloseException))
                            || (cause instanceof java.net.SocketTimeoutException && !(cause instanceof JoinTimeoutException))) {
                        transport = true;
                        break;
                    }
                }
                yield transport;
            }
            default -> false;
        };
    }

    /**
     * What a pass waits for once it published its outcome: any session change after the capacity it planned from,
     * its target's change, the binding's stop, its retry time, the controller domain's changes when its block can
     * end by them, and the in-flight work it named.
     */
    record Waits(long observed, long seen, boolean domain, Long retry, List<CompletableFuture<?>> work) {}

    /**
     * The one mapping from a pass's block to what it waits for. Blocks that only the session's own state or policy can
     * end (its capacity, Join room, coverage, a stale decision, authorization, the deadline) do not wake on the
     * domain's changes: withdrawing their own demand publishes one, which would only repeat the pass.
     */
    static Waits waitsFor(Blocking blocked, long observed, long seen, Long retry, List<CompletableFuture<?>> work) {
        boolean domain = switch (blocked) {
            case BLOCKED_CAPACITY, NO_JOIN_CAPACITY, COVERAGE, STALE_DECISION, UNAUTHORIZED, DEADLINE -> false;
            default -> true;
        };
        return new Waits(observed, seen, domain, retry, List.copyOf(work));
    }

    static Waits waitsFor(Blocking blocked, long observed, long seen, Long retry) {
        return waitsFor(blocked, observed, seen, retry, List.of());
    }

    private void await(Target desired, Waits waits) throws InterruptedException, ExecutionException {
        var change = session.membership().capacityChanged(waits.observed());
        var timer = new CompletableFuture<Void>();
        Long retry = waits.retry();
        Runnable cancel = retry == null ? () -> {} : controller.clock().schedule(retry, () -> timer.complete(null));
        var events = new ArrayList<>(waits.work());
        events.add(change);
        events.add(desired.changed());
        events.add(stop);
        events.add(timer);
        if (waits.domain()) events.add(controller.changes().after(waits.seen()));
        try {
            if (retry != null && controller.clock().now() >= retry) timer.complete(null);
            CompletableFuture.anyOf(events.toArray(new CompletableFuture<?>[0])).get();
        } finally {
            cancel.run();
            change.cancel(false);
        }
    }
}
