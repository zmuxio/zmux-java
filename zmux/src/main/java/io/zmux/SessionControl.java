package io.zmux;

import java.io.IOException;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import io.zmux.internal.core.Time;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/** The target binding of one session. The session retains its attached carriers when the binding stops. */
public final class SessionControl implements AutoCloseable {
    /** The stage preventing further progress. */
    public enum Blocking {
        NONE, CAPACITY, NO_JOIN_CAPACITY, EXECUTION, CLEANUP, QUEUE_FULL, NO_ELIGIBLE_CANDIDATE, CONFIRMATION, STABILITY, COVERAGE, EPOCH,
        /** Further starts of a quota with affinity wait for the attempt in flight on its one candidate. */
        IN_FLIGHT,
        /** The local session policy excludes every applicable recovery candidate's requested layout. */
        TOPOLOGY_EXCLUDED,
        /** The host requires a later start for the candidate. */
        DIAL_AFTER,
        /** No time remains for a new attempt. */
        DEADLINE,
        /** The controller no longer accepts work. */
        STALE_DECISION, OWNER_CLOSED, CANDIDATE_AVOIDED
    }

    /** The last committed controller observation, with the anchor of each quota that has carrier affinity. */
    public record Snapshot(long generation, Long predecessor, long targetRevision, CapacitySnapshot capacity, Blocking blocked,
                           List<Long> attempts, Long nextRetry, SessionController.Occupancy occupancy, List<AnchorView> anchors,
                           List<ReplacementState> replacements) {
        public Snapshot {
            attempts = List.copyOf(attempts);
            anchors = List.copyOf(anchors);
            replacements = List.copyOf(replacements);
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
    private record Provision(SessionController.Candidate candidate, SessionTarget.Quota quota) {}
    private record Recovery(Provision provision, CapacityChange change, Attempt attempt) {
        void closeChange() { change.close(); }
        void cancelUnneeded() { change.cancelUnneeded(); }
    }
    private record RecoveryStart(Recovery recovery, Blocking blocked) {}
    private record RecoveryPlan(List<Provision> available, Long retry, boolean topologyExcluded, boolean dialBlocked,
                                List<SessionController.BlockedStart> suppressed) {}
    private record ReplacementPlan(LinkedHashSet<MemberId> retire, Map<String, Long> avoid, long epoch, boolean stale) {}
    private record MemberPolicy(SessionTarget.Preferences preferences, SessionTarget.Rotation rotation) {}
    private record Plan(List<Provision> add, Set<MemberId> drain, long epoch,
                        Blocking blocked, Long retry, String pool, int heldBehind) {
        Plan(List<Provision> add, Set<MemberId> drain, long epoch, Blocking blocked, Long retry, String pool) {
            this(add, drain, epoch, blocked, retry, pool, 0);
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
    private final Set<CapacityChange> changes = new LinkedHashSet<>();
    private String lastPool;
    private long epochRequested;
    private boolean requestedEpoch;
    private Map<MemberId, MemberPolicy> installed = Map.of();
    private final QuotaAnchors anchors;
    // Replacement intents whose members all drained; each re-derives the anchors once.
    private final Set<String> readopted = new java.util.HashSet<>();
    private volatile List<AnchorView> anchorViews = List.of();
    // The worker records successful drain commits, then publishes their outcomes with capacity.
    private final Set<MemberId> replaced = new java.util.HashSet<>();
    // The capacity the planner last read; anchor availability applies its topology.
    private volatile CapacitySnapshot planned;
    // Per quota with affinity: outstanding starts already charged one in-flight suppression.
    private final Map<QuotaAnchors.Key, Integer> heldCharged = new java.util.HashMap<>();

    SessionControl(SessionController controller, SessionController.Owner owner, ZmuxSession session, SessionTarget target, CapacitySnapshot initial, long generation, Long predecessor) {
        this.generation = generation;
        this.predecessor = predecessor;
        this.controller = controller;
        this.owner = owner;
        this.session = session;
        dialAfter = new java.util.concurrent.ConcurrentHashMap<>(controller.initialDialAfter());
        this.target = new Target(target, new CompletableFuture<>());
        snapshot = new Snapshot(generation, predecessor, target.revision(), initial, Blocking.NONE, List.of(), null,
                owner.occupancy(), List.of(), replacements(target, initial));
        planned = initial;
        anchors = new QuotaAnchors(QuotaAnchors.ports(controller, () -> planned, this::after));
        feedback = new MemberFeedback(controller, session);
        worker = Thread.ofVirtual().name("zmux-session-control").unstarted(this::run);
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

        /** Whether the retirement this target asked for still holds: the owner-side drain admission. */
        boolean evidenceValid(CapacitySnapshot capacity) {
            return SessionControl.this.evidenceValid(desired.value(), capacity);
        }

        boolean current() {
            return session.control.get() == SessionControl.this && target == desired && !stop.isDone();
        }

        Object submit(io.zmux.internal.loop.Operation.Step step, Object stale) throws IOException {
            return session.run(op -> current() ? step.attempt(op) : stale);
        }

        void commit(Runnable step) {
            if (current()) step.run();
        }

        void track(CapacityChange change) { changes.add(change); }
        void untrack(CapacityChange change) { changes.remove(change); }

        void demand() {
            var capacity = session.capacityOnOwner();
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
                owner.retainOpportunities(targetCandidates(target.value()));
                return null;
            }, null);
        } catch (IOException ended) {
            // The session is gone: its binding withdraws the demand itself.
        }
    }

    // One transaction owns the staggered alternatives and their absolute deadline.
    final class RecoveryBatch {
        private final Fence fence;
        private final Set<CapacityChange> active = new LinkedHashSet<>();
        private long id;
        private long deadline = Time.NEVER;
        private boolean adopted, closed;
        private CapacityChange.Status lastRollback;

        private RecoveryBatch(Fence fence) { this.fence = fence; }

        long bound(long end) { return Math.min(deadline, end); }

        long reserve(CapacityChange change, long end, int attachments) {
            active.add(change);
            if (id == 0) {
                id = session.nextCapacityBatch();
                deadline = end;
                session.driver.controlEvent(new SessionEvent.BatchReserved(generation, fence.revision(), id,
                        session.core.now(), deadline, attachments));
            }
            return id;
        }

        void tighten(long cutoff) {
            if (cutoff >= deadline) return;
            deadline = cutoff;
            for (var change : active) change.tightenDeadline(cutoff);
        }

        void remove(CapacityChange change, CapacityChange.Status status) {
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

        void confirmed(CapacityChange change) {
            adopted = true;
            change.terminateOnOwner(CapacityChange.Status.COMMITTED, null);
            var remaining = need(session.capacityOnOwner());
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
            if (id != 0 && rolledBack) session.driver.controlEvent(new SessionEvent.BatchRolledBack(
                    generation, fence.revision(), id, session.core.now(), lastRollback == null ? reason : lastRollback));
            if (recoveryBatch == this) recoveryBatch = null;
        }
    }

    private RecoveryBatch recoveryBatch;

    /** The live recovery transaction: its batch, the directions it still needs and its running candidates. */
    record RecoveryView(long batch, Directions need, List<String> attempts) {}

    /** The live recovery transaction as the session owner sees it, or null when none runs. */
    RecoveryView recoveryView() throws IOException {
        return (RecoveryView) session.run(op -> {
            var live = recoveryBatch;
            return live == null ? null : new RecoveryView(live.id, live.need(session.capacityOnOwner()), live.running());
        });
    }

    private void terminateChanges(CapacityChange.Status reason) {
        if (recoveryBatch != null) recoveryBatch.close(reason);
        for (var change : List.copyOf(changes)) change.terminateOnOwner(reason, null);
    }

    void install(SessionControl previous) {
        session.driver.post(() -> {
            unwatchSuspension = session.core.watchSuspension(deadline -> grace = deadline);
            grace = session.core.recoveryCutoff(0);
        });
        fence().demand();
        if (previous == null) feedback.start();
        else {
            feedback.takeOver(previous.feedback);
            owner.inheritOpportunities(previous.owner, targetCandidates(target.value()));
            previous.revoke();
        }
    }

    private Set<SessionController.Candidate> targetCandidates(SessionTarget value) {
        var result = new LinkedHashSet<SessionController.Candidate>();
        for (var group : value.groups()) for (var quota : group.quotas()) {
            if (quota.count() > 0) for (var id : quota.candidates()) result.add(controller.candidate(id));
        }
        return result;
    }

    private Set<SessionController.Candidate> wanted(CapacitySnapshot capacity, Directions need) {
        var result = new LinkedHashSet<SessionController.Candidate>();
        for (var c : controller.candidates()) {
            if (!c.attachments().isEmpty() && intersects(need, c.member().directions()) && allowed(capacity, c)) result.add(c);
        }
        return result;
    }

    /** The binding's outage journal after recording the current coverage, or null without one. */
    CarrierCache.Outage outageForAttempt() { return feedback.outage(); }

    void detach() {
        revoke();
        session.driver.post(() -> unwatchSuspension.run());
        feedback.close();
    }

    private void revoke() {
        fence().commit(() -> terminateChanges(CapacityChange.Status.CANCELLED));
        stop.complete(null);
        owner.recoveryDemand(Set.of());
        owner.withdraw();
        session.driver.publishCompletion(() -> done.complete(null));
    }

    void start() { worker.start(); }

    /** Validates and publishes an entire new target revision. */
    public synchronized void setTarget(SessionTarget next) throws IOException {
        if (!fence().current()) throw new SessionController.StaleBindingException();
        controller.validate(Objects.requireNonNull(next));
        controller.checkEnvelope(next, session.capacity());
        var current = target;
        if (next.equals(current.value())) return;
        if (Long.compareUnsigned(next.revision(), current.value().revision()) <= 0) {
            throw new IllegalArgumentException("stale or conflicting target revision " + Long.toUnsignedString(current.value().revision()));
        }
        new Fence(current).submit(op -> {
            for (var replacement : next.replace()) for (var input : replacement.evidence()) {
                if (input.binding() != generation || input.targetRevision() != current.value().revision()
                        || !session.validQualityInput(input)) {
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
            owner.retainOpportunities(targetCandidates(next));
            session.core.targetChanged(generation, next.revision(), false, null);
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

    private long after(SessionController.Candidate candidate) { return dialAfter.getOrDefault(candidate.id(), 0L); }

    private Long dialBlock(SessionController.Candidate candidate, long now) {
        long after = after(candidate);
        return now < after ? after : null;
    }

    public Snapshot snapshot() { return snapshot; }

    /** Waits for a publication after the observed snapshot, or for the binding to close. */
    synchronized CompletableFuture<Snapshot> awaitSnapshotChange(Snapshot observed) {
        if (snapshot != observed) return CompletableFuture.completedFuture(snapshot);
        if (snapshotFailure != null) return CompletableFuture.failedFuture(snapshotFailure);
        if (nextSnapshot == null) nextSnapshot = new CompletableFuture<>();
        return nextSnapshot.copy();
    }

    public CompletableFuture<Void> done() { return done.copy(); }

    synchronized SessionControl replaceWith(SessionController replacement, SessionTarget target, String bootstrapCandidate) throws IOException {
        return replacement.bind(session, target, bootstrapCandidate, false, replacement.new Owner(), this);
    }

    /** Releases this binding if it still owns the session. */
    public synchronized void release() throws IOException {
        fence().submit(op -> {
            detach();
            session.control.set(null);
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
                Target desired = target;
                var available = controller.available();
                var capacity = session.capacity();
                Directions need = missing(capacity);
                new Fence(desired).submit(op -> {
                    fence().demand();
                    return null;
                }, null);
                var recovery = need == Directions.NONE ? null : recoveryPlan(desired.value(), capacity, need, Set.of());
                if (recovery != null && !recovery.available().isEmpty()) {
                    Long retry = recover(desired);
                    if (retry != null && desired == target) {
                        var latest = session.capacity();
                        if (missing(latest) != Directions.NONE)
                            await(desired, latest.observed(), available, retry);
                    }
                    continue;
                }
                var suppressed = new ArrayList<SessionController.BlockedStart>();
                Plan plan = recovery == null ? plan(desired, capacity, suppressed)
                        : new Plan(List.of(), Set.of(), 0, Blocking.NO_ELIGIBLE_CANDIDATE, recovery.retry(), null);
                if (recovery != null) suppress(desired, recovery.suppressed());
                else if (plan.add().isEmpty() && plan.epoch() <= capacity.epoch()) suppress(desired, suppressed);
                else suppress(desired, suppressed.stream()
                        .filter(start -> start.reason() == CarrierCache.Suppression.CANDIDATE_AVOIDED).toList());
                var blocked = plan.blocked();
                Long retry = earliest(plan.retry(), recovery == null ? null : recovery.retry());
                if (blocked == Blocking.NO_ELIGIBLE_CANDIDATE && recovery != null) {
                    if (recovery.topologyExcluded()) blocked = Blocking.TOPOLOGY_EXCLUDED;
                    else if (recovery.dialBlocked() && java.util.Objects.equals(retry, recovery.retry())) blocked = Blocking.DIAL_AFTER;
                }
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
                            var current = session.capacityOnOwner();
                            if (current.epoch() == capacity.epoch() && missing(current) == Directions.NONE
                                    && evidenceValid(desired.value(), current)) {
                                session.core.advanceEpoch();
                                requestedEpoch = true;
                                epochRequested = capacity.epoch();
                            }
                            return null;
                        }, null);
                    }
                    publish(desired, capacity, Blocking.EPOCH, List.of());
                } else if (!plan.add().isEmpty() || !plan.drain().isEmpty()) {
                    if (execute(desired, capacity, plan)) continue;
                    blocked = snapshot.blocked();
                    retry = earliest(retry, snapshot.nextRetry());
                } else {
                    if (blocked == Blocking.NONE) new Fence(desired).submit(op -> {
                        owner.withdraw();
                        owner.endOpportunities();
                        return null;
                    }, null);
                }
                var current = session.capacity();
                if (current.policyRevision() != capacity.policyRevision() || current.covered() != capacity.covered()
                        || current.stable() != capacity.stable() || current.localCarriers() < capacity.localCarriers()
                        || current.localAttachments() < capacity.localAttachments()) continue;
                // Local denials can withdraw the owner's queue entry. That wake serves other
                // bindings. This pass needs new session state or a scheduled eligibility change.
                switch (blocked) {
                    case CAPACITY, NO_JOIN_CAPACITY, COVERAGE, STALE_DECISION, TOPOLOGY_EXCLUDED, DEADLINE ->
                            await(desired, current.observed(), new CompletableFuture<>(), retry);
                    default -> await(desired, current.observed(), available, retry);
                }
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
                    owner.occupancy(), anchorViews, replacements(desired.value(), capacity));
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
                .map(id -> replacement(intent, id, capacity))).toList();
    }

    private boolean evidenceValid(SessionTarget desired, CapacitySnapshot capacity) {
        return desired.replace().stream()
                .filter(intent -> intent.members().stream()
                        .anyMatch(id -> replacement(intent, id, capacity).state() == ReplacementOutcome.PENDING))
                .flatMap(intent -> intent.evidence().stream()).allMatch(session::validQualityInput);
    }

    private void suppress(Target desired, List<SessionController.BlockedStart> starts) throws IOException {
        if (starts.isEmpty()) return;
        new Fence(desired).submit(op -> {
            starts.forEach(owner::suppressDue);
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
                    op -> replacement.evidence().stream().allMatch(session::validQualityInput), false))) {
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

    private Plan plan(Target targetAtPlan, CapacitySnapshot capacity, List<SessionController.BlockedStart> suppressed) throws IOException {
        SessionTarget desired = targetAtPlan.value();
        planned = capacity;
        boolean recovering = missing(capacity) != Directions.NONE;
        List<CapacitySnapshot.Member> members = capacity.members();
        var replacement = planReplacements(targetAtPlan, members);
        var retire = replacement.retire();
        long epoch = replacement.epoch();
        var slots = new ArrayList<Slot>();
        desired.groups().stream().sorted(Comparator.comparing(SessionTarget.Group::id)).forEach(group ->
            group.quotas().stream().sorted(Comparator.comparing(SessionTarget.Quota::id)).forEach(quota -> {
                for (int i = 0; i < Math.min(quota.count(), members.size() + 1L); i++) slots.add(new Slot(group, quota));
            }));
        int[] matches = new int[members.size()];
        java.util.Arrays.fill(matches, -1);
        for (int i = 0; i < slots.size(); i++) match(i, slots, members, retire, matches, new boolean[matches.length]);
        var fulfilled = new boolean[slots.size()];
        var memberForSlot = new int[slots.size()];
        var preferences = new LinkedHashMap<MemberId, MemberPolicy>();
        Long retry = null, hostRetry = null;
        long now = controller.clock().now();
        for (int i = 0; i < matches.length; i++) {
            var member = members.get(i);
            if (matches[i] >= 0) {
                var slot = slots.get(matches[i]);
                memberForSlot[matches[i]] = i;
                var candidate = controller.candidate(member.candidate());
                var rotation = slot.group().rotation();
                preferences.put(member.id(), new MemberPolicy(candidate.preferences(slot.quota()), rotation));
                long ageDue = rotation.maxAge().isZero() ? Time.NEVER : Time.add(member.joinedAt(), Time.nanos(rotation.maxAge()));
                if (member.rotationDue() || ageDue <= now) {
                    if (!recovering) retire.add(member.id());
                    else fulfilled[matches[i]] = true;
                } else {
                    fulfilled[matches[i]] = true;
                    if (ageDue != Time.NEVER) retry = earliest(retry, ageDue);
                }
            } else if (!desired.groups().isEmpty() && !member.draining() && !member.candidate().isEmpty()) retire.add(member.id());
        }
        applyMemberPolicies(targetAtPlan, preferences);
        observeAnchors(targetAtPlan, members);
        var anchored = new LinkedHashSet<QuotaAnchors.Key>();
        int pivot = 0;
        if (lastPool != null) {
            while (pivot < slots.size() && slots.get(pivot).group().id().compareTo(lastPool) <= 0) pivot++;
        }
        boolean deficit = false;
        boolean avoided = false;
        for (boolean matched : fulfilled) deficit |= !matched;
        if (!deficit) {
            if (!recovering && retire.isEmpty()) {
                for (int offset = 0; offset < slots.size(); offset++) {
                    int i = (pivot + offset) % slots.size();
                    var slot = slots.get(i);
                    var quota = slot.quota();
                    if (QuotaAnchors.enabled(quota)) {
                        var key = new QuotaAnchors.Key(slot.group().id(), quota.id());
                        if (!anchored.add(key)) continue;
                        var matched = new ArrayList<CapacitySnapshot.Member>();
                        for (int m = 0; m < matches.length; m++) {
                            if (matches[m] >= 0 && slots.get(matches[m]).group() == slot.group() && slots.get(matches[m]).quota() == quota) {
                                matched.add(members.get(m));
                            }
                        }
                        var maintenance = anchors.maintain(key, quota, matched, suppressed);
                        if (maintenance == null) continue;
                        if (maintenance.add() != null) {
                            return new Plan(List.of(new Provision(maintenance.add(), quota)), Set.of(maintenance.drain()), 0,
                                    Blocking.NONE, retry, slot.group().id());
                        }
                        if (maintenance.hostWait()) hostRetry = earliest(hostRetry, maintenance.retry());
                        else retry = earliest(retry, maintenance.retry());
                        continue;
                    }
                    var member = members.get(memberForSlot[i]);
                    if (member.stable() != member.expected()) continue;
                    for (var upgrade : controller.upgrades(controller.candidate(member.candidate()), quota, capacity)) {
                        Long after = dialBlock(upgrade, now);
                        if (after == null) {
                            return new Plan(List.of(new Provision(upgrade, quota)), Set.of(member.id()), 0, Blocking.NONE, retry, slot.group().id());
                        }
                        suppressed.add(new SessionController.BlockedStart(upgrade, CarrierCache.Suppression.DIAL_AFTER, after));
                        hostRetry = earliest(hostRetry, after);
                    }
                }
            }
            var blocked = replacement.stale() ? Blocking.STALE_DECISION : recovering ? Blocking.NO_ELIGIBLE_CANDIDATE : Blocking.NONE;
            if (hostRetry != null && (retry == null || hostRetry <= retry)) blocked = Blocking.DIAL_AFTER;
            return new Plan(List.of(), recovering || retire.isEmpty() ? Set.of() : Set.of(retire.getFirst()),
                    epoch, blocked, earliest(retry, hostRetry), null);
        }
        for (int offset = 0; offset < slots.size(); offset++) {
            int i = (pivot + offset) % slots.size();
            if (fulfilled[i]) continue;
            Slot slot = slots.get(i);
            if (QuotaAnchors.enabled(slot.quota())) {
                var key = new QuotaAnchors.Key(slot.group().id(), slot.quota().id());
                if (!anchored.add(key)) continue;
                var growth = anchors.growth(key, slot.quota(), replacement.avoid(), suppressed);
                avoided |= growth.avoided();
                if (growth.candidate() != null) {
                    var drains = recovering || retire.isEmpty() ? Set.<MemberId>of() : Set.of(retire.getFirst());
                    // Every other unfilled slot of the quota uses the same candidate and waits for this attempt.
                    // (Slots are bounded by the member count; the quota's own count is the outstanding demand.)
                    int behind = slot.quota().count() - 1;
                    for (int j = 0; j < slots.size(); j++) {
                        if (fulfilled[j] && slots.get(j).group() == slot.group() && slots.get(j).quota() == slot.quota()) behind--;
                    }
                    chargeInFlight(key, growth.candidate(), behind);
                    return new Plan(List.of(new Provision(growth.candidate(), slot.quota())), drains, epoch,
                            Blocking.NONE, earliest(retry, hostRetry), slot.group().id(), behind);
                }
                heldCharged.remove(key);
                if (growth.hostWait()) hostRetry = earliest(hostRetry, growth.retry());
                else retry = earliest(retry, growth.retry());
                continue;
            }
            for (var candidate : controller.ranked(slot.quota().candidates())) {
                if (!allowed(capacity, candidate)) {
                    suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.UNAUTHORIZED, null));
                    continue;
                }
                Long until = replacement.avoid().get(candidate.id());
                if (!recovering && until != null && now < until) {
                    Long wake = until == Time.NEVER ? null : until;
                    suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.CANDIDATE_AVOIDED, wake));
                    retry = earliest(retry, wake);
                    avoided = true;
                    continue;
                }
                Long after = dialBlock(candidate, now);
                if (after != null) {
                    suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.DIAL_AFTER, after));
                    hostRetry = earliest(hostRetry, after);
                    continue;
                }
                long delay = controller.retryDelay(candidate);
                if (delay == 0) {
                    Long wake = earliest(retry, hostRetry);
                    var provision = new Provision(candidate, slot.quota());
                    if (recovering || retire.isEmpty()) {
                        return new Plan(List.of(provision), Set.of(), epoch, Blocking.NONE, wake, slot.group().id());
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
                    while (batchSize > 0 && session.replacementJoinRoom(prefix(retire, batchSize)) < batchSize * attachments) {
                        batchSize--;
                    }
                    if (batchSize == 0) {
                        return new Plan(List.of(), Set.of(), epoch, Blocking.NO_JOIN_CAPACITY, wake, slot.group().id());
                    }
                    var drains = prefix(retire, batchSize);
                    return new Plan(java.util.Collections.nCopies(batchSize, provision), drains, epoch,
                            Blocking.NONE, wake, slot.group().id());
                }
                var reason = controller.admission(candidate, false, Time.NEVER);
                if (reason != null) suppressed.add(new SessionController.BlockedStart(candidate, reason, Time.add(now, delay)));
                retry = earliest(retry, Time.add(now, delay));
            }
        }
        Blocking blocked = hostRetry != null && (retry == null || hostRetry <= retry)
                ? Blocking.DIAL_AFTER : replacement.stale() ? Blocking.STALE_DECISION
                : avoided ? Blocking.CANDIDATE_AVOIDED : Blocking.NO_ELIGIBLE_CANDIDATE;
        return new Plan(List.of(), Set.of(), epoch, blocked, earliest(retry, hostRetry), null);
    }

    /**
     * Counts one in-flight suppression per outstanding start held behind the quota's attempt, once: a start already
     * charged is not charged again when the quota replans after a confirmation or a failed attempt.
     */
    private void chargeInFlight(QuotaAnchors.Key key, SessionController.Candidate candidate, int behind) {
        int charged = Math.min(heldCharged.getOrDefault(key, 0), behind);
        for (int i = charged; i < behind; i++) controller.suppressStart(candidate, CarrierCache.Suppression.ALREADY_IN_FLIGHT);
        if (behind > 0) heldCharged.put(key, behind);
        else heldCharged.remove(key);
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
                session.driver.controlEvent(new SessionEvent.QuotaCarrierChanged(generation, desired.revision(), 0,
                        session.core.now(), change.key().group(), change.key().quota(), java.util.Optional.ofNullable(change.from()),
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

    private RecoveryPlan recoveryPlan(SessionTarget desired, CapacitySnapshot capacity, Directions need, Set<String> launched) {
        var ids = controller.candidates().stream().map(SessionController.Candidate::id).toList();
        var available = new ArrayList<Provision>();
        var suppressed = new ArrayList<SessionController.BlockedStart>();
        Long retry = null, hostRetry = null;
        long now = controller.clock().now();
        long cutoff = recoveryCutoff();
        boolean excluded = false, permitted = false;
        for (var candidate : controller.ranked(ids, true, now, anchors.anchors())) {
            if (candidate.attachments().isEmpty() || !intersects(need, candidate.member().directions())) continue;
            if (!allowed(capacity, candidate)) {
                excluded = true;
                continue;
            }
            permitted = true;
            if (launched.contains(candidate.id())) continue;
            long delay = controller.recoveryDelay(candidate, cutoff);
            Long after = dialBlock(candidate, now);
            var reason = controller.admission(candidate, true, cutoff);
            if (after != null || reason != null) {
                Long next = delay > 0 ? Time.add(now, delay) : null;
                if (after != null) {
                    next = next == null ? after : Math.max(next, after);
                    hostRetry = earliest(hostRetry, next);
                    reason = CarrierCache.Suppression.DIAL_AFTER;
                }
                retry = earliest(retry, next);
                Long due = controller.cache.retryMetrics(candidate.cacheKey(), candidate.kind(), candidate.variant()).recoveryRetryAt();
                if (due != null && due > now) continue;
                suppressed.add(new SessionController.BlockedStart(candidate, reason, next));
                continue;
            }
            available.add(new Provision(candidate, quotaFor(desired, candidate)));
        }
        return new RecoveryPlan(available, earliest(retry, hostRetry), excluded && !permitted,
                hostRetry != null && (retry == null || hostRetry <= retry), suppressed);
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

    private Long recover(Target desired) throws IOException, InterruptedException, ExecutionException {
        var running = new ArrayList<Recovery>();
        var launched = new LinkedHashSet<String>();
        var fence = new Fence(desired);
        var batch = new RecoveryBatch(fence);
        fence.submit(op -> { recoveryBatch = batch; return null; }, null);
        boolean retryRound = false;
        long stagger = 0;
        Attempt awaitingStart = null;
        try {
            while (desired == target && !stop.isDone()) {
                var available = controller.available();
                var capacity = session.capacity();
                planned = capacity;
                var need = new RecoveryNeed(recoveryNeed(capacity, running));
                if (awaitingStart != null) {
                    Long started = awaitingStart.openerStartedAt();
                    if (started != null) {
                        stagger = Time.add(started, BootstrapRace.STAGGER_NANOS);
                        awaitingStart = null;
                    } else if (awaitingStart.result() != null) awaitingStart = null;
                }
                var finishedAt = new LinkedHashMap<Recovery, Long>();
                for (var work : running) finishedAt.put(work, work.attempt().finishedAt());
                running.sort(Comparator.comparing(finishedAt::get, Comparator.nullsLast(Long::compare)));
                for (var it = running.iterator(); it.hasNext();) {
                    var recovery = it.next();
                    var result = recovery.attempt().result();
                    if (result == null && need.includes(recovery.provision().candidate().member().directions())) continue;
                    if (result != null && result.disposition() == Attempt.Disposition.CONFIRMED) {
                        anchors.recovered(desired.value(), recovery.provision().candidate());
                        var covered = session.capacity().members().stream().filter(member -> member.id().equals(result.member()))
                                .map(CapacitySnapshot.Member::covered).findFirst().orElse(Directions.NONE);
                        need.confirmed(covered);
                    } else if (result != null) {
                        if (result.disposition() == Attempt.Disposition.DIAL_AFTER) launched.remove(recovery.provision().candidate().id());
                        // Every failure drew a recovery retry; the next round waits for it.
                        retryRound |= recoveryFailed(result.disposition());
                        Directions failed = recovery.provision().candidate().member().directions();
                        Directions remaining = Directions.NONE;
                        for (var other : running) {
                            if (other == recovery || other.attempt().result() != null) continue;
                            var supplied = other.provision().candidate().member().directions();
                            remaining = union(remaining, supplied);
                        }
                        if (intersects(difference(need.missing(), remaining), failed)) stagger = 0;
                    } else recovery.cancelUnneeded();
                    if (awaitingStart == recovery.attempt()) awaitingStart = null;
                    recovery.closeChange();
                    it.remove();
                }
                if (need.missing() == Directions.NONE) return null;
                long now = controller.clock().now();
                var plan = recoveryPlan(desired.value(), capacity, need.missing(), launched);
                Long retry = plan.retry();
                Blocking blocked = plan.topologyExcluded() ? Blocking.TOPOLOGY_EXCLUDED
                        : plan.dialBlocked() ? Blocking.DIAL_AFTER : Blocking.NO_ELIGIBLE_CANDIDATE;
                if (awaitingStart == null && now >= stagger) {
                    if (plan.available().isEmpty()) suppress(desired, plan.suppressed());
                    for (var provision : plan.available()) {
                        var started = startRecovery(desired, capacity, need.missing(), provision, batch);
                        if (started.blocked() != Blocking.NONE) {
                            blocked = started.blocked();
                            if (blocked == Blocking.CLEANUP || blocked == Blocking.EXECUTION || blocked == Blocking.QUEUE_FULL) break;
                            continue;
                        }
                        Recovery recovery = started.recovery();
                        if (recovery == null) continue;
                        running.add(recovery);
                        launched.add(provision.candidate().id());
                        awaitingStart = recovery.attempt();
                        break;
                    }
                }
                if (stagger > now) {
                    if (!plan.available().isEmpty()) retry = stagger;
                    else if (retry != null) retry = Math.max(retry, stagger);
                }
                if (running.isEmpty()) {
                    if (launched.isEmpty()) {
                        publish(desired, capacity, blocked, List.of());
                        await(desired, session.capacity().observed(), available, retry);
                        continue;
                    }
                    if (!retryRound) {
                        var current = session.capacity();
                        if (missing(current) == need.missing()) {
                            publish(desired, current, blocked, List.of(), retry);
                            await(desired, current.observed(), available, retry);
                        }
                    }
                    return retry;
                }
                var ids = running.stream().map(r -> r.attempt().id()).filter(id -> id != 0).toList();
                publish(desired, capacity, Blocking.CONFIRMATION, ids, retry);
                var changed = new ArrayList<CompletableFuture<?>>();
                changed.add(available);
                if (awaitingStart != null) changed.add(awaitingStart.opening());
                for (var work : running) changed.add(work.attempt().decided());
                await(desired, capacity.observed(), CompletableFuture.anyOf(changed.toArray(CompletableFuture[]::new)), retry);
            }
            return null;
        } finally {
            session.driver.post(() -> fence.commit(() -> batch.close(CapacityChange.Status.CANCELLED)));
        }
    }

    private RecoveryStart startRecovery(Target desired, CapacitySnapshot capacity, Directions need, Provision provision, RecoveryBatch batch) throws IOException {
        var request = new ChangeRequest(capacity.policyRevision(), capacity.observed(), controller.timeout(),
                List.of(provision.candidate().member(provision.quota())), Set.of(), 0);
        var admitted = admit(desired, request, provision.candidate(), batch);
        // A successful start transfers the change to the recovery tracked by the owner.
        //noinspection resource
        var change = admitted.change();
        if (change == null) return new RecoveryStart(null, admitted.blocked());
        try {
            if (need == Directions.BOTH) need = provision.candidate().member().directions();
            return new RecoveryStart(new Recovery(provision, change, startAttempt(change,
                    0, provision.candidate(), need, Attempt.Cause.RECOVERY, () -> after(provision.candidate()))), Blocking.NONE);
        } catch (CapacityChangeException blocked) {
            change.cancel();
            suppress(desired, List.of(new SessionController.BlockedStart(provision.candidate(), suppression(blocked), null)));
            return new RecoveryStart(null, blocked.reason() == CapacityChangeException.Reason.EXPIRED
                    ? Blocking.DEADLINE : Blocking.CAPACITY);
        } catch (IOException | RuntimeException | Error failure) {
            change.cancel();
            throw failure;
        }
    }

    private CapacityChange.ControlledChange admit(Target desired, ChangeRequest request,
                                                  SessionController.Candidate candidate, RecoveryBatch recovery) throws IOException {
        try {
            return CapacityChange.begin(session, request, owner, candidate, recovery != null,
                    () -> after(candidate), new Fence(desired), recovery);
        } catch (SessionController.QueueFullException full) {
            return new CapacityChange.ControlledChange(null, Blocking.QUEUE_FULL);
        } catch (CapacityChangeException blocked) {
            new Fence(desired).submit(op -> {
                owner.blocked();
                if (candidate != null) owner.suppressDue(new SessionController.BlockedStart(candidate, suppression(blocked), null));
                return null;
            }, null);
            return new CapacityChange.ControlledChange(null, blocked.reason() == CapacityChangeException.Reason.EXPIRED
                    ? Blocking.DEADLINE : Blocking.CAPACITY);
        }
    }

    private Blocking pendingBlock(Target desired, Blocking blocked) throws IOException {
        return (Blocking) new Fence(desired).submit(op -> owner.blocked() ? blocked : Blocking.OWNER_CLOSED, blocked);
    }

    private void applyMemberPolicies(Target targetAtPlan, Map<MemberId, MemberPolicy> policies) throws IOException {
        if (stop.isDone() || target != targetAtPlan || installed.equals(policies)) return;
        new Fence(targetAtPlan).submit(op -> {
            for (var entry : policies.entrySet()) {
                var policy = entry.getValue();
                var send = policy.preferences().send();
                var receive = policy.preferences().receive();
                var settings = io.zmux.internal.core.Tiers.PipeSettings.builder()
                        .sendPriority(send.tier()).sendStandby(send.standby()).weight(send.weight())
                        .recvPriority(receive.tier()).recvStandby(receive.standby()).build();
                session.core.setMemberPolicy(entry.getKey(), settings, policy.rotation().sendBytes(), policy.rotation().receiveBytes());
            }
            installed = Map.copyOf(policies);
            return null;
        }, null);
    }

    private static Long earliest(Long first, Long second) {
        return first == null || (second != null && second < first) ? second : first;
    }

    private static CarrierCache.Suppression suppression(CapacityChangeException blocked) {
        return switch (blocked.reason()) {
            case EXPIRED -> CarrierCache.Suppression.DEADLINE;
            case STALE_POLICY -> CarrierCache.Suppression.UNAUTHORIZED;
            case BLOCKED_CAPACITY, MEMBER_BUSY -> CarrierCache.Suppression.CAPACITY;
            case UNKNOWN_MEMBER -> CarrierCache.Suppression.STALE;
        };
    }

    private static SessionTarget.Quota quotaFor(SessionTarget target, SessionController.Candidate candidate) {
        return target.groups().stream().flatMap(group -> group.quotas().stream())
                .filter(quota -> quota.count() > 0 && quota.candidates().contains(candidate.id())).findFirst().orElse(null);
    }

    /** The first {@code n} members, in retirement order. */
    private static LinkedHashSet<MemberId> prefix(Set<MemberId> retire, int n) {
        return retire.stream().limit(n).collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private static boolean allowed(CapacitySnapshot capacity, SessionController.Candidate candidate) {
        return SessionController.includes(capacity.topology().getOrDefault(candidate.id(), Directions.BOTH),
                candidate.member().directions());
    }

    private static boolean match(int index, List<Slot> slots, List<CapacitySnapshot.Member> members, Set<MemberId> excluded,
                                 int[] matches, boolean[] seen) {
        var quota = slots.get(index).quota();
        for (int i = 0; i < members.size(); i++) {
            var member = members.get(i);
            if (seen[i] || excluded.contains(member.id()) || !quota.candidates().contains(member.candidate())
                    || !SessionController.includes(member.expected(), quota.directions()) || !member.complete()) continue;
            seen[i] = true;
            if (matches[i] < 0 || match(matches[i], slots, members, excluded, matches, seen)) {
                matches[i] = index;
                return true;
            }
        }
        return false;
    }

    private boolean execute(Target desired, CapacitySnapshot capacity, Plan plan)
            throws IOException, InterruptedException, ExecutionException {
        var additions = plan.add().stream().map(provision -> provision.candidate().member(provision.quota())).toList();
        if (!plan.drain().isEmpty() && !additions.isEmpty()
                && session.replacementJoinRoom(plan.drain()) < additions.stream().mapToInt(member -> member.attachments().size()).sum()) {
            publish(desired, capacity, Blocking.NO_JOIN_CAPACITY, List.of());
            return false;
        }
        var request = new ChangeRequest(capacity.policyRevision(), capacity.observed(), controller.timeout(), additions, plan.drain(), plan.epoch());
        var candidate = plan.add().isEmpty() ? null : plan.add().getFirst().candidate();
        var admitted = admit(desired, request, candidate, null);
        try (var change = admitted.change()) {
            if (change == null) {
                Long retry = null;
                if (admitted.blocked() == Blocking.DIAL_AFTER) {
                    assert candidate != null : "only an addition can be delayed before dialing";
                    retry = after(candidate);
                }
                publish(desired, capacity, admitted.blocked(), List.of(), retry);
                return false;
            }
            List<Long> ids = List.of();
            if (candidate != null) lastPool = plan.pool();
            var started = new ArrayList<Long>();
            for (int index = 0; index < additions.size(); index++) {
                var adding = Objects.requireNonNull(candidate, "a plan with additions has a candidate");
                var attempt = startAttempt(change, index, adding, null,
                        plan.drain().isEmpty() ? Attempt.Cause.GROWTH : Attempt.Cause.REPLACE, () -> after(adding));
                CompletableFuture.anyOf(attempt.opening(), attempt.decided(), desired.changed(), stop).get();
                if (attempt.id() != 0) started.add(attempt.id());
                ids = List.copyOf(started);
                publish(desired, session.capacity(), plan.heldBehind() > 0 ? Blocking.IN_FLIGHT : Blocking.CONFIRMATION, ids);
                CompletableFuture.anyOf(attempt.decided(), desired.changed(), stop).get();
                if (stop.isDone() || (desired.changed().isDone() && change.controllerFence().desired == desired)) return true;
                var outcome = attempt.result();
                assert outcome != null : "the attempt publishes its result before deciding";
                if (outcome.disposition() != Attempt.Disposition.CONFIRMED) return true;
            }
            while (!stop.isDone()) {
                var active = change.controllerFence().desired;
                var available = controller.available();
                var result = change.commitControlled();
                if (result == null || active != change.controllerFence().desired) {
                    if (active != change.controllerFence().desired) continue;
                    return true;
                }
                switch (result.status()) {
                    case COMMITTED -> {
                        for (var intent : active.value().replace()) for (var id : result.draining()) {
                            if (intent.members().contains(id)) replaced.add(id);
                        }
                        return true;
                    }
                    case STALE_DECISION -> {
                        if (change.terminated()) return true;
                        publish(active, result.capacity(), Blocking.STALE_DECISION, ids);
                        await(active, result.capacity().observed(), change.done(), null);
                    }
                    case EXPIRED, STALE_POLICY, STALE_TARGET, ATTEMPT_FAILED, CANCELLED, SESSION_CLOSED -> { return true; }
                    case BLOCKED_CLEANUP, QUEUE_FULL -> {
                        publish(active, result.capacity(), result.status() == CapacityChange.Status.QUEUE_FULL
                                ? Blocking.QUEUE_FULL : Blocking.CLEANUP, ids);
                        await(active, result.capacity().observed(), CompletableFuture.anyOf(available, change.done()), null);
                    }
                    case BLOCKED_COVERAGE -> {
                        publish(active, result.capacity(), Blocking.COVERAGE, ids);
                        return false;
                    }
                    case WAITING_STABILITY, WAITING_CONFIRMATION -> {
                        publish(active, result.capacity(), Blocking.STABILITY, ids);
                        await(active, result.capacity().observed(), CompletableFuture.anyOf(controller.available(), change.done()), null);
                    }
                    case WAITING_EPOCH -> {
                        publish(active, result.capacity(), Blocking.EPOCH, ids);
                        await(active, result.capacity().observed(), change.done(), null);
                    }
                }
            }
            return true;
        } catch (CapacityChangeException blocked) {
            suppress(desired, plan.add().stream().map(provision ->
                    new SessionController.BlockedStart(provision.candidate(), suppression(blocked), null)).toList());
            publish(desired, capacity, blocked.reason() == CapacityChangeException.Reason.EXPIRED
                    ? Blocking.DEADLINE : Blocking.CAPACITY, List.of());
            return false;
        }
    }

    private static Attempt startAttempt(CapacityChange change, int index, SessionController.Candidate candidate,
                                 Directions need, Attempt.Cause cause, java.util.function.LongSupplier dialAfter) throws IOException {
        CarrierOpener opener = (setup, open) -> {
            var result = candidate.opener().open(setup, open);
            return new CarrierOpener.Opened(result.carriers().stream()
                    .map(io -> io.withCarrier(candidate.kind()).withVariant(candidate.variant())).toList(), result.failure());
        };
        return change.startControllerMember(index, opener, need, cause, candidate, dialAfter);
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
        return deadline == Time.NEVER || !session.driver.info().suspended() ? Time.NEVER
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

    private void await(Target desired, long observed, CompletableFuture<?> available, Long retry)
            throws InterruptedException, ExecutionException {
        var change = session.awaitCapacityChange(observed);
        var timer = new CompletableFuture<Void>();
        Runnable cancel = retry == null ? () -> {} : controller.clock().schedule(
                retry, () -> timer.complete(null));
        try {
            if (retry != null && controller.clock().now() >= retry) timer.complete(null);
            CompletableFuture.anyOf(change, desired.changed(), stop, available, timer).get();
        } finally {
            cancel.run();
            change.cancel(false);
        }
    }
}
