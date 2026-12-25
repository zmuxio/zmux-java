package io.zmux.control;

import io.zmux.Attempt;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.AttachmentSpec;
import io.zmux.Cancellation;
import io.zmux.CapacityChangeException;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.DialAfterException;
import io.zmux.Directions;
import io.zmux.JoinRefusedException;
import io.zmux.JoinTimeoutException;
import io.zmux.MemberId;
import io.zmux.MemberSpec;
import io.zmux.OpenRequest;
import io.zmux.PipeId;
import io.zmux.PipeRefusedException;
import io.zmux.SessionClosedException;
import io.zmux.SessionEvent;
import io.zmux.ZmuxSession;

import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.Action;
import io.zmux.internal.core.Joins;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.SessionCapacity;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.core.Time;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Seq;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

final class Transaction implements io.zmux.internal.control.TransactionState {
    static {
        io.zmux.internal.control.TransactionState.install((session, request) ->
                begin(session, request, null, null, false, () -> 0, null, null).change());
    }

    private final ZmuxSession session;
    private final ChangeRequest request;
    private final SessionController.Owner controllerOwner;
    private volatile SessionControl.Fence fence;
    private final SessionControl.RecoveryBatch recovery;
    private final long batch;
    private final SessionController.Lease[] controllerLeases;
    private final Joins.JoinReservation reservation;
    private final SessionCapacity.DrainClaim drain;
    /** The drained members the commit actually retired, set on the owner before the change completes. */
    private Set<MemberId> drained = Set.of();
    private volatile long ownerDeadline;
    private final Opening[] attempts;
    private final SessionCapacity.Member[] members;
    private Runnable removeDeadline = () -> {};
    private final Runnable removeSuspensionObserver;
    private final Runnable removeCloseObserver;
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private volatile Status terminal;

    private record ControllerAttempt(Directions need, Attempt.Cause cause, Candidate candidate,
                                     CarrierCache.HostGates host) {}

    private Transaction(ZmuxSession session, ChangeRequest request, SessionController.Owner controllerOwner,
                           SessionController.Lease controllerLease, Joins.JoinReservation reservation,
                           SessionCapacity.DrainClaim drain, long deadline, SessionControl.Fence fence,
                           SessionControl.RecoveryBatch recovery) {
        this.session = session;
        this.request = request;
        this.controllerOwner = controllerOwner;
        this.reservation = reservation;
        this.drain = drain;
        this.fence = fence;
        this.recovery = recovery;
        int attachments = request.add().stream().mapToInt(m -> m.attachments().size()).sum();
        batch = recovery != null ? recovery.reserve(this, deadline, attachments)
                : fence != null ? ACCESS.binding(session).nextCapacityBatch() : 0;
        ownerDeadline = deadline;
        attempts = new Opening[request.add().size()];
        members = new SessionCapacity.Member[attempts.length];
        controllerLeases = new SessionController.Lease[attempts.length];
        if (controllerLease != null) controllerLeases[0] = controllerLease;
        removeCloseObserver = ACCESS.driver(session).watchEnding(error -> terminateOnOwner(Status.SESSION_CLOSED, null));
        removeSuspensionObserver = controllerLease == null ? () -> {}
                : ACCESS.driver(session).core().watchSuspension(grace -> onCurrent(() -> {
                    long cutoff = Time.sub(grace, 1);
                    if (recovery == null) tightenDeadline(cutoff);
                    else recovery.tighten(cutoff);
                }));
        armDeadline();
        if (fence != null) {
            fence.track(this);
            if (recovery == null) ACCESS.driver(session).controlEvent(new SessionEvent.BatchReserved(fence.generation(),
                    fence.revision(), batch, ACCESS.driver(session).core().now(), deadline, attachments));
        } else {
            ACCESS.driver(session).core().hostChangeBegan();
        }
    }

    void tightenDeadline(long cutoff) {
        if (terminal == null && cutoff < ownerDeadline) {
            ownerDeadline = cutoff;
            armDeadline();
        }
    }

    private void armDeadline() {
        removeDeadline.run();
        removeDeadline = ACCESS.driver(session).capacityDeadline(ownerDeadline, () -> onCurrent(this::deadlineOnOwner));
    }

    /**
     * The batch's deadline verdict, its only expiry: it runs on the owner after the input already received is applied
     * and the events it produced. A batch that a commit would accept now is committed through the
     * commit path; any other rolls back, its unfinished attempts ending as {@link Attempt.Disposition#DEADLINE}.
     */
    private void deadlineOnOwner() {
        if (terminal != null) return;
        ACCESS.driver(session).core().setNow(ACCESS.driver(session).now());
        if (recovery != null) {
            // A recovery alternative commits on its confirmation, as its report would (RecoveryBatch.confirmed):
            // a member the session holds complete and still needed is that confirmation; alternatives still
            // pending expire on their own verdicts.
            var capacity = ACCESS.capacity(session);
            for (int i = 0; i < attempts.length; i++) {
                var id = members[i] == null ? null : members[i].id();
                var current = capacity.members().stream().filter(m -> m.id().equals(id)).findFirst().orElse(null);
                var outcome = attempts[i] == null ? null : attempts[i].result();
                if (current != null && current.complete() && (outcome == null || outcome.disposition() == Attempt.Disposition.CONFIRMED)
                        && SessionControl.intersects(need(capacity), current.covered())) {
                    recovery.confirmed(this);
                    return;
                }
            }
            terminateOnOwner(Status.EXPIRED, null);
            return;
        }
        try {
            commitOnOwner(fence == null ? draining -> true : draining -> fence.evidenceValid(ACCESS.capacity(session)), true);
        } catch (io.zmux.internal.core.CoreException notCommittable) {
            // A drain the session refuses leaves the batch uncommittable: the verdict rolls it back.
        }
        if (terminal == null) terminateOnOwner(Status.EXPIRED, null);
    }

    record ControlledChange(Transaction change, SessionControl.Blocking blocked) {
        /** Whether no change was admitted; {@code blocked} says why. */
        boolean refused() { return change == null; }
    }

    /** A later member of a controlled batch was refused its grant; {@code blocked} is the grant's first failing gate. */
    static final class MemberRefused extends IOException {
        @java.io.Serial
        private static final long serialVersionUID = 1L;
        final SessionControl.Blocking blocked;

        MemberRefused(SessionControl.Blocking blocked) {
            super("batch member refused: " + blocked);
            this.blocked = blocked;
        }
    }

    static ControlledChange begin(ZmuxSession session, ChangeRequest request, SessionController.Owner owner,
                                  Candidate candidate, boolean recovery,
                                  CarrierCache.HostGates host, SessionControl.Fence fence,
                                  SessionControl.RecoveryBatch race) throws IOException {
        Objects.requireNonNull(request);
        long operationDeadline = owner == null ? Time.add(ACCESS.driver(session).now(), Time.nanos(request.timeout())) : Time.NEVER;
        int count = 0, mask = 0;
        for (MemberSpec member : request.add()) {
            count = Math.addExact(count, member.attachments().size());
            mask |= directions(member.directions());
        }
        int attachments = count;
        int directions = mask;
        io.zmux.internal.loop.Operation.Step reserve = op -> {
            if (ACCESS.driver(session).core().error() != null) return CoreException.session(ACCESS.driver(session).core().error());
            for (MemberSpec member : request.add()) {
                for (AttachmentSpec attachment : member.attachments()) {
                    if (attachment.options().hold()) ACCESS.driver(session).core().requirePipeHold();
                }
            }
            var snapshot = ACCESS.capacity(session);
            if (owner != null) {
                try { owner.enqueue(); }
                catch (SessionController.QueueFullException full) {
                    return new ControlledChange(null, SessionControl.Blocking.QUEUE_FULL);
                } catch (IllegalStateException closed) {
                    return new ControlledChange(null, SessionControl.Blocking.OWNER_CLOSED);
                }
            }
            if (snapshot.policyRevision() != request.policyRevision()) {
                return new CapacityChangeException(CapacityChangeException.Reason.STALE_POLICY);
            }
            long now = ACCESS.driver(session).now();
            long deadline = owner == null ? operationDeadline : Time.add(now, Time.nanos(request.timeout()));
            if (race != null) deadline = race.bound(deadline);
            if (owner != null && attachments != 0) deadline = ACCESS.driver(session).core().boundAttemptDeadline(deadline);
            if (now >= deadline || deadline == Time.NEVER) {
                return new CapacityChangeException(CapacityChangeException.Reason.EXPIRED);
            }
            if (request.drain().stream().anyMatch(id -> snapshot.members().stream().noneMatch(member -> member.id().equals(id)))) {
                return new CapacityChangeException(CapacityChangeException.Reason.UNKNOWN_MEMBER);
            }
            // The plan may predate a claim that keeps the member, its return to the host or a change of the host.
            if (fence != null && !fence.mayDrain(snapshot, request.drain())) {
                return new CapacityChangeException(CapacityChangeException.Reason.UNKNOWN_MEMBER);
            }
            // A member another transaction already drains is occupied capacity.
            if (!ACCESS.driver(session).core().drainClaimAvailable(request.drain())) {
                return new CapacityChangeException(CapacityChangeException.Reason.BLOCKED_CAPACITY);
            }
            var granted = new SessionController.Admission[1];
            java.util.function.BooleanSupplier grant = owner == null || candidate == null ? null : () -> {
                if (!ACCESS.driver(session).core().sessionPolicy().allows(candidate.id(), directions)) {
                    granted[0] = new SessionController.Admission(null, SessionControl.Blocking.UNAUTHORIZED);
                } else if (attachments > snapshot.effectiveCarrierLimit() - snapshot.localCarriers()) {
                    granted[0] = new SessionController.Admission(null, SessionControl.Blocking.BLOCKED_CAPACITY);
                } else {
                    granted[0] = owner.acquire(candidate, recovery, Seq.first(request.add()).attachments().size(), false, host,
                            recovery ? ACCESS.driver(session).core().recoveryCutoff(Time.nanos(request.timeout())) : Time.NEVER);
                }
                // The successful grant passes its lease to the capacity change below.
                return !granted[0].refused();
            };
            Joins.JoinReservation reservation = attachments == 0 ? null
                    : ACCESS.driver(session).core().reserveJoins(attachments, request.drain(), directions, grant);
            var admitted = granted[0];
            if (attachments != 0 && reservation == null) {
                if (admitted != null) {
                    var blocked = Objects.requireNonNull(admitted.blocked());
                    if (owner != null && (blocked == SessionControl.Blocking.BLOCKED_CAPACITY || blocked == SessionControl.Blocking.UNAUTHORIZED)) owner.blocked();
                    return new ControlledChange(null, blocked);
                }
                return new CapacityChangeException(CapacityChangeException.Reason.BLOCKED_CAPACITY);
            }
            var lease = admitted == null ? null : admitted.lease();
            try {
                var drain = request.drain().isEmpty() ? null : ACCESS.driver(session).core().claimDrain(request.drain());
                return new ControlledChange(new Transaction(session, request, owner, lease, reservation, drain, deadline, fence, race),
                        SessionControl.Blocking.NONE);
            } catch (RuntimeException | Error failure) {
                if (reservation != null) ACCESS.driver(session).core().releaseJoins(reservation);
                if (lease != null) lease.close();
                throw failure;
            }
        };
        return (ControlledChange) (fence == null ? ACCESS.run(session, reserve) : fence.submit(reserve,
                new ControlledChange(null, SessionControl.Blocking.NONE)));
    }

    /** Starts an opener for one previously unclaimed index. */
    @Override public Opening startMember(int index, CarrierOpener opener) throws IOException {
        return startMember(index, opener, null);
    }

    SessionController.Lease controllerLease() { return controllerLeases[0]; }

    Opening startControllerMember(int index, CarrierOpener opener, Directions need, Attempt.Cause cause) throws IOException {
        return startControllerMember(index, opener, need, cause, null, () -> 0);
    }

    Opening startControllerMember(int index, CarrierOpener opener, Directions need, Attempt.Cause cause,
                                  Candidate candidate, CarrierCache.HostGates host) throws IOException {
        return startMember(index, opener, new ControllerAttempt(need, cause, candidate, host));
    }

    private Opening startMember(int index, CarrierOpener opener, ControllerAttempt controlled) throws IOException {
        Objects.requireNonNull(opener);
        return (Opening) submit(op -> {
            // Before the member starts the awaited event cannot have happened: refusing at the deadline is allowed.
            if (terminal != null || expired()) return new CapacityChangeException(CapacityChangeException.Reason.EXPIRED);
            if (attempts[index] != null) return new IllegalStateException("member index already claimed");
            if (ACCESS.driver(session).core().sessionPolicy().revision() != request.policyRevision()) {
                return new CapacityChangeException(CapacityChangeException.Reason.STALE_POLICY);
            }
            var spec = request.add().get(index);
            if (controlled == null || index == 0) {
                return launchMember(index, spec, opener, controlled, controllerLeases[index]);
            }
            try {
                controllerOwner.enqueue();
            } catch (SessionController.QueueFullException full) {
                return new MemberRefused(SessionControl.Blocking.QUEUE_FULL);
            } catch (IllegalStateException closed) {
                return new MemberRefused(SessionControl.Blocking.OWNER_CLOSED);
            }
            var admission = controllerOwner.acquire(controlled.candidate(), false, spec.attachments().size(),
                    false, controlled.host(), Time.NEVER);
            var lease = admission.lease();
            if (lease == null) return new MemberRefused(admission.blocked());
            try {
                return launchMember(index, spec, opener, controlled, lease);
            } catch (CoreException | RuntimeException | Error failure) {
                lease.close();
                throw failure;
            }
        }, new CapacityChangeException(CapacityChangeException.Reason.EXPIRED));
    }

    private Opening launchMember(int index, MemberSpec spec, CarrierOpener opener, ControllerAttempt controlled,
                                 SessionController.Lease lease) throws CoreException {
        var member = ACCESS.driver(session).core().newMember(spec.candidate(), directions(spec.directions()), spec.attachments().size());
        member.pending(true);
        if (lease != null) member.attribute(ACCESS.identity(lease.key(),
                spec.attachments().stream().map(AttachmentSpec::directions).collect(Lists.toList())));
        var need = controlled == null || controlled.need() == null ? spec.directions() : controlled.need();
        var cause = controlled == null ? Attempt.Cause.MANUAL : controlled.cause();
        var attempt = new Opening(spec.candidate(), need, cause, member.id(), ACCESS.driver(session).clockDomain(),
                fence == null ? 0 : fence.generation(), batch, ACCESS.driver(session)::publishCompletion,
                () -> ACCESS.driver(session).post(() -> onCurrent(() -> cancelAttemptOnOwner(index))), ACCESS.binding(session).cancellationNotifier);
        attempt.expectReplies(spec.attachments().size());
        // The worker submits its start back to this owner. Publish the slot only once launch succeeds.
        ZmuxThreads.start("zmux-capacity-attempt", () -> execute(attempt, member, spec, opener, controlled, lease));
        controllerLeases[index] = lease;
        members[index] = member;
        attempts[index] = attempt;
        return attempt;
    }

    private Object submit(io.zmux.internal.loop.Operation.Step step, Object stale) throws IOException {
        return fence == null ? ACCESS.run(session, step) : fence.submit(step, stale);
    }

    private void onCurrent(Runnable action) {
        if (fence == null) action.run();
        else fence.commit(action);
    }

    private void cancelAttemptOnOwner(int index) {
        if (terminal != null) return;
        ACCESS.driver(session).core().setNow(ACCESS.driver(session).now());
        finishOnOwner(attempts[index], members[index], Attempt.Disposition.CANCELLED, null);
    }

    /** The attempt of the change's first member, or null before it starts. */
    Opening attempt() { return attempts[0]; }

    /** The drain this change holds until it ends, or null. */
    SessionCapacity.DrainClaim drainClaim() { return drain; }

    boolean owns(MemberId member) {
        return members[0] != null && members[0].id().equals(member);
    }

    Directions supplies() { return Seq.first(request.add()).directions(); }

    private Directions need(CapacitySnapshot capacity) {
        return recovery == null ? SessionControl.missing(capacity) : recovery.need(capacity);
    }

    private void execute(Opening attempt, SessionCapacity.Member member, MemberSpec spec, CarrierOpener opener,
                         ControllerAttempt controlled, SessionController.Lease lease) {
        var opened = new ArrayList<PipeIo>();
        var joins = new ArrayList<SessionRuntime.JoinAttempt>();
        var lifetime = new Cancellation();
        var disposition = Attempt.Disposition.HOOK_FAILED;
        // The attempt owns setup; it closes after the cleanup below, as before.
        try (var setup = attempt.setup()) {
            try {
                CarrierOpener.Opened result;
                try {
                    if (lease != null) ACCESS.binding(session).beforeStart.run();
                    // A refused start already ended the attempt on the owner, with the refusal's own reason.
                    if (!startOpener(attempt, member, spec, controlled, lease)) {
                        ACCESS.binding(session).afterStartRefused.run();
                        return;
                    }
                    if (attempt.result() != null) return;
                    if (lease != null) lease.openerStarted();
                    result = Objects.requireNonNull(opener.open(new OpenRequest(setup, attempt.id(),
                            CarrierOpener.Stage.JOIN, attempt.snapshot().need(), spec.attachments(), request.credential(),
                            Duration.ofNanos(Math.max(0, Time.sub(ownerDeadline, ACCESS.driver(session).now()))), lifetime,
                            attempt.cause())));
                } finally {
                    if (lease != null) lease.hostReturned();
                }
                opened.addAll(result.carriers());
                if (result.failure() != null) {
                    // Recorded before the hand-off, so that a deadline verdict running before the report keeps it.
                    attempt.openerReturned(Attempt.Disposition.DIAL_FAILED, result.failure(), ACCESS.driver(session).now());
                    ACCESS.binding(session).afterOpenerReturned.run();
                    finish(attempt, member, Attempt.Disposition.DIAL_FAILED, result.failure());
                    return;
                }
                if (opened.size() != spec.attachments().size()
                        || opened.stream().anyMatch(io -> io.reader() == null || io.writer() == null)) {
                    throw new IllegalArgumentException("carrier layout differs from requested Join layout");
                }
                disposition = Attempt.Disposition.CONFIRMATION_FAILED;
                boolean handedOver = setup.within(() -> {
                    synchronized (joins) {
                        for (var join : joins) ACCESS.driver(session).cancelJoinSetup(join, new JoinTimeoutException());
                    }
                }, registered -> {
                    var joinOptions = spec.attachments().stream().map(ACCESS::options).collect(Lists.toList());
                    var admit = controlled == null ? null : controllerAdmission(controlled, attempt);
                    synchronized (joins) {
                        if (attempt.result() != null) return false;
                        for (int i = 0; i < opened.size(); i++) {
                            var io = opened.set(i, null);
                            var options = joinOptions.get(i);
                            joins.add(ACCESS.driver(session).addPipe(io, ACCESS.join(options), reservation, member, admit, replyProof(attempt, lease)));
                        }
                    }
                    attempt.handoff(joins, ACCESS.driver(session));
                    for (int i = 0; i < joins.size(); i++) {
                        var options = joinOptions.get(i);
                        // The owner deadline cancels these waits in the session's clock domain.
                        ACCESS.joinCarrier(session, joins.get(i), options, Time.NEVER);
                    }
                    return true;
                });
                if (!handedOver) return;
                ACCESS.binding(session).beforeConfirmedReport.run();
                finish(attempt, member, Attempt.Disposition.CONFIRMED, null);
            } catch (IOException | RuntimeException | Error failure) {
                if (failure instanceof JoinRefusedException || failure instanceof PipeRefusedException
                        || failure instanceof io.zmux.MemoryBudgetException) disposition = Attempt.Disposition.JOIN_REFUSED;
                if (failure instanceof SessionRuntime.ObsoleteJoin) disposition = Attempt.Disposition.NO_LONGER_NEEDED;
                if (failure instanceof SessionClosedException) disposition = Attempt.Disposition.SESSION_CLOSED;
                for (var join : joins) ACCESS.driver(session).cancelJoinSetup(join, failure);
                finish(attempt, member, disposition, failure);
            } finally {
                Throwable failure = new java.util.concurrent.CancellationException("carrier was not handed off");
                var discarded = opened.stream().filter(Objects::nonNull).map(io -> Bootstrap.discard(io, failure)).collect(Lists.toList());
                var released = CompletableFuture.allOf(discarded.toArray(new CompletableFuture<?>[0]));
                attempt.releaseAfter(joins, released, lifetime, ACCESS.driver(session));
                if (lease != null) {
                    joins.forEach(join -> join.released().whenComplete((ignored, error) -> lease.cleanup.releaseOne()));
                    int unused = spec.attachments().size() - joins.size();
                    if (discarded.size() > unused) {
                        released.whenComplete((unusedResult, error) -> {
                            for (int i = 0; i < unused; i++) lease.cleanup.releaseOne();
                        });
                    } else {
                        discarded.forEach(carrier -> carrier.whenComplete((unusedResult, error) -> lease.cleanup.releaseOne()));
                        for (int i = discarded.size(); i < unused; i++) lease.cleanup.releaseOne();
                    }
                }
            }
        }
    }

    /**
     * The last verified Reply of an attempt is its handshake observation for the cache. A cancelled attempt with cache
     * evidence still reads its carrier's Reply for it; the attempt keeps its outcome.
     */
    private static SessionRuntime.ReplyProof replyProof(Opening attempt, SessionController.Lease lease) {
        return new SessionRuntime.ReplyProof() {
            @Override public void verified(long at) {
                if (attempt.verifiedReply() && lease != null) lease.report(CarrierCache.Outcome.USABLE, at);
            }

            @Override public boolean cancelled() {
                var result = attempt.result();
                return lease != null && result != null && result.disposition() == Attempt.Disposition.CANCELLED;
            }
        };
    }

    /**
     * Starts the opener on the owner, or refuses the start and ends the attempt in the same owner turn: the refusal is
     * applied before any later deadline verdict, so it keeps its own reason (a dial-after keeps its retry time) however
     * late the worker resumes.
     */
    private boolean startOpener(Opening attempt, SessionCapacity.Member member, MemberSpec spec,
                                ControllerAttempt controlled, SessionController.Lease lease) throws IOException {
        return (boolean) submit(op -> {
            if (terminal != null) return refuse(attempt, member, spec, lease, terminal == Status.EXPIRED
                    ? CarrierCache.Suppression.DEADLINE : CarrierCache.Suppression.STALE);
            var capacity = ACCESS.capacity(session);
            // The opener-entry gates in their fixed order: binding above, then authorization, topology,
            // the key's timed gates with the session's Join refusal backoff after the peer retry, the host's
            // dial-after, the in-flight token and last the deadline. Before a start the awaited event cannot have
            // happened, so this check may refuse at the deadline.
            if (capacity.policyRevision() != request.policyRevision()
                    || !SessionController.includes(capacity.topology().getOrDefault(spec.candidate(), Directions.BOTH),
                            spec.directions())) return refuse(attempt, member, spec, lease, CarrierCache.Suppression.UNAUTHORIZED);
            if (controlled != null) {
                if (controlled.need() != null && !SessionControl.intersects(controlled.need(), need(capacity)))
                    return refuse(attempt, member, spec, lease, CarrierCache.Suppression.COVERAGE);
            }
            boolean refusal = ACCESS.driver(session).core().joinBackedOff();
            ACCESS.binding(session).beforeEntryDeadline.run();
            boolean expired = expired();
            if (lease == null && (refusal || expired)) {
                // A manual start has no key to record the refusal on.
                endRefused(attempt, member, spec, null, expired && !refusal ? CarrierCache.Suppression.DEADLINE
                        : CarrierCache.Suppression.REFUSAL_BACKOFF);
                return false;
            }
            var blocked = new CarrierCache.Suppression[1];
            boolean started = attempt.beginOpener(() -> lease == null || (blocked[0] = lease.start(refusal, expired)) == null,
                    () -> suppress(lease, CarrierCache.Suppression.STALE), ACCESS.binding(session)::nextCapacityAttempt);
            if (started) {
                if (fence != null) ACCESS.driver(session).controlEvent(new SessionEvent.AttemptStarted(fence.generation(),
                        fence.revision(), batch, attempt.snapshot(), attempt.openerStartedAt()));
                attempt.started();
            } else {
                endRefused(attempt, member, spec, lease, blocked[0]);
            }
            return started;
        }, false);
    }

    /** Records a refused start and ends the attempt with it; on the owner. */
    private boolean refuse(Opening attempt, SessionCapacity.Member member, MemberSpec spec,
                           SessionController.Lease lease, CarrierCache.Suppression reason) {
        suppress(lease, reason);
        endRefused(attempt, member, spec, lease, reason);
        return false;
    }

    /**
     * Ends a refused start on the owner. Its reason is what the owner decided now: a host dial-after with its retry
     * time, the deadline only when the verdict ran or the pre-start check refused at it, otherwise no longer needed.
     */
    private void endRefused(Opening attempt, SessionCapacity.Member member, MemberSpec spec,
                            SessionController.Lease lease, CarrierCache.Suppression reason) {
        long after = lease == null ? 0 : lease.blockedUntil();
        if (after != 0) {
            applyEnding(attempt, member, Attempt.Disposition.DIAL_AFTER, new DialAfterException(spec.candidate(), after));
        } else {
            applyEnding(attempt, member, reason == CarrierCache.Suppression.DEADLINE
                    ? Attempt.Disposition.DEADLINE : Attempt.Disposition.NO_LONGER_NEEDED, null);
        }
    }

    private static boolean suppress(SessionController.Lease lease, CarrierCache.Suppression reason) {
        if (lease != null) lease.suppress(reason);
        return false;
    }

    private java.util.function.BooleanSupplier controllerAdmission(ControllerAttempt controlled, Opening attempt) {
        // All calls are on the owner. Check demand before the first half of a split member.
        return new java.util.function.BooleanSupplier() {
            private boolean admitted;

            @Override public boolean getAsBoolean() {
                // Admission runs before the Join is sent, while the awaited event is still false: it may
                // refuse at the deadline.
                if (attempt.result() != null || expired() || (fence != null && !fence.current())
                        || ACCESS.driver(session).core().sessionPolicy().revision() != request.policyRevision()) return false;
                if (!admitted) admitted = controlled.need() == null
                        || SessionControl.intersects(controlled.need(), need(ACCESS.capacity(session)));
                return admitted;
            }
        };
    }

    private void finish(Opening attempt, SessionCapacity.Member member,
                        Attempt.Disposition disposition, Throwable error) {
        ACCESS.driver(session).post(() -> onCurrent(() -> applyEnding(attempt, member, disposition, error)));
    }

    /** Applies an attempt's ending on the owner; after the deadline verdict it changes nothing but a committed batch. */
    private void applyEnding(Opening attempt, SessionCapacity.Member member,
                             Attempt.Disposition disposition, Throwable error) {
        // The deadline verdict may have committed the member the session confirmed before this report: it settles.
        if (terminal == Status.COMMITTED) {
            ACCESS.driver(session).core().setNow(ACCESS.driver(session).now());
            finishOnOwner(attempt, member, disposition, error);
            return;
        }
        if (terminal != null) return;
        ACCESS.driver(session).core().setNow(ACCESS.driver(session).now());
        if (fence != null && ACCESS.driver(session).core().sessionPolicy().revision() != request.policyRevision()) {
            terminateOnOwner(Status.STALE_POLICY, null);
            return;
        }
        if (recovery != null && disposition == Attempt.Disposition.CONFIRMED) {
            var capacity = ACCESS.capacity(session);
            var current = capacity.members().stream().filter(m -> m.id().equals(member.id())).findFirst().orElse(null);
            if (current == null || !current.complete() || !SessionControl.intersects(need(capacity), current.covered())) {
                terminateOnOwner(Status.CANCELLED, Attempt.Disposition.NO_LONGER_NEEDED);
                return;
            }
            if (finishOnOwner(attempt, member, disposition, error)) recovery.confirmed(this);
        } else if (finishOnOwner(attempt, member, disposition, error) && fence != null
                && disposition != Attempt.Disposition.CONFIRMED) {
            terminateOnOwner(Status.ATTEMPT_FAILED, null);
        }
    }

    private boolean finishOnOwner(Opening attempt, SessionCapacity.Member member,
                                  Attempt.Disposition disposition, Throwable error) {
        var settled = attempt.finish(disposition, error, ACCESS.driver(session).core().now());
        if (settled == null) return false;
        // The attempt keeps an ending its opener recorded first: what it settled as is its result.
        var result = settled.result();
        disposition = result.disposition();
        long finishedAt = settled.at();
        if (disposition != Attempt.Disposition.CONFIRMED) ACCESS.driver(session).core().rollbackMember(member.id());
        if (fence != null) {
            ACCESS.driver(session).controlEvent(new SessionEvent.AttemptEnded(fence.generation(), fence.revision(),
                    batch, result, finishedAt));
        }
        var lease = controllerLeases[java.util.Arrays.asList(attempts).indexOf(attempt)];
        if (lease != null) {
            if (fence != null && disposition != Attempt.Disposition.CONFIRMED) fence.demand();
            var control = ACCESS.binding(session).control.get();
            var outage = control == null ? null : control.outageForAttempt();
            lease.settle(result, attempt.hasVerifiedReplies(), member.faultReported(), finishedAt,
                    outage == null ? null : outage.forAttempt());
            if (disposition == Attempt.Disposition.CONFIRMED && outage != null) outage.connected();
            if (disposition == Attempt.Disposition.CONFIRMED) lease.cleanup.close();
        }
        attempt.publishResult();
        return true;
    }

    /** Commits the drain after one owner turn has checked policy, confirmation, stability and coverage. */
    @Override public Result commit() throws IOException { return commit(draining -> true); }

    /** The controller's commit: its drain admission is the target's retirement evidence. */
    Result commitControlled() throws IOException {
        return commit(draining -> fence.evidenceValid(ACCESS.capacity(session)));
    }

    /**
     * Commits whenever the batch is committable, whatever the clock: only the deadline verdict expires it, and after
     * the verdict this returns the verdict's result.
     */
    Result commit(java.util.function.Predicate<Set<MemberId>> evidenceValid) throws IOException {
        return (Result) submit(op -> commitOnOwner(evidenceValid, false), null);
    }

    /**
     * One commit turn on the owner. At the deadline verdict a batch that would only wait or be rejected is left to the
     * verdict, which rolls it back as expired.
     */
    private Result commitOnOwner(java.util.function.Predicate<Set<MemberId>> evidenceValid, boolean verdict)
            throws io.zmux.internal.core.CoreException {
            var snapshot = ACCESS.capacity(session);
            if (terminal != null) return new Result(terminal, snapshot, terminal == Status.COMMITTED ? drained : Set.of());
            if (snapshot.policyRevision() != request.policyRevision()) return rejected(Status.STALE_POLICY, snapshot, verdict);
            if (snapshot.epoch() < request.minEpoch()) return new Result(Status.WAITING_EPOCH, snapshot, Set.of());
            boolean pending = false;
            // A drained member that left the session meanwhile is already retired: the batch's goal for it is met,
            // and rejecting would roll back the replacement that covers its slot.
            var draining = new java.util.LinkedHashSet<MemberId>();
            for (var id : request.drain()) {
                if (snapshot.members().stream().anyMatch(member -> member.id().equals(id))) draining.add(id);
            }
            boolean drains = !draining.isEmpty();
            boolean settled = true;
            for (int i = 0; i < attempts.length; i++) {
                var attempt = attempts[i];
                var outcome = attempt == null ? null : attempt.result();
                var id = members[i] == null ? null : members[i].id();
                var current = id == null ? null : snapshot.members().stream().filter(m -> m.id().equals(id)).findFirst().orElse(null);
                if (outcome == null) {
                    // A member the session already holds complete is confirmed; its worker's report follows.
                    if (current == null || !current.complete()) {
                        pending = true;
                        continue;
                    }
                } else {
                    if (outcome.disposition() != Attempt.Disposition.CONFIRMED) return rejected(Status.ATTEMPT_FAILED, snapshot, verdict);
                    if (current == null || !ACCESS.driver(session).core().pipeGroup(outcome.pipes().stream().mapToLong(PipeId::value).toArray()).alive())
                        return rejected(Status.ATTEMPT_FAILED, snapshot, verdict);
                }
                if (drains && (!current.complete() || current.stable() != current.expected())) {
                    settled = false;
                    for (var pipe : current.pipes()) ACCESS.driver(session).core().observeStability(pipe.value());
                }
            }
            if (pending) return new Result(Status.WAITING_CONFIRMATION, snapshot, Set.of());
            if (drains && !evidenceValid.test(draining)) {
                if (SessionControl.missing(snapshot) == Directions.NONE) {
                    return new Result(Status.STALE_DECISION, snapshot, Set.of());
                }
                return rejected(Status.STALE_DECISION, snapshot, verdict);
            }
            if (!settled) return new Result(Status.WAITING_STABILITY, snapshot, Set.of());
            if (drains) {
                var cleanup = new Retirement(controllerOwner);
                boolean committed = false;
                try {
                    committed = ACCESS.driver(session).core().drainMembers(draining, request.minEpoch(), request.policyRevision(),
                            controllerOwner == null ? null : cleanup::reserve);
                    if (!committed) return new Result(cleanup.blocked, snapshot, Set.of());
                } finally {
                    cleanup.complete(committed);
                }
            }
            drained = Set.copyOf(draining);
            terminateOnOwner(Status.COMMITTED, null);
            return new Result(Status.COMMITTED, ACCESS.capacity(session), drained);
    }

    /** Rejects the batch; at the deadline verdict the rejection is the expiry. */
    private Result rejected(Status status, CapacitySnapshot snapshot, boolean verdict) {
        if (verdict) status = Status.EXPIRED;
        terminateOnOwner(status, null);
        return new Result(status, snapshot, Set.of());
    }

    private final class Retirement {
        private final SessionController.Owner owner;
        private Status blocked = Status.BLOCKED_COVERAGE;
        private List<PipeId> retiring;
        private SessionController.Cleanup cleanup;

        Retirement(SessionController.Owner owner) { this.owner = owner; }

        boolean reserve(List<PipeId> pipes) {
            if (pipes.isEmpty()) {
                owner.withdraw();
                return true;
            }
            var admission = owner.acquire(null, false, pipes.size(), false, () -> 0, Time.NEVER);
            if (admission.refused()) {
                blocked = admission.blocked() == SessionControl.Blocking.QUEUE_FULL ? Status.QUEUE_FULL : Status.BLOCKED_CLEANUP;
                return false;
            }
            retiring = pipes;
            // The admission transfers its cleanup, which stays reserved until the retiring pipes finish closing or
            // the change is rolled back.
            cleanup = admission.cleanup();
            return true;
        }

        void complete(boolean committed) {
            if (cleanup == null) return;
            if (committed) {
                retiring.forEach(pipe -> ACCESS.pipe(session, pipe.value()).closed()
                        .whenComplete((ignored, error) -> cleanup.releaseOne()));
            } else cleanup.close();
        }
    }

    /** Completes when the change can no longer take new work. */
    @Override public CompletableFuture<Void> done() { return Futures.copy(done); }

    SessionControl.Fence controllerFence() { return fence; }
    boolean terminated() { return terminal != null; }

    /** The owner may renew the evidence of a fully confirmed replacement without restarting Settle. */
    boolean renewReplacement(SessionControl.Fence next, Set<MemberId> explicitMembers) {
        if (terminal != null || recovery != null || request.drain().isEmpty() || !explicitMembers.containsAll(request.drain())
                || attempts.length == 0 || request.policyRevision() != ACCESS.driver(session).core().sessionPolicy().revision()
                || SessionControl.missing(ACCESS.capacity(session)) != Directions.NONE) return false;
        for (var attempt : attempts) {
            var outcome = attempt == null ? null : attempt.result();
            if (outcome == null || outcome.disposition() != Attempt.Disposition.CONFIRMED
                    || !ACCESS.driver(session).core().pipeGroup(outcome.pipes().stream().mapToLong(PipeId::value).toArray()).alive()) return false;
        }
        fence = next;
        return true;
    }

    @Override public void cancel() { terminate(Status.CANCELLED, null); }

    void cancelUnneeded() { terminate(Status.CANCELLED, Attempt.Disposition.NO_LONGER_NEEDED); }

    @Override public void close() { cancel(); }

    private void terminate(Status status, Attempt.Disposition disposition) {
        // Commands preserve order with a subsequent reservation on this session.
        ACCESS.driver(session).post(() -> onCurrent(() -> terminateOnOwner(status, disposition)));
    }

    void terminateOnOwner(Status status, Attempt.Disposition cancelledAs) {
        if (terminal != null) return;
        ACCESS.driver(session).core().setNow(ACCESS.driver(session).now());
        terminal = status;
        if (fence != null) fence.untrack(this);
        if (recovery != null) recovery.remove(this, status);
        removeCloseObserver.run();
        removeSuspensionObserver.run();
        removeDeadline.run();
        if (reservation != null) ACCESS.driver(session).core().releaseJoins(reservation);
        if (drain != null) ACCESS.driver(session).core().releaseDrain(drain);
        for (int i = 0; i < attempts.length; i++) {
            if (controllerLeases[i] != null && attempts[i] == null) controllerLeases[i].close();
        }
        if (status != Status.COMMITTED) {
            Attempt.Disposition disposition = switch (status) {
                case EXPIRED -> Attempt.Disposition.DEADLINE;
                case SESSION_CLOSED -> Attempt.Disposition.SESSION_CLOSED;
                case STALE_TARGET, STALE_POLICY, STALE_DECISION, ATTEMPT_FAILED -> Attempt.Disposition.NO_LONGER_NEEDED;
                default -> cancelledAs == null ? Attempt.Disposition.CANCELLED : cancelledAs;
            };
            for (int i = 0; i < attempts.length; i++) {
                var attempt = attempts[i];
                if (attempt == null) continue;
                if (finishOnOwner(attempt, members[i], disposition, null)) continue;
                var result = attempt.result();
                if (result != null && result.disposition() == Attempt.Disposition.CONFIRMED) {
                    ACCESS.driver(session).core().rollbackMember(members[i].id());
                }
            }
            if (fence != null && recovery == null) ACCESS.driver(session).controlEvent(new SessionEvent.BatchRolledBack(
                    fence.generation(), fence.revision(), batch, ACCESS.driver(session).core().now(), status));
        } else if (fence != null && !request.drain().isEmpty()) {
            ACCESS.driver(session).controlEvent(new SessionEvent.DrainCommitted(fence.generation(), fence.revision(),
                    batch, ACCESS.driver(session).core().now(), drained));
        }
        for (var member : members) if (member != null) member.pending(false);
        if (fence == null) ACCESS.driver(session).core().hostChangeEnded();
        ACCESS.driver(session).publishCompletion(() -> done.complete(null));
    }

    /**
     * The clock against the owner deadline, only for checks made while the awaited event is still false (before a
     * start, before a Join is sent). Whether the batch or an attempt ended by its deadline is the verdict's record
     * ({@link Status#EXPIRED}), never this reading.
     */
    private boolean expired() { return ACCESS.driver(session).now() >= ownerDeadline; }

    private static int directions(Directions directions) {
        return (directions.sends() ? Action.DIR_OUT : 0) | (directions.receives() ? Action.DIR_IN : 0);
    }
}
