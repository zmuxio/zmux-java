package io.zmux.internal.core;

import io.zmux.DrainOutcome;

import java.nio.ByteBuffer;

import io.zmux.internal.core.CoreException.DatagramDrop;
import io.zmux.DatagramSendOptions;
import io.zmux.internal.buffer.CarrierCharge;

import io.zmux.internal.memory.SharedMemory;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveSpans;

import io.zmux.internal.core.CoreConfig.Role;
import io.zmux.internal.core.Lifecycle.CloseFrame;
import io.zmux.internal.util.Num;
import io.zmux.internal.wire.Gates;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;
import io.zmux.internal.wire.ChannelDatagram;
import io.zmux.internal.wire.FrameDecoder;
import java.util.List;
import java.util.OptionalLong;

/**
 * The sans-IO state of one zmux session. It is owned
 * by one thread, the session's event loop: nothing here is thread-safe, blocks,
 * performs I/O or calls application code. Inputs are records, carrier events,
 * API commands and timeouts; outputs are batches, events, carrier actions, wake-ups
 * and the next deadline.
 */
public final class Session {

    final CoreConfig cfg;
    private final SharedMemory listenerMemory;
    private CoreSessionPolicy sessionPolicy;
    private long authGeneration;
    private int localCarriers, authorizationExecutions;
    private final SessionCapacity capacity = new SessionCapacity(this);
    private io.zmux.shaping.ShapingLimits shapingLimits;
    private long now;
    final long start;
    /** The accounts of the send direction: own bytes from the session's start, a budget once shaping is enabled. */
    private Accounts accounts;
    private long earnedBeforeShaping;
    private volatile SessionState state = SessionState.ESTABLISHING;

    private Role role;
    /** The scheduling policy; starts from the configuration and changes with {@link #setPolicy}. */
    private CoreConfig.Policy policy;
    private boolean roleKnown;
    private TransportParams peer = new TransportParams();
    TransportParams peer() { return peer; }
    /** The peer's parameters were processed: input decodes under them. */
    private volatile boolean peerSeen;
    /** Both blocks are exchanged ({@link #establish}). */
    private volatile boolean established;
    /** Pipe 0's record with the local parameters was written, or the carrier's handshake carried them. */
    private boolean paramsWritten;
    private Long establishedAt;
    private volatile Features feat = Features.NONE;
    private Gates gates;

    final StreamTable streams;
    final StreamSend send;
    final StreamRecv recv;
    /** What the path layer sees of the streams. */
    final StreamsView streamsView;
    final StreamScheduler sched = new StreamScheduler();
    final Outbox outbox = new Outbox();
    /** The pipes by ID and in attachment order. */
    final PipeTable pipes = new PipeTable(outbox, this::carrierReplaced);
    final ControlQueue ctl = new ControlQueue(pipes::wakeWriters);
    final ConnFlow conn;
    final KeepAlive ka;
    /** Pipe acknowledgement and pacing; null without acknowledgement. */
    private AckEngine ack;
    private Pacer pacer;
    /** The resume grace deadline while SUSPENDED. */
    private long grace = Time.NEVER;
    private java.util.Set<java.util.function.LongConsumer> suspensionObservers;
    /** Why the session ends; set once, before anything fails with it. Read by any thread. */
    private volatile SessionError err;
    final Lifecycle life;
    final SessionStats stats = new SessionStats();
    final Datagrams dg;
    final PacketSend packets;
    final WaitList closedW = new WaitList();
    private final WaitList endingW = new WaitList();
    /** Close calls waiting for the carriers to take CONNECTION_CLOSE ({@link #closeHandedOff}). */
    private final WaitList handOffW = new WaitList();
    final WaitList estW = new WaitList();
    final WindowTuner tuner;
    /** The path layer: single pipe until multipath is negotiated. */
    private PathLayer path = singlePath();
    /** Quality events; null until a band or floor is set. */
    private QualityMonitor quality;
    private PeerQuality peerQuality;
    PeerQuality peerQuality() { return peerQuality; }
    QualityMonitor quality() { return quality; }
    private SessionState preSuspend = SessionState.ACTIVE;
    final Lanes lanes;
    final RecordReceiver rx;
    final Transmitter tx;
    private final ProtocolTimeline deadlines = new ProtocolTimeline(this::protocolDeadline);

    /** Creates a session; the bootstrap pipe is attached with {@link #attachBootstrap}. */
    public Session(CoreConfig cfg, long now) {
        this(ReceiveGrant.reserve(cfg), now);
    }

    /** Creates the session grant was reserved for, which takes the reservation over. */
    public Session(ReceiveGrant grant, long now) {
        var cfg = grant.config();
        var reservation = grant.take();
        listenerMemory = reservation == null ? null : cfg.budget();
        boolean multipath = cfg.local().has(TransportParams.MULTIPATH);
        try {
            this.cfg = cfg;
            sessionPolicy = cfg.sessionPolicy();
            this.policy = cfg.policy();
            this.joinPsk = cfg.psk();
            this.declared = cfg.declaredEndToEnd() || cfg.secureFirstPipe();
            this.shapingLimits = cfg.shapingLimits();
            this.now = now;
            this.start = now;
            dg = new Datagrams(cfg, stats, outbox, this::now, reservation);
            TransportParams l = cfg.local();
            var receiveStorage = new RecvBuffer.Storage(reservation);
            conn = new ConnFlow(l.initialMaxData, this::maxDataDue, reservation, multipath, pipes::wakeWriters);
            tuner = new WindowTuner(cfg, conn, new TunerPort());
            if (cfg.role() != Role.AUTO) {
                role = cfg.role();
                roleKnown = true;
            } else if (!l.has(TransportParams.ROLE)) {
                role = cfg.transportRole();
                roleKnown = true;
            }
            gates = new Gates(l.has(TransportParams.DATAGRAM) ? l.maxDatagramFrameSize : 0,
                    l.has(TransportParams.RESET_AT), false, false, false, false, false, false, false, false);
            ka = new KeepAlive(cfg, new KeepAlivePort(), outbox, now);
            life = new Lifecycle(Time.add(now, cfg.handshakeTimeout()),
                    () -> deadlines.changed(ProtocolTimeline.Reason.LIFE.bit()));
            StreamsPort sp = new StreamsPort();
            streamsView = sp;
            streams = new StreamTable(cfg, stats, outbox, life, dg, conn, sched, ctl, sp, grant.desiredBidi, grant.desiredUni);
            send = new StreamSend(stats, outbox, conn, sched, ctl, streams, sp);
            packets = new PacketSend(send, stats, outbox, this::now, dg);
            recv = new StreamRecv(cfg, stats, outbox, conn, tuner, ctl, streams, sp, receiveStorage, reservation);
            IoPort ioPort = new IoPort();
            lanes = new Lanes(cfg, pipes, outbox, ioPort);
            lanes.onDeadlineChanged(() -> deadlines.changed(ProtocolTimeline.Reason.LANE.bit()));
            rx = new RecordReceiver(cfg, stats, life, ioPort);
            tx = new Transmitter(cfg, stats, pipes, lanes, streams, send, recv, sched, ctl, conn, tuner, ka, life, dg, ioPort);
            dg.recordCap(tx::largestRecordCap);
            dg.channels(new ChannelsPort());
            // Shaping starts with a budget other than Lightweight, or with a shaper; its accounts see bytes from then on.
            if (!cfg.shapingBudget().equals(io.zmux.shaping.ShapingBudget.LIGHTWEIGHT)) shaping();
            if (cfg.shaper() != null) setShaper(cfg.shaper());
            refreshDeadlines();
        } catch (RuntimeException | Error failure) {
            if (reservation != null) reservation.close();
            throw failure;
        }
    }

    /** Advances the session clock for API calls; the driver calls it before every operation. */
    public void setNow(long t) {
        if (t > now) now = t;
        if (listenerMemory != null && !isClosing()) conn.memoryPressure(listenerMemory.pressure());
    }

    public long now() { return now; }

    private java.util.function.LongFunction<PathEvidence.Loss> carrierLoss = ignored -> null;

    public void carrierLoss(java.util.function.LongFunction<PathEvidence.Loss> source) { carrierLoss = source; }
    PathEvidence.Loss publishedLoss(long pipe) { return carrierLoss.apply(pipe); }

    private java.util.function.LongUnaryOperator sampleClock = java.util.function.LongUnaryOperator.identity();

    /** Sets how a carrier sample's time converts to the session clock; before the peer's parameters arrive. */
    public void sampleClock(java.util.function.LongUnaryOperator conversion) { sampleClock = conversion; }

    /** Publishes a host wake only after a denied receive commitment can be retried. */
    public void onReceiveRoom(Runnable ready) { conn.onRoom(ready); }

    private java.util.function.Consumer<Runnable> onOwner = Runnable::run;

    public void onMemoryCommand(java.util.function.Consumer<Runnable> onOwner) { this.onOwner = onOwner; }

    public void waitOpenMemory(boolean bidi, Waiter waiter) {
        streams.waitOpenMemory(bidi, waiter, () -> onOwner.accept(waiter::wake));
    }

    public void waitDatagram(Waiter waiter) {
        dg.waitSend(waiter, () -> onOwner.accept(waiter::wake));
    }

    public void receiveRoom() {
        if (isClosing()) return;
        streams.receiveRoom();
        dg.wakeSend();
        conn.backingRoom();
        conn.receiveCreditRoom();
    }
    public SessionState state() { return state; }
    /** The terminal error, null while open. */
    public SessionError error() { return err; }
    public Features features() { return feat; }
    public boolean initiator() { return role == Role.INITIATOR; }
    public boolean roleKnown() { return roleKnown; }
    /** The peer's parameters once established, else null. */
    public TransportParams peerParams() { return peerSeen ? peer : null; }
    public TransportParams localParams() { return cfg.local(); }
    /** Bootstrap transport direction, independent of negotiated protocol role. */
    public Role transportRole() { return cfg.transportRole(); }
    public CoreConfig config() { return cfg; }

    public java.util.Optional<io.zmux.MemberId> memberOf(io.zmux.PipeId id) {
        return established && state != SessionState.CLOSED ? pipes.memberOf(id) : java.util.Optional.empty();
    }

    public int effectiveCarrierLimit() {
        return CoreSessionPolicy.carrierLimit(sessionPolicy.limits(), cfg.sessionPolicy().limits().attachmentLimit());
    }

    public CoreSessionPolicy sessionPolicy() { return sessionPolicy; }

    public long authGeneration() { return authGeneration; }

    /** Returns a consistent snapshot of the current membership and resource owners. */
    public SessionCapacity.Snapshot capacity() {
        deadlines.changed(ProtocolTimeline.Reason.QUALITY.bit());
        return capacity.snapshot(localCarriers, authorizationExecutions);
    }

    public boolean validQualityInput(io.zmux.MemberId member, io.zmux.PipeId pipe, io.zmux.Direction direction,
                                     long generation, PathEvidence.Sample sample) {
        return capacity.validQualityInput(member, pipe, direction, generation, sample);
    }

    public long capacityRevision() { return capacity.observed(); }

    /** Checks attributions without a change: see {@code SessionCapacity.check}. */
    public SessionCapacity.Attributions checkAttributions(List<SessionCapacity.Attribution> attributions,
            java.util.Collection<SessionCapacity.DrainClaim> withdrawn, java.util.Collection<SessionCapacity.DrainClaim> own)
            throws io.zmux.PipeGoneException {
        return capacity.check(attributions, withdrawn, own);
    }

    /** Checks the return of a member to the host without a change; null without such a member. */
    public SessionCapacity.Return checkReturn(io.zmux.MemberId member, java.util.Collection<SessionCapacity.DrainClaim> own) {
        return capacity.checkReturn(member, own);
    }

    /** Applies a return checked in this owner turn. */
    public void returnMember(SessionCapacity.Return checked) { reattributed(capacity.giveBack(checked)); }

    /** Applies attributions checked in this owner turn. */
    public void attributeMembers(SessionCapacity.Attributions checked) {
        var attributed = capacity.attribute(checked);
        if (!attributed.isEmpty()) reattributed(attributed);
    }

    private void reattributed(List<Pipe> changed) {
        if (path instanceof PathSession mp) for (var pipe : changed) applyTopology(mp, pipe);
        capacity.changed();
    }

    public void checkCandidateIdentity(String candidate, SessionCapacity.CandidateIdentity identity) {
        for (var pipe : pipes.all()) {
            if (pipe.mp() == null || !pipe.mp().retired()) pipe.member().checkIdentity(candidate, identity);
        }
    }

    /** Registers an internal owner-loop observer of the recovery grace. */
    public Runnable watchSuspension(java.util.function.LongConsumer observer) {
        if (suspensionObservers == null) suspensionObservers = new java.util.LinkedHashSet<>();
        suspensionObservers.add(observer);
        return () -> suspensionObservers.remove(observer);
    }

    /**
     * The latest recovery start that still leaves a full attempt of {@code attemptTimeout} nanoseconds before an
     * active recovery grace expires, or {@link Time#NEVER}.
     */
    public long recoveryCutoff(long attemptTimeout) {
        return state == SessionState.SUSPENDED && grace != Time.NEVER ? Time.sub(grace, attemptTimeout) : Time.NEVER;
    }

    /** Bounds an attempt strictly before an active recovery grace deadline. */
    public long boundAttemptDeadline(long deadline) {
        return state == SessionState.SUSPENDED ? Math.min(deadline, Time.sub(grace, 1)) : deadline;
    }

    /** Tests the observed version and subscribes to a later capacity commit in the same owner turn. */
    public boolean waitCapacity(long observed, Waiter waiter) { return capacity.waitForChange(observed, waiter); }

    /** Withdraws a capacity observation. */
    public void cancelCapacityWait(Waiter waiter) { capacity.withdraw(waiter); }

    public boolean drainClaimAvailable(java.util.Set<io.zmux.MemberId> members) { return capacity.drainClaimAvailable(members); }

    /** Claims the selected members for a single prospective drain. */
    public SessionCapacity.DrainClaim claimDrain(java.util.Set<io.zmux.MemberId> members) throws CoreException {
        requireMultipath();
        return capacity.claimDrain(members);
    }

    public void releaseDrain(SessionCapacity.DrainClaim claim) { capacity.releaseDrain(claim); }

    /** See {@link SessionCapacity.HostChanges}. */
    public SessionCapacity.HostChanges hostChanges() { return capacity.hostChanges(); }
    public void hostChangeBegan() { capacity.hostChangeBegan(); }
    public void hostChangeEnded() { capacity.hostChangeEnded(); }

    /** Reports a capacity change the controller committed, such as a role flip, to the capacity watchers. */
    public void notifyCapacity() { capacity.changed(); }

    /** Applies a quota's settings to an attributed member; false without one. */
    public boolean setMemberPolicy(io.zmux.MemberId member, Tiers.PipeSettings preferences,
                                long sendLimit, long receiveLimit) throws CoreException {
        return capacity.setMemberPolicy(requireMultipath(), member, preferences, sendLimit, receiveLimit);
    }

    /** Fresh outgoing protocol evidence committed by the session owner. */
    @FunctionalInterface
    public interface PerformanceFeedback {
        void record(io.zmux.MemberId member, long at, long validUntil, java.time.Duration rtt, long rate);
    }

    private PerformanceFeedback performanceFeedback;
    public void performanceFeedback(PerformanceFeedback observer) { performanceFeedback = observer; }

    public void targetChanged(long generation, long revision, boolean initial, Long previous) {
        emit(Event.targetChanged(generation, revision, initial, previous));
    }

    public void memberFeedback(java.util.function.Consumer<SessionCapacity.MemberHealth> observer) {
        capacity.feedback(observer);
    }

    private void memberBytes(Pipe pipe, boolean sending, long bytes) {
        if (pipe.member().record(sending, bytes)) capacity.changed();
    }

    /** Validates a retirement batch, then passes the attachments starting a drain to the optional reservation callback. */
    public boolean drainMembers(java.util.Set<io.zmux.MemberId> members, long minimumEpoch, long policyRevision,
                                java.util.function.Predicate<List<io.zmux.PipeId>> beforeDrain) throws CoreException {
        PathSession path = requireMultipath();
        return policyRevision == sessionPolicy.revision() && capacity.drain(path, members, minimumEpoch, beforeDrain);
    }

    /** Cleans up a provisional member when doing so preserves currently confirmed service. */
    public boolean rollbackMember(io.zmux.MemberId member) {
        return path instanceof PathSession mp && !isClosing() && capacity.rollback(mp, member);
    }

    /** Reserves new physical connections. Already charged connections consume no new slots. */
    public boolean acquireCarriers(int count) {
        if (isClosing() || (count > 0 && count > effectiveCarrierLimit() - localCarriers)) return false;
        localCarriers += count;
        if (count > 0) capacity.changed();
        return true;
    }

    /** Releases connections whose last attachment and I/O owner has exited. */
    public void releaseCarriers(int count) {
        if (count > localCarriers) throw new IllegalStateException("unbalanced carrier capacity");
        localCarriers -= count;
        if (count > 0) capacity.changed();
    }

    /** Admits an authorization callback until its actual execution ends. */
    public boolean acquireJoinAuthorization() {
        if (isClosing() || authorizationExecutions >= sessionPolicy.limits().pendingPeerJoins()) return false;
        authorizationExecutions++;
        capacity.changed();
        return true;
    }

    public void releaseJoinAuthorization() {
        if (authorizationExecutions == 0) throw new IllegalStateException("unbalanced Join authorization capacity");
        authorizationExecutions--;
        capacity.changed();
    }

    /** Publishes authorization and hard limits in one owner turn. */
    public void setSessionPolicy(CoreSessionPolicy next, boolean revoke) throws CoreException {
        deadlines.changed(ProtocolTimeline.ALL);
        if (isClosing()) throw CoreException.session(err);
        java.util.Objects.requireNonNull(next, "sessionPolicy");
        if (Long.compareUnsigned(next.revision(), sessionPolicy.revision()) <= 0) {
            throw new IllegalArgumentException("sessionPolicy.revision=" + Long.toUnsignedString(next.revision())
                    + " is stale. Supply an unsigned revision greater than " + Long.toUnsignedString(sessionPolicy.revision()));
        }
        if (next.limits().attachmentLimit() > cfg.sessionPolicy().limits().attachmentLimit()) {
            throw new IllegalArgumentException("sessionPolicy.limits.attachmentLimit=" + next.limits().attachmentLimit()
                    + " exceeds " + cfg.sessionPolicy().limits().attachmentLimit() + ". Reduce steadyAttachments or joinHeadroom.");
        }
        if (next.limits().localCarriers() == 0 && cfg.sessionPolicy().limits().attachmentLimit() > Integer.MAX_VALUE / 2) {
            throw new IllegalArgumentException("sessionPolicy.limits.localCarriers=0 exceeds integer capacity for the initial envelope. Set a positive limit.");
        }
        boolean holdChanged = next.stabilityHold() != sessionPolicy.stabilityHold();
        sessionPolicy = next;
        if (revoke) authGeneration++;
        if (path instanceof PathSession mp) {
            mp.joins.invalidateReservations();
            for (Pipe pipe : java.util.List.copyOf(pipes.all())) {
                var attachment = pipe.mp();
                if (attachment.retired()) continue;
                applyTopology(mp, pipe);
                if (holdChanged) mp.syncHealth(pipe);
                if (revoke && pipe.id != 0 && !attachment.joinerLocal
                        && Long.compareUnsigned(attachment.peerAuthorization(), authGeneration) < 0) {
                    mp.health.removePipe(pipe.id, true);
                }
            }
            mp.tiers.refreshTiers(mp.tiers.buildGate());
            mp.tiers.checkTakeover();
        }
        capacity.invalidateDrains();
        capacity.changed();
        pipes.wakeWriters();
    }

    private void applyTopology(PathSession path, Pipe pipe) {
        String candidate = pipe.member().candidate();
        int excluded = 0;
        if (!sessionPolicy.allows(candidate, Action.DIR_IN)) excluded |= Action.DIR_IN;
        if (!sessionPolicy.allows(candidate, Action.DIR_OUT)) excluded |= Action.DIR_OUT;
        var attachment = pipe.mp();
        if (excluded == attachment.topologyExcluded()) return;
        boolean changedSend = ((excluded ^ attachment.topologyExcluded()) & Action.DIR_OUT) != 0;
        attachment.topologyExcluded(excluded);
        if (changedSend && (excluded & Action.DIR_OUT) != 0) {
            dg.cancelPathCopies(pipe);
            path.retention.reinjectPipe(pipe);
        } else if (changedSend) {
            path.retention.restoreRetained(pipe);
        }
        path.syncHealth(pipe);
        path.scheduler.pickChanged();
    }

    public SessionStats stats() { return stats; }

    /**
     * The session's statistics now, gauges included: RTTs of pipe 0
     * outside multipath, of the primary pipe in a multipath session.
     */
    public SessionStats.Snapshot statsSnapshot() {
        Pipe rp = path instanceof PathSession ps ? ps.primary() : pipes.get(0);
        long[] rtt = rp == null ? null : rttOf(rp, new io.zmux.PipeStats.RttSource[1]);
        long active = 0;
        for (Pipe p : pipes.all()) {
            PipeInfo.States s = pipeState(p.id);
            if (s != null && s.out() == PipeInfo.Out.ACTIVE) active++;
        }
        long retained = path.retained();
        var account = conn.receiveAccount();
        var g = new io.zmux.internal.memory.SharedMemory.Gauges(account == null ? null : account.snapshot(), state == SessionState.CLOSED ? 0 : streams.count(), conn.payloadUnsent(), conn.buffered(),
                conn.payloadRetained(retained),
                active, rtt == null ? -1 : rtt[0], rtt == null ? -1 : rtt[1], rtt == null ? -1 : rtt[3], rtt == null ? -1 : rtt[2]);
        return stats.snapshot(ka.budgetTokens(), g);
    }
    /** The local parameters were written and the peer's processed, in either order. */
    public boolean established() { return established; }

    /** Pipe 0's local parameters are out: written, carried by the handshake, or with no outbound half to write them on. */
    private boolean paramsOut() {
        if (paramsWritten) return true;
        Pipe p = pipes.get(0);
        return p == null || p.out() == null;
    }

    private void paramsWritten() {
        paramsWritten = true;
        // A local write still has to complete in time. A peer record
        // already waiting for its reader precedes the timeout verdict.
        if (!established && !isClosing() && life.handshakeDue(now)) {
            closeWith(SessionError.of(SessionError.Kind.HANDSHAKE_TIMEOUT, false), null);
            return;
        }
        establish();
    }

    /**
     * The single commit of the parameter exchange, reached from both of its ends. Until it the handshake timeout
     * runs, also while a held bootstrap pipe cannot write its parameters.
     */
    private void establish() {
        if (established || !peerSeen || !paramsOut() || isClosing()) return;
        established = true;
        establishedAt = now;
        life.established();
        state = life.goAwaySent() || life.goAwayReceived() ? SessionState.DRAINING : SessionState.ACTIVE;
        ka.start(idleTimeout(), now);
        emit(Event.established(feat, role == Role.INITIATOR));
        noteDatagramPath();
        estW.wakeAll(outbox);
        pipes.wakeWriters();
        streams.wakeOpeners();
    }

    /** The session time the establishing input was applied at; empty before. */
    public java.util.OptionalLong establishedAt() {
        return establishedAt == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(establishedAt);
    }
    boolean isClosing() { return state.compareTo(SessionState.CLOSING) >= 0; }
    /** The session's streams: opening, accepting, identifiers, priorities, release. */
    public StreamTable streams() { return streams; }
    /** The sending parts of the session's streams. */
    public StreamSend sending() { return send; }
    /** The receiving parts of the session's streams. */
    public StreamRecv receiving() { return recv; }

    /** The published send limit may have changed while a writer was parked. */
    public void sendBufferChanged(Stream st) { send.changed(st); }

    /** Gives the receiving part the receive window held last (see {@link StreamTable#holdReceiveWindow}); on the loop. */
    public void applyHeldReceiveWindow(Stream st) {
        var held = streams.heldWindowSet(st);
        if (held != null) recv.setReceiveWindow(st, held.initial(), held.max());
    }
    /** The session's pipes. */
    public PipeTable pipes() { return pipes; }
    public Outbox outbox() { return outbox; }
    public Transmitter transmitter() { return tx; }

    public void routeOutput() {
        tx.routeOutput(hasChannelOutput());
        deadlines.changed(ProtocolTimeline.Reason.PACING.bit() | ProtocolTimeline.Reason.SHAPING.bit()
                | ProtocolTimeline.Reason.CUSTOM_PICK.bit());
    }
    public WindowTuner tuner() { return tuner; }
    public void pool(io.zmux.internal.buffer.ReadBuf.SendPool pool) { conn.pool(pool); }

    public long reservedBytes() { return conn.reservedBytes(); }
    public long netReleasable() { return conn.netReleasable(); }
    public KeepAlive keepAlive() { return ka; }
    PathLayer path() { return path; }

    /** Whether the path layer has a custom pick request waiting for the application picker. */
    public boolean wantsPick() { return path.wantsPick(); }

    /** Fills req with the waiting pick request; false when none is waiting. */
    public boolean takePick(PathScheduler.PickRequest req) { return path.takePick(req); }

    /** Hands the application's answers (or its failure) for req back to the path layer. */
    public void answerPick(PathScheduler.PickRequest req, List<PathScheduler.PickAnswer> answers, boolean failed) {
        deadlines.changed(ProtocolTimeline.PATH);
        path.answerPick(req, answers, failed);
    }
    /** The lanes of the session's pipes. */
    public Lanes lanes() { return lanes; }

    /**
     * Attaches the bootstrap pipe (both directions); the driver then polls it for the first
     * record.
     */
    public void attachBootstrap(CarrierInfo in, CarrierInfo out) {
        attachBootstrap(in, out, HandshakeAdmission.NONE);
    }

    /**
     * The same on a carrier that brings admitted to the attachment ({@link #admitHandshake(io.zmux.carrier.HandshakeCost, OfferReceipt, long)}):
     * without offered parameters the session still writes its own.
     */
    public void attachBootstrap(CarrierInfo in, CarrierInfo out, HandshakeAdmission admitted) {
        deadlines.changed(ProtocolTimeline.ALL);
        var offer = admitted.offer();
        boolean offered = offer != OfferReceipt.NONE;
        if (!offered) cfg.local().carrierDatagrams(out.channel() != null);
        var output = new OutputObservation();
        output.accounts(admitted.scope());
        pipes.attachBootstrap(in, out, output);
        Pipe p0 = pipes.get(0);
        admitted.transfer(output);
        if (offered) {
            tx.bootstrapOffered(p0, offer);
            if (offer.earned() != 0) tx.earn(p0, offer.earned());
            paramsWritten();
        }
        stats.pipeAdded();
    }

    /** Transfers the prepaid history of an attached outbound lane to its core lifetime. */
    public void attachHistory(long id, long lane, io.zmux.internal.buffer.WriteWorkspace backing) {
        // An offer carried in the handshake can expire inside attachBootstrap.
        // Terminal pipe snapshots no longer own history or its carrier lease.
        if (state == SessionState.CLOSED) return;
        Pipe p = pipes.get(id);
        Pipe.OutLane l = p == null || p.out() == null ? null : p.out().lane(lane);
        if (l != null) l.log.attach(backing);
    }

    // ---- establishment ----

    private TransportParams rememberedPlain;
    private volatile boolean earlyPending;
    private boolean earlyWritesBlocked, earlyStreamSent;

    /** Installs the remembered credit of this bootstrap's plain QMux resumption context. */
    public boolean assumeRememberedPlain(TransportParams remembered) {
        if (remembered.isZmux() || state != SessionState.ESTABLISHING
                || !roleKnown || role != Role.INITIATOR || cfg.transportRole() != Role.INITIATOR
                || (cfg.local().has(TransportParams.ROLE) && cfg.local().role == TransportParams.ROLE_AUTO)
                || pipes.get(0) != null) return false;
        rememberedPlain = remembered.rememberedForEarlyData();
        earlyPending = true;
        streams.peerLimits(rememberedPlain.maxStreamsBidi, rememberedPlain.maxStreamsUni);
        conn.sendLimit(rememberedPlain.initialMaxData);
        tx.peerRecordLimit(rememberedPlain.maxRecordSize);
        return true;
    }

    /** Stops starting writes while the carrier finishes settling its outstanding early flight. */
    public void quiesceEarlyData() { earlyWritesBlocked = true; }

    /** Applies the verdict after the writer is idle and before the bootstrap reader starts. */
    public void settleEarlyData(boolean accepted) {
        if (!earlyPending || isClosing()) return;
        earlyPending = false;
        earlyWritesBlocked = false;
        tx.settleEarlyData(accepted);
        if (!accepted) {
            paramsWritten = false; // they go out again
            streams.peerLimits(0, 0);
            conn.restartEarly();
            tx.peerRecordLimit(TransportParams.DEFAULT_MAX_RECORD_SIZE);
        }
        for (var stream : streams.locals()) {
            if (stream.idSet) send.settleEarlyData(stream, accepted);
        }
        pipes.wakeWriters();
        send.wakeCapacity();
    }

    private void checkEarlyPeer(TransportParams current) throws WireException {
        var remembered = rememberedPlain;
        rememberedPlain = null;
        if (remembered == null || !earlyStreamSent) return;
        if (current.isZmux()) throw WireException.param("plain QMux early data sent to a zmux peer");
        if (current.initialMaxData < remembered.initialMaxData || current.maxStreamsBidi < remembered.maxStreamsBidi
                || current.maxStreamsUni < remembered.maxStreamsUni || current.maxStreamDataBidiLocal < remembered.maxStreamDataBidiLocal
                || current.maxStreamDataBidiRemote < remembered.maxStreamDataBidiRemote || current.maxStreamDataUni < remembered.maxStreamDataUni
                || current.maxRecordSize < remembered.maxRecordSize || (remembered.has(TransportParams.RESET_AT) && !current.has(TransportParams.RESET_AT))) {
            throw WireException.param("peer parameters below those remembered for plain QMux early data");
        }
    }

    /** Runs when the first frame of the inbound bootstrap pipe decoded. */
    void processPeerParams(TransportParams p) throws WireException {
        checkEarlyPeer(p);
        peer = p;
        peerSeen = true;
        TransportParams l = cfg.local();
        boolean fRole = false;
        if (both(l, p, TransportParams.ROLE)) {
            fRole = true;
            int lr = l.role, pr = p.role;
            if (lr == TransportParams.ROLE_AUTO && pr == TransportParams.ROLE_AUTO) {
                int c = Long.compareUnsigned(l.roleNonce, p.roleNonce);
                if (c == 0) throw new WireException(TransportError.ROLE_CONFLICT, "equal role nonces");
                role = c > 0 ? Role.INITIATOR : Role.RESPONDER;
            } else if (lr == TransportParams.ROLE_AUTO) {
                role = pr == TransportParams.ROLE_INITIATOR ? Role.RESPONDER : Role.INITIATOR;
            } else if (pr == TransportParams.ROLE_AUTO || lr != pr) {
                role = lr == TransportParams.ROLE_INITIATOR ? Role.INITIATOR : Role.RESPONDER;
            } else {
                throw new WireException(TransportError.ROLE_CONFLICT, "both endpoints claim the same role");
            }
        } else {
            Role tr = cfg.transportRole();
            if (tr == Role.AUTO || (cfg.role() != Role.AUTO && cfg.role() != tr)) {
                throw new WireException(TransportError.ROLE_CONFLICT, "no transport role");
            }
            role = tr;
        }
        roleKnown = true;
        boolean goAway = both(l, p, TransportParams.GOAWAY);
        boolean preamble = both(l, p, TransportParams.PREAMBLE);
        boolean priority = both(l, p, TransportParams.PRIORITY);
        boolean flows = both(l, p, TransportParams.FAMILY);
        boolean carrierDatagrams = flows && both(l, p, TransportParams.CARRIER_DATAGRAMS);
        boolean multipath = false, jsu = false, pskSelected = false;
        if (both(l, p, TransportParams.MULTIPATH)) {
            int sources = TransportParams.SECRET_EXPORTER | TransportParams.SECRET_PSK;
            int lf = l.secretFlags & sources, pf = p.secretFlags & sources;
            if (lf == 0 || pf == 0) {
                if (cfg.secureFirstPipe()) throw WireException.param("secret flags of a secure first pipe");
                jsu = true;
            } else if (lf != pf) {
                // Never the intersection: a party on the path could clear a flag.
                throw WireException.param("differing secret flags");
            } else {
                multipath = true;
                pskSelected = (lf & TransportParams.SECRET_PSK) != 0;
            }
        }
        boolean pipeAck = both(l, p, TransportParams.PIPE_ACK) && !multipath;
        boolean resume = multipath && both(l, p, TransportParams.RESUME) && (l.locator.length > 0 || p.locator.length > 0);
        boolean acked = multipath || pipeAck;
        boolean lanesOut = p.has(TransportParams.LANES) && p.maxLanes > 1 && acked;
        boolean lanesIn = l.has(TransportParams.LANES) && l.maxLanes > 1 && acked;
        feat = new Features(fRole, goAway, preamble, priority, flows, multipath, pipeAck, resume, lanesOut, lanesIn,
                jsu, carrierDatagrams, carrierDatagrams && both(l, p, TransportParams.CARRIER_DATAGRAM_PADDING),
                acked && both(l, p, TransportParams.ACK_TIME),
                acked && both(l, p, TransportParams.PEER_QUALITY));
        gates = new Gates(gates.maxDatagram(), gates.resetStreamAt(), goAway, priority, multipath, pipeAck, lanesIn,
                flows && p.datagramLimit() > 0, feat.ackTime(), feat.peerQuality());
        tx.peerRecordLimit(p.maxRecordSize);
        dg.peer(p.datagramLimit(), p.maxRecordSize, flows);
        conn.sendLimit(p.initialMaxData);
        streams.peerLimits(p.maxStreamsBidi, p.maxStreamsUni);
        if (multipath && (l.secretFlags & TransportParams.SECRET_EXPORTER) != 0) readExporter();
        if (cfg.deferredPsk() && secretSet && !pskSelected) dropSecret();
        streams.applyPeerParamsAll();
        // The pacer exists in every session: it bounds backlog-bound carriers with or without pipe
        // acknowledgement, and runs the limiter only with it.
        pacer = new Pacer(cfg, p.has(TransportParams.ACK_THRESHOLD) ? p.ackThreshold : 65536, AckEngine.peerDelay(p),
                new PacerPort(), acked);
        if (acked) {
            peerQuality = new PeerQuality(pipes, stats, cfg.queueDelayWindow(), cfg.peerQualityMaxAge(), conn.receiveAccount(),
                    sampleClock);
            ack = new AckEngine(l, p, pipes.all(), pacer, new AckPort());
            ack.configure(start, feat, peerQuality);
        }
        // Without PIPE_ACK no protocol RTT sample ever commits: the first-RTT waits fail now (a receive-only pipe keeps its direction error).
        if (!acked) for (Pipe pipe : pipes.all()) pipe.endFirstRtt(CoreException.of(CoreException.Reason.PIPE_ACK_NOT_NEGOTIATED));
        if (multipath) {
            path = multiPath();
            if (cfg.declaredEndToEnd() || cfg.secureFirstPipe()) declared = true;
            keysArrived();
        }
        establish();
    }

    /** The exporter value of the session secret, kept until the join keys are derived. */
    private byte[] exporterValue;
    /** The PSK: configured, or supplied for a deferred one. */
    private byte[] joinPsk;
    /** A deferred PSK was supplied. */
    private boolean secretSet;

    /**
     * Reads the exporter once, when the peer's parameters arrive: they came through the carrier,
     * so its handshake has completed even when early data preceded it.
     */
    private void readExporter() throws WireException {
        byte[] v;
        try {
            v = cfg.exporter() == null ? null : cfg.exporter().get();
        } catch (RuntimeException e) {
            throw new WireException(TransportError.INTERNAL_ERROR, "exporter: " + e.getMessage());
        }
        if (v == null) throw new WireException(TransportError.INTERNAL_ERROR, "exporter: not available");
        exporterValue = v;
    }

    /** The session closed: the secrets the join keys come from are cleared. */
    private void clearJoinSecrets() {
        if (path instanceof PathSession mp) mp.joins.clearHeldSecret();
        if (exporterValue != null) java.util.Arrays.fill(exporterValue, (byte) 0);
        exporterValue = null;
        if (joinPsk != null) java.util.Arrays.fill(joinPsk, (byte) 0);
        joinPsk = null;
        secretSet = false;
    }

    /** A deferred PSK supplied early that the negotiation did not select is dropped and cleared. */
    private void dropSecret() {
        java.util.Arrays.fill(joinPsk, (byte) 0);
        joinPsk = null;
        secretSet = false;
    }

    /**
     * Supplies the deferred PSK: once the negotiation selected it the join keys are derived and
     * the driver lets the held joins go on; before establishment it is kept for the negotiation.
     */
    public void setJoinSecret(byte[] psk) throws CoreException {
        if (err != null) throw CoreException.session(err);
        boolean selected = path instanceof PathSession && (cfg.local().secretFlags & TransportParams.SECRET_PSK) != 0;
        if (peerSeen && !selected) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (secretSet) throw CoreException.of(CoreException.Reason.JOIN_SECRET_SET);
        joinPsk = psk.clone();
        secretSet = true;
        keysArrived();
    }

    /** The host has proven pipe 0 end to end: local, sends nothing. A secure first pipe needs no call. */
    public void declareEndToEnd() {
        deadlines.changed(ProtocolTimeline.PATH);
        declared = true;
        keysArrived();
    }

    /** Derives the join keys when the last missing input came. */
    private void keysArrived() {
        deadlines.changed(ProtocolTimeline.PATH);
        if (!(path instanceof PathSession mp) || !mp.joins.keysPending()) return;
        try {
            mp.joins.inputs(declared, cfg.deferredPsk() && !secretSet, joinPsk);
        } catch (WireException e) {
            failLocal(e);
            return;
        }
        if (!mp.joins.keysPending()) pipes.wakeWriters();
    }

    /** Whether joining waits for join keys. */
    private boolean declared;

    /** The weakest record mode of the session, null when pipe 0 is Unmanaged. */
    // core names no io.zmux type (CoreStructureTest), so the join type it is; the qualified exports of core and join match.
    //noinspection ClassEscapesItsScope
    public io.zmux.internal.join.Mode weakestMode() {
        if (!cfg.secureFirstPipe()) return null;
        return path instanceof PathSession mp ? mp.joins.weakest(cfg.firstPipeMode()) : cfg.firstPipeMode();
    }

    /** The record mode of a pipe, null for an Unmanaged pipe 0. */
    //noinspection ClassEscapesItsScope
    public io.zmux.internal.join.Mode pipeMode(long id) {
        Pipe p = pipes.get(id);
        if (p != null && p.mp() != null && p.mp().mode() != null) return p.mp().mode();
        return cfg.secureFirstPipe() ? cfg.firstPipeMode() : null;
    }

    /** The receipt of the current attachment, on the owner. */
    public PipeReceipt receipt(long pipe) {
        Pipe p = pipes.get(pipe);
        return p == null || (p.mp() != null && p.mp().retired()) ? null : p.receipt;
    }

    /** Ends a provisional attachment's wait with its setup cause. On the owner. */
    public void endFirstRtt(long pipe, Throwable cause) {
        Pipe p = pipes.get(pipe);
        if (p != null) p.endFirstRtt(cause);
    }

    /**
     * What a pipe was fixed as when it was added: its direction as the local endpoint has it (0 send only, 1 receive
     * only, 2 both), its record mode (null for an Unmanaged pipe 0), the Group of its key exchange (0 when none ran)
     * and its fate group.
     */
    public record PipeFixed(int direction, io.zmux.internal.join.Mode mode, long keyGroup, long fateGroup) {}

    /** The pipe's {@link PipeFixed}, or null when it is not there; on the loop. */
    public PipeFixed pipeFixed(long id) {
        Pipe p = pipes.get(id);
        if (p == null) return null;
        Attach a = p.mp();
        int dir = p.in() != null && p.out() != null ? 2 : p.out() != null ? 0 : 1;
        return new PipeFixed(dir, pipeMode(id), a == null ? 0 : a.usedGroup(), a == null ? 0 : a.fate);
    }

    public long joinFailures() { return stats.joinFailures(); }

    /** Whether an attachment whose join finished is still there, neither of its directions failed or ended. */
    public boolean pipeAttached(long id) {
        Pipe p = pipes.get(id);
        Attach a = p == null ? null : p.mp();
        return a != null && !a.health.retired() && a.health.out() != Attach.OUT_FAILED && a.health.out() != Attach.OUT_CLOSED
                && a.health.in() != Attach.IN_ENDED;
    }

    /** Takes a local join's place: the name of its Hello's plan; null while the cap or the backoff holds it. */
    public String joinPrepare(long id, long t) throws CoreException {
        deadlines.changed(ProtocolTimeline.PATH);
        setNow(t);
        if (isClosing()) throw CoreException.of(CoreException.Reason.INVALID);
        try {
            return requireMultipath().joins.joinPrepare(pipes.get(id), cfg.joinEarlyHello());
        } catch (CoreException e) {
            if (e.reason() == CoreException.Reason.JOIN_PENDING) throw CoreException.joinPending(joinMissing());
            throw e;
        }
    }

    /** The Hello of a prepared join. */
    byte[] joinHello(long id, io.zmux.internal.join.Framing f, io.zmux.carrier.HandshakeShaper.UnitPlan plan, int overhead, long t)
            throws io.zmux.seal.SecureCarrierException, CoreException {
        return joinHello(id, f, plan, overhead, t, null);
    }

    public void joinHello(Batch batch, long id, io.zmux.internal.join.Framing framing,
                          io.zmux.carrier.HandshakeShaper.UnitPlan plan, int overhead, long t)
            throws io.zmux.seal.SecureCarrierException, CoreException {
        batch.appendUnit(joinHello(id, framing, plan, overhead, t, batch));
    }

    private byte[] joinHello(long id, io.zmux.internal.join.Framing f, io.zmux.carrier.HandshakeShaper.UnitPlan plan,
                             int overhead, long t, Batch receipt) throws io.zmux.seal.SecureCarrierException, CoreException {
        setNow(t);
        if (isClosing()) throw CoreException.of(CoreException.Reason.INVALID);
        return requireMultipath().joins.joinHello(pipes.get(id), f, cfg.joinEarlyHello(), plan, overhead, receipt);
    }

    /** Feeds bytes read from a JOINING carrier. */
    public Joins.JoinStep verifyReply(long id, byte[] b, int off, int len, long t) {
        deadlines.changed(ProtocolTimeline.PATH);
        setNow(t);
        Pipe p = pipes.get(id);
        if (p == null || !(path instanceof PathSession mp)) return new Joins.JoinStep(Joins.Step.FAILED, 0, 0);
        return mp.joins.verifyReply(p, b, off, len);
    }

    /** The Reply reader of a JOINING attachment whose Hello is made, or null; it outlives the attachment. On the owner. */
    public Joins.ReplyReader replyReader(long id) {
        Pipe p = pipes.get(id);
        return p == null || p.mp() == null ? null : p.mp().reply();
    }

    /** A verified join goes active; null when the session or the pipe ended since its Reply. */
    public Joins.Finished joinFinish(long id, io.zmux.carrier.HandshakeShaper.UnitPlan plan, int overhead, long t) throws io.zmux.seal.SecureCarrierException {
        deadlines.changed(ProtocolTimeline.PATH);
        setNow(t);
        if (isClosing() || !(path instanceof PathSession mp)) return null;
        return mp.joins.joinFinish(pipes.get(id), plan, overhead);
    }

    /** A Hello in Bound refused because its carrier has no Binding. */
    public void helloWithoutBinding() {
        deadlines.changed(ProtocolTimeline.PATH);
        if (path instanceof PathSession mp) mp.joins.helloWithoutBinding();
    }

    /** The acceptor's handling of a Hello naming this session, up to its verification. */
    //noinspection ClassEscapesItsScope
    public Joins.Opened openHello(io.zmux.internal.join.Hello h, io.zmux.internal.join.Framing f, byte[] binding) {
        deadlines.changed(ProtocolTimeline.PATH);
        if (isClosing()) return new Joins.Opened(Joins.JoinResult.CLOSE, null);
        if (!established) return new Joins.Opened(Joins.JoinResult.HOLD, null);
        return path instanceof PathSession mp ? mp.joins.openHello(h, f, binding) : new Joins.Opened(Joins.JoinResult.CLOSE, null);
    }

    /** Checks the captured generation when the policy callback returns. */
    public boolean currentJoinAuthorization(Joins.PeerJoin pj) {
        return path instanceof PathSession mp && mp.joins.currentAuthorization(pj);
    }

    /** Claims an authorized Hello, with the entry's original deadline. */
    public Joins.Claimed claimHello(Joins.PeerJoin pj, Joins.JoinCarrier c, io.zmux.carrier.HandshakeShaper.UnitPlan plan,
                                    int overhead, long received, long deadline) {
        deadlines.changed(ProtocolTimeline.PATH);
        if (isClosing() || !(path instanceof PathSession mp)) {
            pj.close();
            return new Joins.Claimed(Joins.JoinResult.CLOSE, null);
        }
        var result = mp.joins.claimHello(pj, c, plan, overhead, received, deadline);
        if (result.result() == Joins.JoinResult.ACCEPTED) capacity.changed();
        return result;
    }

    /** An accepted Hello of {@link #claimHello} ended without confirmation. */
    public void unconfirmedEnded(Joins.PeerJoin pj) {
        deadlines.changed(ProtocolTimeline.PATH);
        if (path instanceof PathSession mp && mp.joins.unconfirmedEnded(pj)) capacity.changed();
    }

    /** Commits confirmation and consumes its pending identity. */
    public Joins.Confirmed confirmJoin(Joins.PeerJoin pj) { return confirmJoin(pj, false, now()); }

    /**
     * {@link #confirmJoin(Joins.PeerJoin)} for an attachment that starts held for activation
     * ({@code BeforeActive}): its hold event waits for {@link #holdActive(long, HoldState) release}.
     */
    public Joins.Confirmed confirmJoin(Joins.PeerJoin pj, boolean activationHeld, long completedAt) {
        deadlines.changed(ProtocolTimeline.PATH);
        if (!(path instanceof PathSession mp)) return new Joins.Confirmed(Joins.JoinResult.CLOSE, null, "session_closed");
        capacity.changed();
        return mp.joins.confirmJoin(pj, activationHeld, completedAt);
    }

    /**
     * Holds or releases a pipe before its first active record. A release reports a hold the attachment
     * already carries, so a hold is observed only for an activated pipe.
     */
    public void holdActive(long pipeId, HoldState state) {
        Pipe p = pipes.get(pipeId);
        boolean wasHeld = p != null && p.activeHeld();
        if (p != null && p.holdState() == HoldState.FAILED) return; // terminal
        pipes.holdActive(pipeId, state);
        if (wasHeld && state == HoldState.NONE && p.held()) emit(Event.pipeHold(p));
        if (state == HoldState.FAILED) deadlines.changed(ProtocolTimeline.ALL);
    }

    /**
     * Presenting to Activating, the one core transition that calls the hook: it fails, leaving the pipe Presenting
     * (its CONNECTION_CLOSE follows the parameters), when a close is already pending or the session is Closing or
     * Closed.
     */
    public boolean enterActivating(long pipeId) {
        if (life.closePending() || isClosing() || pipes.holdState(pipeId) != HoldState.PRESENTING) return false;
        holdActive(pipeId, HoldState.ACTIVATING);
        return true;
    }

    /**
     * The bootstrap pipe's activation hook failed: the pipe enters FAILED and the session ends locally with the
     * host's error, writing nothing (CONNECTION_CLOSE included); the carriers are closed without a record.
     */
    public void bootstrapActivationFailed(Throwable cause) {
        holdActive(0, HoldState.FAILED);
        // A close that became pending while the hook ran is never written: the session ends now.
        if (isClosing()) {
            finishClose();
            return;
        }
        closeSilently(new SessionError(SessionError.Kind.TRANSPORT, io.zmux.internal.wire.TransportError.INTERNAL_ERROR, 0,
                "activation refused", "", cause, false), false);
    }

    /** Frames of a verified Hello or Reply: STREAM without FIN only; one in error is dropped and counted, since a batch can be a replay. */
    private void applyBatch(Pipe pipe, byte[] b) {
        if (b == null || b.length == 0) return;
        java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(b);
        ReadBuf buf = new ReadBuf(bb, null);
        io.zmux.internal.wire.FrameDecoder decoder = new io.zmux.internal.wire.FrameDecoder();
        io.zmux.internal.wire.Frame f = new io.zmux.internal.wire.Frame();
        try {
            applyBatch(pipe, buf, bb, decoder, f);
        } finally {
            buf.unref();
        }
    }

    private void applyBatch(Pipe pipe, ReadBuf buf, java.nio.ByteBuffer bb, io.zmux.internal.wire.FrameDecoder decoder, io.zmux.internal.wire.Frame f) {
        for (int pos = 0; pos < bb.limit(); ) {
            int n;
            try {
                n = decoder.decode(bb, pos, bb.limit(), f);
            } catch (WireException bad) {
                stats.joinBatchDrop();
                return;
            }
            pos += n;
            if (f.kind != io.zmux.internal.wire.FrameKind.STREAM || f.fin) {
                stats.joinBatchDrop();
                continue;
            }
            try {
                recv.onStream(f, buf);
                // A verified Reply has a local attachment. A Hello precedes its attachment.
                if (pipe != null) stats.arrived(pipe, 1);
            } catch (WireException bad) {
                stats.joinBatchDrop();
            }
        }
    }

    /** What keeps the join keys back: {@link CoreException#MISSING_END_TO_END} and {@link CoreException#MISSING_PSK}. */
    private int joinMissing() {
        return (declared ? 0 : CoreException.MISSING_END_TO_END) | (cfg.deferredPsk() && !secretSet ? CoreException.MISSING_PSK : 0);
    }

    public boolean joinPending() {
        return path instanceof PathSession mp && mp.joins.keysPending();
    }

    /**
     * Starts a session epoch exchange now when Stable, or right after
     * the one in progress. NOT_NEGOTIATED without multipath; join pending before the join keys.
     */
    public void advanceEpoch() throws CoreException {
        deadlines.changed(ProtocolTimeline.PATH);
        if (err != null) throw CoreException.session(err);
        if (!(path instanceof PathSession mp)) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (mp.joins.keysPending()) throw CoreException.joinPending(joinMissing());
        mp.joins.advanceEpoch();
    }

    /** The epoch new local joins use. */
    public long epoch() {
        return path instanceof PathSession mp ? mp.joins.epoch() : 0;
    }

    /** Registers sig until new local joins use epoch n; true when they do now. */
    public boolean waitEpoch(long n, Waiter sig) throws CoreException {
        if (err != null) throw CoreException.session(err);
        if (!(path instanceof PathSession mp)) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (mp.joins.epoch() >= n) return true;
        mp.waitEpoch(sig);
        return false;
    }

    public void cancelEpochWait(Waiter sig) { if (path instanceof PathSession mp) mp.cancelEpochWait(sig); }

    /** Whether a Hello naming loc is for this session: the Locator of an accepted epoch. */
    public boolean acceptsLocator(byte[] loc) {
        return path instanceof PathSession mp ? mp.joins.acceptsLocator(loc) : java.util.Arrays.equals(loc, cfg.local().locator);
    }

    /**
     * The session binding, the same at both ends: null before establishment
     * and without multipath, whose parameter carries the Session Nonces.
     */
    public byte[] sessionBinding() {
        if (!(path instanceof PathSession)) return null;
        byte[] l = cfg.local().sessionNonce, r = peer.sessionNonce;
        return role == Role.INITIATOR ? io.zmux.internal.join.Kdf.sessionBinding(l, r) : io.zmux.internal.join.Kdf.sessionBinding(r, l);
    }

    // ---- settings replaced while the session runs ----

    /** Replaces the session's liveness settings; nothing is sent, timers rearm with the next round. */
    public void setLiveness(CoreConfig.Live l) {
        deadlines.changed(ProtocolTimeline.ALL);
        for (Pipe p : pipes.all()) if (path instanceof PathSession mp) mp.health.keepSuspect(p);
        cfg.live().set(l);
        if (path instanceof PathSession mp) mp.health.refreshLastSilence();
        ka.settings(l.keepAlive(), l.probeJitter());
        pipes.wakeWriters();
    }

    /** Replaces a pipe's own liveness settings: 0 (for the interval -1, for the jitter NaN) follows the session's. */
    public void setPipeLiveness(long id, long suspectFloor, long deadTimeout, long probeInterval, double probeJitter) throws CoreException {
        deadlines.changed(ProtocolTimeline.ALL);
        Pipe p = pipes.get(id);
        if (p == null || p.mp() == null || p.mp().health.retired()) throw CoreException.of(CoreException.Reason.INVALID);
        mp().health.keepSuspect(p);
        p.mp().liveness(suspectFloor, deadTimeout, probeInterval, probeJitter);
        mp().health.refreshLastSilence();
        pipes.wakeWriters();
    }

    /** Raises the concurrency of the peer's streams; credit only grows. False: the budget cannot reserve the raise, and nothing changed. */
    public boolean raiseIncomingStreams(long bidi, long uni) {
        return streams.raiseIncoming(bidi, uni);
    }

    /** The session's shaping limits. */
    public io.zmux.shaping.ShapingLimits shapingLimits() { return shapingLimits; }

    /** The direction budget in force; null while shaping is disabled. */
    public io.zmux.shaping.ShapingBudget shapingBudget() {
        Shaping sh = pipes.shaping();
        return sh == null ? cfg.shapingBudget() : sh.budget();
    }

    /** The session's shaping readings. */
    public io.zmux.shaping.ShapingMeters shapingMeters() {
        Shaping sh = pipes.shaping();
        return sh == null ? io.zmux.shaping.ShapingMeters.ZERO : sh.snapshotMeters();
    }

    /** Bytes available to the Join encoder for optional padding; none while shaping is disabled. */
    long handshakeRoom(OutputObservation output, String charge) {
        return shapingLimits.padding() ? shaping().handshakeRoom(output, charge) : 0;
    }

    /** Reserves the optional padding of a Join message for output's attachment as the encoder lays it out. */
    long reserveJoinPadding(OutputObservation output, String charge, int bytes) {
        return shaping().reserveHandshake(output, charge, bytes);
    }

    public void submitHandshake(Batch unit, long pipeId, Joins.PeerJoin peerJoin, boolean atomic, long now) {
        setNow(now);
        Pipe p = pipes.get(pipeId);
        OutputObservation output = peerJoin != null ? peerJoin.output : p == null ? null : p.wireObservation();
        unit.submitHandshake(shaping(), atomic, output);
    }

    /** A Join message laid out with padding will not be submitted: its reservation returns. */
    public void dropHandshake(HandshakePlans.Padding padding) {
        if (padding.payment() != Accounts.NONE) shaping().dropHandshake(padding);
    }

    /**
     * Admits what a carrier brings to a new attachment, the handshakes run on it and the parameters it bears, as one
     * unit; null when the session's accounts or limits do not take all of it, and then none of it holds anything.
     * observedNanoTime is the present on the clock of the handshakes' dispatch times.
     */
    public HandshakeAdmission admitHandshake(io.zmux.carrier.HandshakeCost cost, OfferReceipt offer, long observedNanoTime) {
        var receipts = HandshakeReceipts.of(cost);
        if (receipts.messages().isEmpty()) {
            if (offer == OfferReceipt.NONE) return HandshakeAdmission.NONE;
            // Ordinary bytes alone do not start the shaping of a session.
            if (!offer.shaped() && pipes.shaping() == null) return new HandshakeAdmission(offer);
        }
        return shaping().admitHandshake(receipts, offer, observedNanoTime);
    }

    /**
     * The same for the attachment a peer's Join would start, which holds the reservations until its confirmation takes
     * them over; false when they are not admitted.
     */
    public boolean admitHandshake(Joins.PeerJoin join, io.zmux.carrier.HandshakeCost cost, OfferReceipt offer, long observedNanoTime) {
        var admitted = admitHandshake(cost, offer, observedNanoTime);
        if (admitted == null) return false;
        join.admitted(admitted);
        return true;
    }

    /** The Join of pipe starts on the accounts its carrier's handshakes were admitted on. */
    public void startJoin(long pipe, HandshakeAdmission admitted) { pipes.get(pipe).wireObservation().accounts(admitted.scope()); }

    /** The joined pipe takes over what its carrier's handshakes paid. */
    public void joinActive(long pipe, HandshakeAdmission admitted) { admitted.transfer(pipes.get(pipe).wireObservation()); }

    public long shapingGeneration() { return pipes.shaping() == null ? 0 : pipes.shaping().generation(); }

    public void holdJoin(Object key, long wait, java.util.function.BooleanSupplier live, Runnable release) {
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
        shaping().holdJoin(key, wait, live, release);
    }

    public void cancelJoinHold(Object key, long at) {
        if (pipes.shaping() == null) return;
        setNow(at);
        pipes.shaping().cancelJoinHold(key);
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
    }

    /** Updates the local limits when existing commitments fit within the new bounds. */
    public void setShapingLimits(io.zmux.shaping.ShapingLimits l) {
        Shaping sh = pipes.shaping();
        if (sh != null) sh.validateLimits(l);
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
        shapingLimits = l;
        if (sh != null) sh.limits(sh.budget(), l);
    }

    /** Whether both sent the parameter of a zmux feature: only same-family peers use one. */
    private static boolean both(TransportParams l, TransportParams p, int bit) {
        return l.isZmux() && p.isZmux() && l.has(bit) && p.has(bit);
    }

    /** Registers sig until establishment or close; true when the condition holds now. */
    public boolean waitEstablished(Waiter sig) {
        if (established || isClosing()) return true;
        estW.add(sig);
        return false;
    }

    /** Registers sig until CLOSED; true when the session is closed now. */
    public boolean waitClosed(Waiter sig) {
        if (state == SessionState.CLOSED) return true;
        closedW.add(sig);
        return false;
    }

    public void cancelClosedWait(Waiter sig) { closedW.remove(sig); }

    /** Registers sig until terminal arbitration; true after the error is committed. */
    public boolean waitEnding(Waiter sig) {
        if (isClosing()) return true;
        endingW.add(sig);
        return false;
    }

    public void cancelEndingWait(Waiter sig) { endingW.remove(sig); }

    /**
     * Whether written stream data, a written FIN or a reset's RESET_STREAM is still unsent: a graceful close flushes
     * until this is false or its bound ends, waiting for the peer's credit meanwhile (a peer that
     * reads opens its windows; one that does not holds the close to its bound). False once
     * closing, or without a serving outbound pipe.
     */
    public boolean flushable() {
        if (isClosing() || (path.servingDirections() & Action.DIR_OUT) == 0) return false;
        // A single write can finish before the first scheduling turn assigns an ID.
        return flushable(streams.live()) || flushable(streams.pendingId());
    }

    private boolean flushable(Iterable<Stream> candidates) {
        for (Stream st : candidates) {
            if (!st.hasSend) continue;
            StreamSend.SendPart sp = st.snd;
            // A reset the application made before the close reaches the peer ahead of it, as a FIN does.
            if (sp.reset()) {
                if (!sp.resetSent()) return true;
                continue;
            }
            if (sp.state() >= Stream.SEND_DATA_SENT) continue;
            if (st.unsent() > 0 || send.leased(st) > 0 || (sp.finWritten() && !sp.finSent())) return true;
        }
        return false;
    }

    /**
     * The application's close at t: {@link #close} plus the bound limit, from t, on
     * the hand-off of CONNECTION_CLOSE to the carriers; a carrier that has not taken it by then is
     * closed with the others and the session ends locally. A repeated call adds nothing and
     * never extends the bound.
     */
    public void closeBounded(long code, byte[] reason, long limit, long t) {
        deadlines.changed(ProtocolTimeline.ALL);
        setNow(t);
        boolean first = !isClosing();
        close(code, reason);
        if (first && state == SessionState.CLOSING && !closeHandedOff()) life.boundClose(now, limit);
    }

    /**
     * Whether a close no longer waits for the carriers: CONNECTION_CLOSE was written to every
     * live pipe that took it, and no pipe that can carry it still lacks it; also once CLOSED or
     * when the close sends no CONNECTION_CLOSE. False before the close.
     */
    public boolean closeHandedOff() {
        if (state.compareTo(SessionState.CLOSING) < 0) return false;
        if (state == SessionState.CLOSED || !life.closeQueued()) return true;
        if (life.closePending()) return false;
        return handOffOver || pipes.closeShut();
    }

    /** Registers sig until {@link #closeHandedOff}; true when it holds now. */
    public boolean waitCloseHandedOff(Waiter sig) {
        if (closeHandedOff()) return true;
        handOffW.add(sig);
        return false;
    }

    public void cancelCloseHandOffWait(Waiter sig) { handOffW.remove(sig); }

    private void wakeHandOff() {
        if (state == SessionState.CLOSING) recordHandoff();
        if (lingerOnHandOff && state == SessionState.CLOSING && pipes.closeWritten()) {
            lingerOnHandOff = false;
            startLinger();
        }
        if (!handOffW.isEmpty() && closeHandedOff()) handOffW.wakeAll(outbox);
    }

    /** The longest a close (flush and hand-off of CONNECTION_CLOSE) waits for the carriers before they are closed: the one authority, read by the session facade too; tests shorten it. */
    public static volatile long closeLimit = java.util.concurrent.TimeUnit.SECONDS.toNanos(1);

    /**
     * Backstop for a loop that lags behind the protocol clock during close.
     */
    public static long closeCeiling() {
        return Math.max(MAX_LINGER, lingerForTests) + closeLimit;
    }

    /** All close batches are queued. The last complete write starts linger, including shutdown. */
    private boolean lingerOnHandOff;

    /** Ends the wait for close writes without shortening the linger of successful pipes. */
    public void endClose() {
        deadlines.changed(ProtocolTimeline.ALL);
        if (state != SessionState.CLOSING || closeHandedOff()) return;
        if (!life.closePending() && !lingerOnHandOff) {
            // Only shutdown remains. It already has a linger deadline.
            handOffOver = true;
            wakeHandOff();
            return;
        }
        boolean accepted = pipes.expireHandoff();
        if (!accepted && !streams.unreadHeld()) {
            finishClose();
            return;
        }
        if (life.closePending()) {
            life.closeSent();
            pipes.shutdownOut();
            emitClosedEvent();
        }
        if (!accepted) {
            pipes.abortAll();
            carriersDone = true;
        }
        decideDrain(DrainOutcome.UNKNOWN);
        handOffOver = true;
        lingerOnHandOff = false;
        startLinger();
        wakeHandOff();
        checkLingerDone();
    }

    /** The hand-off bound passed after CONNECTION_CLOSE was written: the close no longer waits for a write side's shutdown. */
    private boolean handOffOver;

    // The session loop is the sole writer. A waiter can stop waiting without proof of handoff.
    private volatile DrainOutcome drainOutcome = DrainOutcome.PENDING;

    public DrainOutcome drainOutcome() { return drainOutcome; }

    private void decideDrain(DrainOutcome result) {
        if (drainOutcome == DrainOutcome.PENDING) drainOutcome = result;
    }

    /** Freeze stream obligations before the closing transition can discard any of them.
     * An in-progress write keeps its existing batch until completion or teardown. */
    private void beginDrain() {
        streams.stopOpening();
        if (streams.openPending() || unfinished(streams.pendingId()) || unfinished(streams.live())) {
            decideDrain(DrainOutcome.INCOMPLETE);
        } else {
            recordHandoff();
        }
    }

    private static boolean unfinished(Iterable<Stream> streams) {
        for (Stream st : streams) {
            if (!st.hasSend) continue;
            var send = st.snd;
            if (send.reset() ? send.sent() < send.sendEnd() : !send.finSent()) return true;
        }
        return false;
    }

    private void recordHandoff() {
        if (drainOutcome != DrainOutcome.PENDING || pipes.reliableWritePending()) return;
        if (feat.multipath() && tx.reinjectPending()) {
            // The local close coverage wait can still retransmit a lost range or FIN.
            if (closeReceived || (isClosing() && !life.closeWait())) decideDrain(DrainOutcome.INCOMPLETE);
            return;
        }
        decideDrain(DrainOutcome.HANDED_OFF);
    }

    /** The effective idle timeout: this end's own before the peer's is known, 0 when neither end has one. */
    public long idleTimeout() {
        long a = cfg.localIdleTimeout(), b = Time.millis(peer.maxIdleTimeoutMillis);
        if (a == 0) return b;
        if (b == 0) return a;
        return Math.min(a, b);
    }

    /** The session SRTT: the smoothed RTT over its pipes. */
    long srtt() {
        if (cfg.test().rtt() > 0 && ack == null) return cfg.test().rtt();
        if (ack != null) {
            var r = srttMax();
            if (r.isPresent()) return r.getAsLong();
        }
        if (cfg.test().rtt() > 0) return cfg.test().rtt();
        return RttEstimator.INITIAL;
    }

    public static final long MAX_LINGER = 2 * Time.SECOND;

    /** A fixed linger timeout in nanoseconds for tests (0: none); set through Diagnostics. */
    public static volatile long lingerForTests;

    /** min(2 s, max(250 ms, 3 x SRTT)). */
    public long lingerTimeout() {
        long fixed = lingerForTests;
        if (fixed > 0) return fixed;
        return Num.clamp(Time.mul(srtt(), 3), 250 * Time.MILLISECOND, MAX_LINGER);
    }

    // ---- closing ----

    /** A lane 0 write failure awaiting the peer's close on the surviving inbound lane. */
    private SessionError pendingWriteFailure;

    /**
     * Enters CLOSING and queues CONNECTION_CLOSE fr on every live outbound pipe; with fr
     * null, or without a live outbound pipe, closes the carriers at once. The first error
     * wins.
     */
    void closeWith(SessionError e, CloseFrame fr) {
        deadlines.changed(ProtocolTimeline.ALL);
        if (isClosing()) return;
        beginDrain();
        pendingWriteFailure = null;
        err = e;
        state = SessionState.CLOSING;
        for (Pipe p : pipes.all()) {
            p.endFirstRtt(CoreException.session(e));
            if (p.shape() != null) p.shape().cancelIntents();
        }
        endingW.wakeAll(outbox);
        failAllStreams();
        wakeAll();
        if (closeReceived) streams.startDrain();
        if (fr == null || !pipes.hasLiveOutbound()) {
            if (closeReceived) {
                // No pipe takes this side's close, but the peer's was read: the linger runs from
                // here, for the inbound ends and the application's reads of what came before it.
                startLinger();
                emitClosedEvent();
                checkLingerDone();
                return;
            }
            finishClose();
            return;
        }
        boolean holdForLanes = !e.remote() && (fr.app() || fr.code() == TransportError.NO_ERROR) && !closeCovered();
        life.closeQueued(fr, holdForLanes, now, idleTimeout());
        pipes.wakeWriters();
    }

    /**
     * Ends a session whose peer has not been heard from without CONNECTION_CLOSE: its carriers
     * close at once, as when the handshake times out. False when the peer was heard from or the
     * session is closing already.
     */
    public boolean abandon() {
        if (peerSeen || isClosing()) return false;
        closeWith(SessionError.of(SessionError.Kind.HANDSHAKE_TIMEOUT, false), null);
        return true;
    }

    /**
     * Ends a session whose bootstrap carrier failed its handshake before completion:
     * no CONNECTION_CLOSE, the carriers close at once, and nothing that
     * arrived before completion was processed. False when the session is closing already.
     */
    public boolean carrierHandshakeFailed(Throwable cause) {
        if (isClosing()) return false;
        closeWith(SessionError.handshakeFailed(cause), null);
        return true;
    }

    /**
     * Whether everything handed to the transport is covered for CONNECTION_CLOSE: the records it must not overtake are acknowledged and, in a multipath session, nothing
     * lost waits to be sent again while a pipe could carry it. Also once every inbound lane has
     * ended, since the acknowledgements could only arrive on one.
     */
    boolean closeCovered() {
        // Without a live inbound lane no acknowledgement can arrive: nothing more becomes covered.
        return pipes.inboundEnded() || (lanes.covered(path instanceof PathSession mp ? mp.retention : null) && (!pipes.hasLiveOutbound() || recoveryCovered()));
    }

    private boolean recoveryCovered() {
        return !feat.multipath() || (!tx.reinjectPending() && !ctl.pending());
    }

    /** Ends the close wait once {@link #closeCovered} holds; the writers then take CONNECTION_CLOSE. */
    void recheckCloseWait() {
        if (!life.closeWait() || !closeCovered()) return;
        endCloseWait();
    }

    private void endCloseWait() {
        if (!life.waitingLanes()) return;
        life.lanesDone(now);
        pipes.wakeWriters();
    }

    private void cancelAccepts() {
        if (closeReceived && state == SessionState.CLOSING) {
            streams.dropUnaccepted();
            checkLingerDone();
        }
    }

    /** Closes the session with an application error. */
    public void close(long code, byte[] reason) {
        cancelAccepts();
        CloseFrame f = CloseFrame.of(true, code, 0, reason);
        closeWith(SessionError.application(code, new String(f.reason(), java.nio.charset.StandardCharsets.UTF_8), false), f);
    }

    /** Closes after a failure inside the endpoint: INTERNAL_ERROR. */
    public void forceClose(Throwable cause) {
        closeTransport(SessionError.transport(TransportError.INTERNAL_ERROR, 0, "internal error", "", false));
    }

    /** Closes with a locally detected transport error. */
    void failLocal(WireException e) {
        closeTransport(SessionError.transport(e.code(), e.frameType(), e.reason(), e.details(), false));
    }

    void closeTransport(SessionError e) {
        String rs = e.details().isEmpty() ? e.reason() : e.reason() + "\n" + e.details();
        closeWith(e, CloseFrame.of(false, e.code(), e.frameType(), rs.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    /** Closes without CONNECTION_CLOSE; graceful shuts down the write sides and lingers. */
    void closeSilently(SessionError e, boolean graceful) {
        deadlines.changed(ProtocolTimeline.ALL);
        if (isClosing()) return;
        beginDrain();
        pendingWriteFailure = null;
        err = e;
        state = SessionState.CLOSING;
        for (Pipe p : pipes.all()) {
            p.endFirstRtt(CoreException.session(e));
            if (p.shape() != null) p.shape().cancelIntents();
        }
        endingW.wakeAll(outbox);
        failAllStreams();
        wakeAll();
        if (graceful) {
            pipes.shutdownOut();
            life.linger(Time.add(now, lingerTimeout()));
            emitClosedEvent();
            return;
        }
        finishClose();
    }

    /** Releases everything and enters CLOSED; the carriers are aborted. */
    void finishClose() { finishClose(false); }

    /**
     * Releases everything and enters CLOSED. graceful: the linger ended with every inbound pipe
     * (after this side's CONNECTION_CLOSE and FIN), so the carriers close without an abort; an
     * abort (a TCP RST) comes only from a close that did not linger or whose linger expired.
     */
    void finishClose(boolean graceful) {
        if (state == SessionState.CLOSED) return;
        if (!isClosing()) beginDrain();
        decideDrain(DrainOutcome.UNKNOWN);
        if (err != null && state != SessionState.CLOSING) failAllStreams();
        state = SessionState.CLOSED;
        streams.dropUnaccepted();
        for (Pipe p : pipes.all()) {
            p.endFirstRtt(err == null ? null : CoreException.session(err));
            if (p.shape() != null) p.shape().cancelIntents();
        }
        clearJoinSecrets();
        // The end first: what the pipes' release reports after it never reaches the event stream or the tracer.
        emitClosedEvent();
        if (graceful) pipes.closeAll(); else pipes.abortAll();
        path.closeTimers();
        if (path instanceof PathSession mp) mp.retention.close();
        pipes.releaseHistory();
        lanes.closeTimers();
        if (pacer != null) pacer.closeTimers();
        if (ack != null) ack.clearTimers();
        life.clearTimers();
        grace = Time.NEVER;
        closedW.wakeAll(outbox);
        handOffW.wakeAll(outbox);
        releaseAll();
        conn.releaseReservation();
        wakeAll();
    }

    void emitClosedEvent() {
        if (!life.markClosedEmitted()) return;
        emit(Event.closed(err));
    }

    // ---- events, actions, wake-ups ----

    void emit(Event e) {
        switch (e.kind()) {
            case PIPE_STATE, PIPE_HEALTH, PIPE_CLOSED, ESTABLISHED, CLOSED, EPOCH_COMMITTED -> capacity.changed();
            case PIPE_HOLD -> capacity.holdChanged(mp(), pipes.get(e.pipe()));
            default -> { }
        }
        if (quality != null && quality.floorSet() && (e.kind() == Event.Kind.PIPE_STATE || e.kind() == Event.Kind.PIPE_PRIORITY || e.kind() == Event.Kind.PIPE_HOLD)) quality.checkFloor();
        if (e.kind() == Event.Kind.PIPE_STATE) {
            path.wakePeerAttachedWaiters();
            if (state == SessionState.CLOSING) wakeHandOff();
        }
        outbox.event(e);
        if (e.kind() == Event.Kind.PIPE_STATE || e.kind() == Event.Kind.PIPE_HOLD) noteDatagramPath(); // the datagram pipe may have changed
    }

    /** The path datagram payload of a session datagram last reported (DATAGRAM_PATH). */
    private int datagramPath, datagramNative = -1;

    /** Reports a change of a session datagram's path datagram payload. */
    private void noteDatagramPath() {
        deadlines.changed(ProtocolTimeline.DATAGRAM | ProtocolTimeline.Reason.SHAPING.bit());
        if (!established) return;
        int v = dg.pathPayload(1), nativePayload = dg.nativePayload(1);
        if (v == datagramPath && nativePayload == datagramNative) return;
        datagramPath = v;
        datagramNative = nativePayload;
        emit(Event.datagramPath(v, nativePayload));
    }

    void act(Action a) {
        outbox.action(a);
    }

    /** Queues sig for delivery at the end of the driver's round. */
    void wake(Waiter w) {
        outbox.wake(w);
    }

    /** Queues every waiter of the session (close, GOAWAY). */
    void wakeAll() {
        streams.wakeObservers();
        streams.wakeWaiters();
        estW.wakeAll(outbox);
        if (path != null) path.wakePeerAttachedWaiters();
        if (path instanceof PathSession mp) mp.wakeEpochWaiters();
        ka.wakeAll();
        dg.wakeAll();
    }

    // ---- streams ----

    /** Remaining adapter lane allowance; application openers always take precedence. */
    public long nestedLaneAllowance() {
        if (!established || isClosing() || streams.openersWaiting(true)) return 0;
        return pipes.spreadable() ? peer.maxStreamsBidi / 2 : 0;
    }

    void failAllStreams() {
        packets.closeAll(CoreException.session(err));
        if (!closeReceived) streams.dropUnaccepted();
        streams.wakeObservers();
        send.wakeCapacity();
    }

    /** Drops every buffer of the session (CLOSED). */
    void releaseAll() {
        streams.releaseBuffers();
        dg.releaseAll();
        conn.clearBuffers();
        sched.clear();
        ctl.clear();
    }

    // ---- flow control ----

    /** Session credit is due: MAX_DATA goes out with the next control. */
    private void maxDataDue() {
        ctl.wantMaxData();
        pipes.wakeWriters();
    }

    // ---- input ----

    /**
     * Processes the complete records in data[pos, limit), read from an inbound lane, and
     * returns how many bytes it consumed; the caller keeps the rest (a partial record).
     * buf owns data; pieces of stream data may keep a reference to it.
     */
    public int receive(long pipeId, long lane, ReadBuf buf, java.nio.ByteBuffer data, int pos, int limit, long t) {
        return receive(pipeId, lane, buf, data, pos, limit, t, CarrierEarly.NONE);
    }

    /** Processes records whose carrier has identified the early-data provenance and its evidence. */
    public int receive(long pipeId, long lane, ReadBuf buf, java.nio.ByteBuffer data, int pos, int limit, long t,
                       CarrierEarly carrierEarly) {
        return receive(pipeId, lane, buf, data, null, pos, limit, t, carrierEarly);
    }

    /** Processes the byte carrier's owned ranges without joining them into a record buffer. */
    public int receive(long pipeId, long lane, ReceiveSpans spans, long t) {
        return receive(pipeId, lane, null, null, spans, 0, spans.size(), t, CarrierEarly.NONE);
    }

    private int receive(long pipeId, long lane, ReadBuf buf, java.nio.ByteBuffer data, ReceiveSpans spans,
                        int pos, int limit, long t, CarrierEarly carrierEarly) {
        setNow(t);
        if (handshaking(pipeId)) return limit - pos; // nothing read before Proven reaches the session
        path.pickInput();
        return rx.receive(pipes.get(pipeId), lane, buf, data, spans, pos, limit, now, carrierEarly);
    }

    /** Processes one message of a message-framed carrier. */
    public void receiveMessage(long pipeId, long lane, ReadBuf buf, java.nio.ByteBuffer data, int pos, int limit, long t) {
        setNow(t);
        if (handshaking(pipeId)) return; // nothing read before Proven reaches the session
        rx.receiveMessage(pipes.get(pipeId), lane, buf, data, pos, limit, now);
    }

    private boolean handshaking(long pipeId) {
        Pipe p = pipes.get(pipeId);
        return p != null && p.mp() != null && p.mp().handshaking();
    }

    /** A record was applied: acknowledgement, attachment liveness and the idle timer. */
    private void recorded(Pipe p, Pipe.InLane il, long posBytes, boolean elicit, boolean pipePing, boolean pingOnly, boolean traffic,
                          boolean activity) {
        deadlines.changed(ProtocolTimeline.RECORD);
        // A PIPE_PING alone in a quiet session is answered on its pipe pair only.
        boolean pairOnly = pingOnly && p.mp() != null && mp().pingAnsweredOnPair(p);
        if (ack != null && ack.onRecord(p, il, posBytes, elicit && !pairOnly, pipePing && !pairOnly, now)) pipes.wakeWriters();
        if (feat.peerQuality()) {
            var received = PeerQuality.incoming(p);
            received.receivedBytes(posBytes);
        }
        memberBytes(p, false, posBytes);
        if (traffic) p.traffic(now);
        if (p.mp() != null) mp().recorded(p, il, traffic);
        if (!feat.acked() || activity) ka.activity(now);
    }

    /** Applies one decoded frame. */
    void dispatch(Pipe p, io.zmux.internal.wire.Frame f, ReadBuf buf) throws WireException {
        boolean multi = feat.multipath();
        switch (f.kind) {
            case PADDING, TRANSPORT_PARAMETERS, PIPE_QUALITY -> { }
            case STREAM -> {
                if (!recv.onStream(f, buf) && !multi) charge();
            }
            case RESET_STREAM, RESET_STREAM_AT -> {
                if (!recv.onReset(f, f.kind == io.zmux.internal.wire.FrameKind.RESET_STREAM_AT) && !multi) charge();
            }
            case STOP_SENDING -> {
                Stream st = streams.lookup(f.streamId, Stream.isBidiId(f.streamId));
                if (st == null) return;
                if (!st.hasSend) {
                    throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "STOP_SENDING for a receive-only stream", "stream", st.id);
                }
                if (st.snd.stopped() && !multi && st.snd.state() != Stream.SEND_DATA_RECVD && st.snd.state() != Stream.SEND_RESET_RECVD) charge();
                send.onStopSending(st, f.code);
            }
            case MAX_DATA -> {
                if (conn.onMaxData(f.value, now)) {
                    pipes.wakeWriters();
                    send.wakeCapacity();
                } else if (!multi) {
                    charge();
                }
            }
            case MAX_STREAM_DATA -> {
                Stream st = streams.lookup(f.streamId, Stream.isBidiId(f.streamId));
                if (st == null) return;
                if (!st.hasSend) {
                    throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "MAX_STREAM_DATA for a receive-only stream", "stream", st.id);
                }
                if (!send.onSendCredit(st, f.value) && !multi && st.snd.state() < Stream.SEND_DATA_RECVD) charge();
            }
            case MAX_STREAMS -> {
                if (!streams.onMaxStreams(f.bidi, f.value) && !multi) charge();
            }
            case DATA_BLOCKED -> {
                if (f.value > conn.advertised()) {
                    throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "DATA_BLOCKED above the advertised limit", "value", f.value);
                }
                if (conn.onDataBlocked(f.value) && !multi) charge();
            }
            case STREAM_DATA_BLOCKED -> {
                if (!recv.onDataBlocked(f) && !multi) charge();
            }
            case STREAMS_BLOCKED -> {
                if (!streams.onStreamsBlocked(f.bidi, f.value) && !multi) charge();
            }
            case CONNECTION_CLOSE -> onClose(f);
            case DATAGRAM -> {
                dg.onFrame(f, flows, p.id, false);
                if (feat.flows()) pipes.wakeWriters();
            }
            case DATAGRAM_ACK -> dg.feedback().acknowledge(f, now);
            case PING -> ka.onPing(f, feat.multipath(), now);
            case GOAWAY -> onGoAway(f);
            case PRIORITY_UPDATE -> onPriorityUpdate(f);
            case PIPE_ACK -> onPipeAck(p, f);
            case PIPE_LANE -> throw WireException.protocol("PIPE_LANE out of place");
            case PIPE_PING -> {
                charge(); // Every PIPE_PING.
                path.onPathFrame(p, f);
            }
            case PIPE_ABANDON, PIPE_STATUS, SESSION_EPOCH -> path.onPathFrame(p, f);
        }
    }

    // The first local close remains the session verdict. A peer rejection arriving
    // during linger must still reach checked shutdown observers.
    private SessionError latePeerFailure;

    public SessionError shutdownError() {
        return latePeerFailure != null ? latePeerFailure : err;
    }

    /** A received CONNECTION_CLOSE. */
    void onClose(io.zmux.internal.wire.Frame f) {
        if (state == SessionState.CLOSED) return;
        String reason = new String(f.dataBytes(), java.nio.charset.StandardCharsets.UTF_8);
        SessionError e;
        if (f.application) {
            e = SessionError.application(f.code, reason, true);
        } else if (f.code == TransportError.IDLE_TIMEOUT) {
            e = new SessionError(SessionError.Kind.IDLE, f.code, f.errorFrameType, "", "", null, true);
        } else {
            int i = reason.lastIndexOf('\n');
            e = i < 0 ? SessionError.transport(f.code, f.errorFrameType, reason, "", true)
                    : SessionError.transport(f.code, f.errorFrameType, reason.substring(0, i), reason.substring(i + 1), true);
        }
        if (isClosing()) {
            if (e.code() != 0 && !err.remote() && err.kind() == SessionError.Kind.APPLICATION && latePeerFailure == null) {
                latePeerFailure = e;
            }
            return;
        }
        closeReceived = true;
        closeWith(e, CloseFrame.of(false, TransportError.NO_ERROR, 0, null));
    }

    /** The session ends by the peer's CONNECTION_CLOSE: what arrived before it is drained by the application's reads. */
    private boolean closeReceived;

    /**
     * Reports the end of an inbound lane: graceful (eof) or failed; partial when it ended
     * inside a record. The driver calls it after feeding every complete record it read.
     */
    public void pipeEnded(long pipeId, long lane, boolean graceful, boolean partial, Throwable cause, long t) {
        deadlines.changed(ProtocolTimeline.ALL);
        setNow(t);
        Pipe p = pipes.get(pipeId);
        if (p == null || p.in() == null) return;
        Pipe.InLane il = p.in().lane(lane);
        if (il == null || !rx.laneEnded(il)) return;
        if (ack != null && (!isClosing() || life.waitingLanes()) && ack.laneEnded(il)) pipes.wakeWriters();
        boolean earlyEnd = il.lane > 0 && il.rx.recs() <= 1;
        boolean allEnded = true;
        for (Pipe.InLane l : p.in().lanes) if (!l.rx.ended()) { allEnded = false; break; }
        if (allEnded) p.in().end();
        boolean failed = (!graceful || partial) && !earlyEnd;
        if (isClosing()) {
            // During the close wait a failed pipe is a failure as before: what it carried is reinjected.
            if (life.closeWait() && feat.multipath()) path.inboundEnded(p, failed, allEnded, cause);
            checkLingerDone();
            return;
        }
        if (pendingWriteFailure != null) {
            // The wait after the only carrier's write failure ends with the pipe's inbound side: a lane ending
            // while others still read keeps it, bounded by the linger.
            if (failed || allEnded) closeWith(pendingWriteFailure, null);
            return;
        }
        path.inboundEnded(p, failed, allEnded, cause);
    }

    /** The single pipe's inbound side ended. */
    private void singleInboundEnded(boolean failed, boolean allEnded, Throwable cause) {
        if (failed) {
            closeWith(SessionError.pipesLost(cause), null);
            return;
        }
        if (!allEnded) return;
        if (peerSeen && !feat.acked()) {
            closeSilently(SessionError.of(SessionError.Kind.IDLE, true), true);
            return;
        }
        closeWith(SessionError.pipesLost(null), null);
    }

    /** Reports a failed write on an outbound lane. */
    void pipeWriteFailed(long pipeId, long lane, Throwable cause) {
        deadlines.changed(ProtocolTimeline.ALL);
        if (isClosing()) {
            if (state == SessionState.CLOSING) {
                // During the close wait a failed pipe is a failure as before: what it carried is reinjected.
                if (life.closeWait() && feat.multipath()) path.outboundFailed(pipeId, cause);
                Pipe p = pipes.get(pipeId);
                if (p != null && p.out() != null && !p.out().failed()) { p.out().fail(); pipes.changed(); }
                checkLingerDone();
                wakeHandOff();
            }
            return;
        }
        if (lane > 0) {
            Pipe p = pipes.get(pipeId);
            if (p != null && p.out() != null) {
                Pipe.OutLane ol = p.out().lane(lane);
                if (ol != null && !ol.st.confirmed()) {
                    lanes.refused(p, ol);
                    return;
                }
            }
        }
        if (lane == 0 && peerSeen && !feat.multipath()) {
            Pipe p = pipes.get(pipeId);
            if (p != null && p.out() != null && p.in() != null && !p.in().first().rx.ended()) {
                if (pendingWriteFailure == null) {
                    p.out().fail();
                    pipes.changed();
                    pendingWriteFailure = SessionError.pipesLost(cause);
                    p.endFirstRtt(CoreException.session(pendingWriteFailure));
                    life.linger(Time.add(now, lingerTimeout()));
                }
                return;
            }
        }
        path.outboundFailed(pipeId, cause);
    }

    // ---- output ----

    /** The write batch. */
    public static final int DEFAULT_BATCH = 256 << 10;

    /**
     * Fills b with records for the outbound lane, at most max bytes; false when nothing
     * is due. The driver writes the batch and reports it with {@link #writeDone}.
     */
    public boolean pollTransmit(long pipeId, long lane, Batch b, int max, long t) {
        beginShapingTurn(t);
        return pollReady(pipeId, lane, b, max, 0, t, null);
    }

    /** Claims ready work and samples the carrier only after the lane can build a batch. */
    public boolean pollReady(long pipeId, long lane, Batch b, int max, int recordWorkspace, long t, java.util.function.LongSupplier unsent) {
        setNow(t);
        boolean exhausted = dg.exhausted();
        boolean written = tx.poll(pipeId, lane, b, max, recordWorkspace, t, unsent);
        if (written) {
            deadlines.changed(ProtocolTimeline.RECORD);
            if (exhausted != dg.exhausted()) noteDatagramPath();
        } else if (path instanceof PathSession || pipes.shaping() != null) {
            deadlines.changed(ProtocolTimeline.Reason.CUSTOM_PICK.bit() | ProtocolTimeline.Reason.SHAPING.bit());
        }
        return written;
    }

    /** The carrier of pipe's lane shut its write side (after CONNECTION_CLOSE: the close is handed off). */
    public void outputShut(long pipeId, long lane, long t) {
        deadlines.changed(ProtocolTimeline.ALL);
        setNow(t);
        tx.outputShut(pipeId, lane);
        if (state == SessionState.CLOSING) {
            wakeHandOff();
            checkLingerDone();
        }
    }

    public void writeProgress(Batch b, int prefix, long t) {
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
        setNow(t);
        b.progress(tx, pipes.shaping(), prefix, false);
    }

    public void writeDone(Batch b, Throwable cause, long t) {
        writeDone(b, cause == null ? b.bytes() : 0, cause, t);
    }

    public void writeDone(Batch b, int confirmed, Throwable cause, long t) {
        deadlines.changed(ProtocolTimeline.PATH | ProtocolTimeline.Reason.LIFE.bit() | ProtocolTimeline.Reason.SHAPING.bit());
        setNow(t);
        Pipe p = pipes.get(b.pipe());
        Pipe.OutLane current = p == null || p.out() == null ? null : p.out().lane(b.lane());
        if (current != null && current == b.owner() && p.member().rotating()) {
            memberBytes(p, true, b.tally(confirmed).bytes());
        }
        boolean lost = tx.written(b, confirmed, cause == null, now);
        if (lost && (!feat.multipath() || (isClosing() && !life.closeWait()))) decideDrain(DrainOutcome.UNKNOWN);
        if (cause == null && b.pipe() == 0 && b.lane() == 0 && !paramsWritten && pipes.paramsWhole()) paramsWritten();
        if (cause != null && current != b.owner()) return;
        if (cause != null) pipeWriteFailed(b.pipe(), b.lane(), cause);
        if (state == SessionState.CLOSING) wakeHandOff();
    }

    /**
     * The carrier's unsent count of an outbound lane as the driver queried it (outside the
     * core), -1 when the adapter reports none.
     */
    public void unsentReported(long pipeId, long lane, long unsent) {
        tx.setUnsent(pipeId, lane, unsent);
        deadlines.changed(ProtocolTimeline.Reason.PREFIX_REPAIR.bit());
    }

    /**
     * records &times; lost / sent rounded up for non-negative counts and sent &gt; 0, exact and
     * without overflowing the product; Long.MAX_VALUE when the quotient does not fit.
     */
    static long lostRecords(long lost, long records, long sent) {
        long n = lost * records;
        if (Math.multiplyHigh(lost, records) == 0 && n >= 0) return Math.ceilDiv(n, sent);
        java.math.BigInteger q = java.math.BigInteger.valueOf(lost).multiply(java.math.BigInteger.valueOf(records))
                .add(java.math.BigInteger.valueOf(sent - 1)).divide(java.math.BigInteger.valueOf(sent));
        return q.bitLength() < 64 ? q.longValue() : Long.MAX_VALUE;
    }

    private void startLinger() {
        life.linger(Time.add(now, lingerTimeout()));
        if (closeReceived && streams.unreadHeld()) life.startReads(now, idleTimeout());
    }

    /** Starts the linger timer once CONNECTION_CLOSE was handed to every live outbound pipe. */
    void closeSentOn() {
        if (!pipes.closeSentEverywhere()) return;
        pipes.shutdownOut();
        lingerOnHandOff = !pipes.closeWritten();
        life.closeSent();
        if (!lingerOnHandOff) startLinger();
        emitClosedEvent();
        checkLingerDone();
    }

    private boolean carriersDone;

    /** Advances the physical linger and enters CLOSED once the application drain also ends. */
    void checkLingerDone() {
        if (state != SessionState.CLOSING) return;
        if (carriersDone) {
            if (!streams.unreadHeld()) finishClose();
            return;
        }
        // The physical carrier can close while the accepted streams retain their unread data.
        pipes.endLingeringPipes();
        if (life.closePending()) {
            // A pipe that failed is no longer waited for.
            recheckCloseWait();
            if (!life.waitingLanes()) closeSentOn();
            return;
        }
        // The carriers close once the peer ended its directions and this side's write sides are
        // shut (FIN or close_notify out, not only requested); the linger timer bounds the wait.
        if (!pipes.inboundEnded()) return;
        // After the peer's close, what arrived before it stays readable while the application
        // reads it, within the read drain: the peer's close follows its data.
        if (closeReceived && streams.unreadHeld()) return;
        // Shutdown of any remaining write lanes shares the carrier linger.
        if (pipes.closeShut()) finishClose(true);
    }

    // ---- pipes ----

    /** Records whether a carrier half accepts bytes now. */
    public void setWritable(long pipeId, long lane, boolean writable, long t) {
        setWriteReadiness(pipeId, lane, writable ? WriteReadiness.READY : WriteReadiness.REFUSED, t);
    }

    /** Reports the cause of a dispatch hold separately from carrier refusal. */
    public void setWriteReadiness(long pipeId, long lane, WriteReadiness readiness, long t) {
        deadlines.changed(ProtocolTimeline.PATH);
        setNow(t);
        tx.setWriteReadiness(pipeId, lane, readiness, t);
    }

    /** The protocol's pipe state names (out, in), or null when unknown. */
    public PipeInfo.States pipeState(long id) {
        Pipe p = pipes.get(id);
        if (p == null) return null;
        return path.pipeState(p);
    }

    /** Where a local join stands. */
    public enum JoinProgress { CONFIRMED, PENDING, GONE }

    /** Whether the join of pipe id is confirmed, still pending, or ended without confirmation. */
    public JoinProgress joinProgress(long id) {
        Pipe p = pipes.get(id);
        return p == null ? JoinProgress.GONE : path.joinProgress(p);
    }

    /** Captures both directions of a live or retiring attachment without querying the carrier. */
    public io.zmux.PipeHealth pipeHealth(long id) {
        Pipe pipe = pipes.get(id);
        return pipe == null ? null : pipeHealth(pipe);
    }

    io.zmux.PipeHealth pipeHealth(Pipe pipe) {
        if (path instanceof PathSession mp) {
            io.zmux.PipeHealth snapshot = pipe.mp().projection.snapshot();
            if (snapshot == null) snapshot = mp.syncHealth(pipe);
            var joined = snapshot.joinedAt();
            var age = joined.isEmpty() ? java.time.Duration.ZERO : HealthProjection.sinceJoin(now, joined.getAsLong());
            return new io.zmux.PipeHealth(snapshot.seq(), snapshot.send(), snapshot.receive(), snapshot.peerAttached(),
                    joined, snapshot.attachedAt(), age, snapshot.failure());
        }
        var ended = new io.zmux.DirectionHealth(io.zmux.DirectionHealth.State.ENDED,
                io.zmux.DirectionHealth.Reason.SESSION_CLOSING, now, false, false,
                java.util.OptionalLong.empty(), 0, io.zmux.DirectionHealth.ProofKind.NONE);
        var since = establishedAt == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(establishedAt);
        var active = new io.zmux.DirectionHealth(established ? io.zmux.DirectionHealth.State.USABLE : io.zmux.DirectionHealth.State.JOINING,
                established ? io.zmux.DirectionHealth.Reason.PROGRESS : io.zmux.DirectionHealth.Reason.AWAIT_ATTACHMENT,
                since.orElse(start), established, established, since, 0, io.zmux.DirectionHealth.ProofKind.NONE);
        var send = pipe.out() == null ? HealthProjection.ABSENT : isClosing() || pipe.out().failed() ? ended : active;
        var receive = pipe.in() == null ? HealthProjection.ABSENT : isClosing() ? ended : active;
        return new io.zmux.PipeHealth(0, send, receive, established, since, since,
                since.isEmpty() ? java.time.Duration.ZERO : HealthProjection.sinceJoin(now, since.getAsLong()), null);
    }

    /** Asks the probe owner for evidence to settle this attachment in its current observation interval. */
    public void observeStability(long id) {
        Pipe pipe = pipes.get(id);
        if (pipe != null && path instanceof PathSession mp) mp.observeStability(pipe);
    }

    public int pipeVersion() { return pipes.version(); }

    /** Aggregate of a pool member's pipe health and directions. */
    public record PipeGroup(boolean alive, boolean usable, boolean settled, boolean outbound, boolean inbound) {}

    /** A pool member's state on one owner turn. */
    public PipeGroup pipeGroup(long[] ids) {
        boolean alive = true, usable = true, settled = true, outbound = false, inbound = false;
        for (long id : ids) {
            Pipe pipe = pipes.get(id);
            if (pipe == null) return new PipeGroup(false, false, false, false, false);
            var h = pipeHealth(pipe);
            alive &= h.alive();
            usable &= !pipe.held() && h.usable();
            settled &= !pipe.held() && h.settled();
            outbound |= h.send().state() != io.zmux.DirectionHealth.State.ABSENT;
            inbound |= h.receive().state() != io.zmux.DirectionHealth.State.ABSENT;
        }
        return new PipeGroup(alive, usable, settled, outbound, inbound);
    }

    /** Whether a pipe is ready to carry new data on all its directions. */
    public boolean pipeUsable(long id) {
        Pipe p = pipes.get(id);
        return p != null && !isClosing() && path.pipeUsable(p);
    }

    /** Whether the peer is known to hold pipe id (see {@link PathLayer#peerAttached}); false once it is gone. */
    public boolean pipePeerAttached(long id) {
        Pipe p = pipes.get(id);
        return p != null && (p.mp() == null || !p.mp().health.retired()) && path.peerAttached(p);
    }

    /**
     * One attempt of a wait for the peer to attach pipe id: true when it has, null after
     * registering sig; throws once the pipe is gone (INVALID) or the session ended.
     */
    public Boolean waitPeerAttached(long id, Waiter sig) throws CoreException {
        Pipe p = pipes.get(id);
        if (p == null || (p.mp() != null && p.mp().health.retired())) throw CoreException.of(CoreException.Reason.INVALID);
        if (path.peerAttached(p)) return Boolean.TRUE;
        // A pipe that failed, closed or is draining is gone for the wait: its retirement may
        // wait for a peer that never learns of it.
        if (p.mp() != null && p.mp().ended(p.out() != null)) {
            throw CoreException.of(CoreException.Reason.INVALID);
        }
        if (err != null) throw CoreException.session(err);
        path.waitPeerAttached(sig);
        return null;
    }

    public void cancelPeerAttachedWait(Waiter sig) { path.cancelPeerAttachedWait(sig); }

    /**
     * One attempt of a wait for the local hold of pipe id to settle: true once it has, false after registering
     * sig. gen[0] is the generation of the hold waited for, 0 on the first attempt.
     *
     * @throws CoreException INVALID once the pipe failed, is going away or unknown, PIPE_NOT_HELD when this end's hold
     *     is not in force or was released since the first attempt, SESSION once the session ended
     */
    public boolean waitHeld(long id, long[] gen, Waiter sig) throws CoreException {
        if (err != null) throw CoreException.session(err);
        if (!(path instanceof PathSession mp)) throw CoreException.pipeNotHeld(id);
        return mp.holdSettle.attempt(id, gen, sig);
    }

    public void cancelHeldWait(long id, Waiter sig) {
        if (path instanceof PathSession mp) mp.holdSettle.cancel(id, sig);
    }

    /** One attempt of a wait for pipe id to be removed: true once it is, false after registering sig. */
    public boolean waitPipeRemoved(long id, Waiter sig) {
        Pipe p = pipes.get(id);
        if (p == null || (p.mp() != null && p.mp().health.retired())) return true;
        pipes.waitRemoved(sig);
        return false;
    }

    public void cancelPipeRemovedWait(Waiter sig) { pipes.cancelRemovedWait(sig); }

    private static io.zmux.PipeStats.SettingSource settingSource(Attach a, boolean local, boolean peerRequest) {
        if (a == null) return io.zmux.PipeStats.SettingSource.DEFAULT;
        return local ? io.zmux.PipeStats.SettingSource.LOCAL
                : peerRequest ? io.zmux.PipeStats.SettingSource.PEER : io.zmux.PipeStats.SettingSource.DEFAULT;
    }

    private static java.time.Duration nanos(long n) {
        return java.time.Duration.ofNanos(Math.max(0, n));
    }

    /** The RTT estimate of pipe p's outbound direction: {smoothed, min, variation, latest}, null without a sample; src[0] its source. */
    private long[] rttOf(Pipe p, io.zmux.PipeStats.RttSource[] src) {
        if (p.out() == null) return null;
        RttEstimator r = p.out().snd.rtt();
        long[] v = r.has() ? new long[] {r.smoothed(), r.min(), r.rttvar(), r.latest()} : null;
        src[0] = v != null ? io.zmux.PipeStats.RttSource.ACK : null;
        if (p.mp() == null && tuner.carrierMinRtt() >= 0) {
            if (v == null) v = new long[] {tuner.carrierMinRtt(), tuner.carrierMinRtt(), -1, tuner.carrierMinRtt()};
            v[1] = tuner.carrierMinRtt();
            src[0] = io.zmux.PipeStats.RttSource.KERNEL;
        }
        if (p.mp() == null && v == null && ka.hasRtt()) {
            v = new long[] {ka.lastRtt(), ka.lastRtt(), -1, ka.lastRtt()};
            src[0] = io.zmux.PipeStats.RttSource.PING;
        }
        long minimum = tuner.reportedMinimum();
        if (p.mp() == null && tuner.carrierMinRtt() < 0 && minimum >= 0 && (v == null || minimum < v[1])) {
            if (v == null) v = new long[] {minimum, minimum, -1, minimum};
            v[1] = minimum;
            src[0] = io.zmux.PipeStats.RttSource.CREDIT_LOOP;
        }
        return v;
    }

    /** The latest RTT sample of pipe p's outbound direction and when it was taken, from the source that gave the estimate; null before one. */
    private long[] latestRttOf(Pipe p) {
        if (p.out() == null) return null;
        RttEstimator r = p.out().snd.rtt();
        if (r.has()) return new long[] {r.latest(), r.sampledAt()};
        if (p.mp() == null && ka.hasRtt()) return new long[] {ka.lastRtt(), ka.lastRttAt()};
        return null;
    }

    /**
     * The statistics of attachment id, at snapshotTime of the core's clock,
     * whose {@link System#nanoTime()} reading is nanoTime; null once it is missing or retired.
     */
    public io.zmux.PipeStats pipeStats(long id, long snapshotTime, long nanoTime) {
        Pipe p = pipes.get(id);
        if (p == null) return null;
        PipeInfo.States state = path.pipeState(p);
        Attach a = p.mp();
        boolean acks = a != null || feat.pipeAck();
        long sent = 0, received = 0, recordsIn = 0, acked = 0, recordsOut = 0, inflight = 0, lost = 0;
        double rate = 0;
        long unsent = -1;
        boolean writable = false;
        long lanesOut = 0, lanesIn = 0;
        long lanesRefused = 0;
        if (p.out() != null) {
            for (Pipe.OutLane l : p.out().lanes) {
                sent += l.tx.pos();
                if (l.tx.unsent() >= 0) unsent = Math.max(unsent, 0) + l.tx.unsent();
            }
            lanesOut = p.out().lanes.size();
            lanesRefused = p.out().lanesRefused();
            acked = p.out().snd.cum();
            lost = p.out().bytesLost();
            recordsOut = p.out().records();
            inflight = p.out().snd.so() - Math.min(p.out().snd.so(), acked);
            rate = p.out().snd.re().value();
            writable = PathMetrics.streamOpen(p);
        }
        if (p.in() != null) {
            for (Pipe.InLane l : p.in().lanes) { received += l.rx.pos(); recordsIn += l.rx.recs(); }
            lanesIn = p.in().lanes.size();
        }
        var lanes = lanesOut > 1 || lanesIn > 1 ? laneStats(p, acks) : java.util.List.<io.zmux.PipeStats.LaneStats>of();
        var src = new io.zmux.PipeStats.RttSource[1];
        long[] rtt = rttOf(p, src);
        long[] latest = latestRttOf(p);
        boolean eligible = false, saturated = false;
        if (a != null && p.out() != null) {
            Tiers.Gate g = mp().tiers.buildGate();
            if (g != null) {
                eligible = mp().tiers.admits(g, p);
                int tier = g.tierOf(p);
                saturated = eligible && tier >= 0 && tier <= g.last() && g.tiers.get(tier).sat();
            }
        }
        long until = a != null ? mp().probation.probationEnd(p) : Long.MIN_VALUE;
        io.zmux.PipeStats.PeerRequest peer = a != null && a.tier.hasPeerRequest()
                ? new io.zmux.PipeStats.PeerRequest(a.tier.peerPrio(), a.tier.peerStandby()) : null;
        boolean peerRequest = peer != null;
        boolean outLive = acks && p.out() != null;
        boolean live = state.out() == PipeInfo.Out.ACTIVE || state.out() == PipeInfo.Out.SUSPECT || state.in() == PipeInfo.In.OPEN;
        long attachedAt = a == null ? start : a.joining.attachedAt();
        long epoch = id == 0 ? 0 : a == null ? -1 : a.joining.joinedEpoch();
        // The policy allows two epoch periods for an attachment before replacement.
        long replaceBy = a == null || epoch < 0 ? Time.NEVER : Time.add(attachedAt, Time.mul(cfg.epochs().period(), 2));
        Shaping sh = pipes.shaping();
        boolean hasReplaceBy = replaceBy != Time.NEVER;
        boolean hasProbationUntil = until != Long.MIN_VALUE && until < Time.NEVER / 2;
        return new io.zmux.internal.diag.PipeSnapshot(io.zmux.PipeId.of(id), p.member() == null ? null : p.member().id(), io.zmux.internal.join.Mode.record(pipeMode(id)), a == null ? initiator() : a.joinerLocal,
                a == null ? 0 : a.fate, p.label(), p.carrier(), p.variant(),
                state.out().toPublic(), state.in().toPublic(),
                nanos(Time.sub(snapshotTime, attachedAt)),
                epoch < 0 ? -1 : epoch, hasReplaceBy, hasReplaceBy ? nanoTime + Time.sub(replaceBy, snapshotTime) : 0,
                path.peerAttached(p), p.holdLocal(), p.holdPeer(), a != null && p.holdLocal() && a.hold.settled(),
                a == null ? 0 : a.health.suspects(), a == null ? 0 : a.health.failures(),
                a == null || a.health.failCode() < 0 ? null : new io.zmux.PipeStats.Failure(a.health.failCode(), p.receipt.failure()),
                a == null ? 0 : a.effPrio(), settingSource(a, a != null && a.tier.sendPrio() != null, peerRequest),
                a != null && a.effStandby(), settingSource(a, a != null && a.tier.sendStandby() != null, peerRequest),
                a == null ? 0 : a.tier.recvPrio(), a != null && a.tier.recvStandby(), a == null ? 0 : a.tier.statusSeq(),
                peer,
                a == null ? 1 : a.tier.weight(),
                hasProbationUntil, hasProbationUntil ? nanoTime + Time.sub(until, snapshotTime) : 0,
                a != null && a.prob.probOn(), a != null && a.prob.reval(), eligible, writable, saturated,
                src[0], rtt == null ? null : nanos(rtt[0]), rtt == null ? null : nanos(rtt[1]),
                rtt == null || rtt[2] < 0 ? null : nanos(rtt[2]),
                latest == null ? null : nanos(latest[0]), latest == null ? null : nanos(Time.sub(snapshotTime, latest[1])),
                a == null || p.out() == null ? null : nanos(mp().metrics.owd(p)),
                outLive, outLive ? (long) rate : 0,
                // queued_bytes: the carrier's part of Q_p only, absent where no lane's adapter reports a count.
                unsent < 0 ? -1 : unsent,
                unsent < 0 || !outLive || !(rate > 0) ? null : nanos((long) Math.min(Time.NEVER / 2.0, unsent / rate * Time.SECOND)),
                outLive ? inflight : 0, sent, received,
                outLive ? acked : 0, recordsOut, recordsIn,
                a == null ? 0 : a.ret.reinjectedBytes(),
                outLive ? lost : 0,
                outLive && sent != 0 ? lostRecords(lost, recordsOut, sent) : 0,
                null,
                a == null ? 0 : a.ret.oppBytes(), a == null ? 0 : a.ret.redundantBytes(),
                a == null ? 0 : a.ret.duplicateBytes(), a == null ? 0 : a.health.pingsSent(), a == null ? 0 : a.health.pingsAnswered(),
                a == null || p.out() == null ? null : nanos(Time.sub(snapshotTime, a.link.lastAdvance())),
                a == null || p.in() == null ? null : nanos(Time.sub(snapshotTime, a.link.lastRecord())),
                live ? nanos(Time.sub(snapshotTime, Math.max(p.lastTraffic(), a == null ? start : a.link.liveAt()))) : null,
                lanesOut, lanesIn, lanesRefused, lanes, p.injectionStats(), p.recordSplits(), p.recordSplitRejectedOverheadLimit(),
                sh == null ? java.util.Map.of() : sh.pipeAccounts(p, false), sh == null ? java.util.Map.of() : sh.pipeAccounts(p, true),
                sh == null ? 0 : sh.pipeClipped(p));
    }

    /** Per-lane statistics of a pipe with more than one lane in either direction, ordered by lane number. */
    private static java.util.List<io.zmux.PipeStats.LaneStats> laneStats(Pipe p, boolean acks) {
        var lanes = new java.util.ArrayList<io.zmux.PipeStats.LaneStats>();
        if (p.out() != null) {
            for (Pipe.OutLane ol : p.out().lanes) {
                Pipe.InLane il = p.in() == null ? null : p.in().lane(ol.lane);
                lanes.add(new io.zmux.PipeStats.LaneStats(ol.lane, java.util.OptionalLong.of(ol.tx.pos()),
                        acks ? java.util.OptionalLong.of(ol.ack.acked()) : java.util.OptionalLong.empty(),
                        il == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(il.rx.pos())));
            }
        }
        if (p.in() != null) {
            for (Pipe.InLane il : p.in().lanes) {
                if (p.out() == null || p.out().lane(il.lane) == null) {
                    lanes.add(new io.zmux.PipeStats.LaneStats(il.lane, java.util.OptionalLong.empty(),
                            java.util.OptionalLong.empty(), java.util.OptionalLong.of(il.rx.pos())));
                }
            }
            // Inbound lanes can arrive out of order or have nonconsecutive numbers.
            lanes.sort(java.util.Comparator.comparingLong(io.zmux.PipeStats.LaneStats::lane));
        }
        return lanes;
    }

    // ---- timers ----

    /** The earliest registered protocol deadline, or {@link Time#NEVER}. */
    public long nextTimeout() { return deadlines.earliest(); }

    /** Runs the shaping feedback that was queued before this owner turn. */
    public void beginShapingTurn(long t) {
        setNow(t);
        if (pipes.shaping() != null) pipes.shaping().beginTurn();
    }

    public boolean shapingTurnPending() {
        return pipes.shaping() != null && pipes.shaping().feedbackPending();
    }

    /** Applies the owner's input changes to the deadline index before parking. */
    public void refreshDeadlines() {
        long enabled;
        if (state == SessionState.CLOSED) enabled = 0;
        else if (pendingWriteFailure != null) enabled = ProtocolTimeline.Reason.LIFE.bit();
        else if (isClosing()) enabled = ProtocolTimeline.Reason.LIFE.bit() | (life.closeWait() ? ProtocolTimeline.DRAIN : 0);
        else enabled = ProtocolTimeline.ALL;
        deadlines.refresh(enabled);
    }

    private long protocolDeadline(ProtocolTimeline.Reason reason) {
        return switch (reason) {
            case LIFE -> life.deadline();
            case LANE -> lanes.deadline();
            case RESUME -> state == SessionState.SUSPENDED ? grace : Time.NEVER;
            case KEEPALIVE -> ka.deadline(established && state != SessionState.SUSPENDED);
            case ACK -> ack == null ? Time.NEVER : ack.deadline();
            case PACING -> pacer == null ? Time.NEVER : pacer.deadline(!sched.isEmpty()
                    || (path instanceof PathSession mp && mp.retention.hasPrefixWork()));
            case QUALITY -> Math.min(peerQuality == null ? Time.NEVER : peerQuality.deadline(),
                    ack == null || quality == null ? Time.NEVER : quality.timers(now, false));
            case SHAPING -> pipes.shaping() == null ? Time.NEVER : pipes.shaping().deadline();
            case DATAGRAM_HOLD -> dg.heldDeadline();
            case DATAGRAM_SEND -> dg.sendDeadline();
            case DATAGRAM_FEEDBACK -> {
                long at = nextDatagramAck();
                yield at > now ? at : Time.NEVER;
            }
            default -> path instanceof PathSession mp ? mp.protocolDeadline(reason, now) : Time.NEVER;
        };
    }

    long deadlineVisits() { return deadlines.visits(); }

    /** Check all due reasons, including those overtaken by a local send timer. */
    public boolean inputTimeoutDue(long t) {
        refreshDeadlines();
        long due = deadlines.dueReasons(t);
        return (due & ProtocolTimeline.INPUT) != 0
                || ((due & ProtocolTimeline.Reason.LIFE.bit()) != 0 && life.inputDue(t))
                || ((due & ProtocolTimeline.Reason.KEEPALIVE.bit()) != 0
                    && ka.inputDeadline(established && state != SessionState.SUSPENDED) <= t);
    }

    /** Drains chained deadlines at equality in protocol order. */
    public void handleTimeout(long t) {
        refreshDeadlines();
        deadlines.beginDispatch();
        boolean first = true;
        do {
            long due = deadlines.dueReasons(t);
            long stalled = deadlines.recordDispatch(due);
            for (long rest = stalled; rest != 0; rest &= rest - 1) {
                emit(Event.stalledDeadline(ProtocolTimeline.reasonAt(Long.numberOfTrailingZeros(rest))));
            }
            if (!first && due == stalled) break;
            first = false;
            applyTimeout(t);
            deadlines.changed(ProtocolTimeline.ALL);
            refreshDeadlines();
        } while (nextTimeout() != Time.NEVER && nextTimeout() <= t);
    }

    private void applyTimeout(long t) {
        setNow(t);
        path.pickInput();
        if (state == SessionState.CLOSED) return;
        if (pendingWriteFailure != null) {
            if (life.lingerDue(t)) closeWith(pendingWriteFailure, null);
            return;
        }
        if (life.handshakeDue(t)) {
            if (!established && !isClosing()) {
                closeWith(SessionError.of(SessionError.Kind.HANDSHAKE_TIMEOUT, false), null);
                return;
            }
        }
        if (life.inactivityDue(t) && path instanceof PathSession mp && mp.health.closeRecoveryPending()) {
            life.awaitRecovery();
        }
        if (life.handOffDue(t)) endClose();
        if (life.readsCheckDue(t)) checkLingerDone();
        if (state == SessionState.CLOSED) return;
        if (life.readsExpired(t)) {
            finishClose();
            return;
        }
        if (life.lingerDue(t)) {
            if (life.drainingReads(t) && streams.unreadHeld()) {
                pipes.abortAll();
                carriersDone = true;
                return;
            }
            finishClose();
            return;
        }
        if (life.laneWaitDue(t)) {
            pipes.wakeWriters();
        }
        if (isClosing()) {
            if (life.closeWait()) closeWaitTimeout(t);
            return;
        }
        lanes.onTimeout(t);
        if (state == SessionState.SUSPENDED && grace != Time.NEVER && t >= grace) {
            // Grace expiry: CONNECTION_CLOSE on any live outbound pipe, otherwise a local close.
            grace = Time.NEVER;
            closeWith(new SessionError(SessionError.Kind.RESUME_TIMEOUT, TransportError.RESUME_TIMEOUT, 0, "", "",
                    mp().resume.cause(), false), CloseFrame.of(false, TransportError.RESUME_TIMEOUT, 0, null));
            return;
        }
        if (ka.onTimeout(t, established && state != SessionState.SUSPENDED)) {
            idleExpired();
            return;
        }
        if (ack != null && ack.onTimeout(now)) pipes.wakeWriters();
        if (pacer != null) pacer.onTimeout(t);
        path.onTimeout(t);
        dg.expireHeld(t);
        dg.expireSend(t);
        if (nextDatagramAck() <= now) pipes.wakeWriters();
        if (peerQuality != null) peerQuality.expire(t);
        if (ack != null && quality != null) quality.timers(t, true);
        if (pipes.shaping() != null) pipes.shaping().timeout(t);
    }

    private void closeWaitTimeout(long t) {
        if (ack != null && ack.onTimeout(now)) pipes.wakeWriters();
        if (pacer != null) pacer.onTimeout(t);
        path.onTimeout(t);
        lanes.onTimeout(t);
        checkLingerDone();
    }

    /** Closes on the idle timeout. */
    void idleExpired() {
        SessionError e = SessionError.of(SessionError.Kind.IDLE, false);
        if (feat.acked()) closeWith(e, CloseFrame.of(false, TransportError.IDLE_TIMEOUT, 0, null));
        else closeSilently(e, true);
    }

    // ---- pipe acknowledgement and pacing ----

    /** The largest smoothed RTT over outbound pipes with a sample. */
    OptionalLong srttMax() {
        return path.srttMax();
    }

    /**
     * Test seam: publishes a scripted delivery window of an outbound pipe, of unknown load, as the acknowledgement path
     * publishes a closed one. No-op for a pipe without an outbound direction or an empty window.
     */
    public void recordDelivery(long pipeId, long start, long end, long bytes) {
        Pipe pipe = pipes.get(pipeId);
        if (pipe == null || pipe.out() == null || end <= start || ack == null) return;
        ack.publishDelivery(pipe, start, end, end - start, bytes, io.zmux.PeerReceiveQuality.Load.UNKNOWN, false);
    }

    /**
     * Test seam: records a scripted delivery window of an outbound pipe classified by the session's state, as a window
     * closing now without limited batches would be. No-op for a pipe without an outbound direction or an empty window.
     */
    public void recordClassifiedDelivery(long pipeId, long start, long end, long bytes) {
        Pipe pipe = pipes.get(pipeId);
        if (pipe == null || pipe.out() == null || end <= start || ack == null) return;
        ack.publishScripted(pipe, start, end, bytes);
    }

    /** Processes a PIPE_ACK. */
    private final io.zmux.internal.wire.Frame.AckEntries ackIt = new io.zmux.internal.wire.Frame.AckEntries();

    void onPipeAck(Pipe received, io.zmux.internal.wire.Frame f) throws WireException {
        if (ack != null) ack.receiving(f.hasAckTime, f.ackTime);
        path.onPipeAck(received, f.entries(ackIt));
    }

    private final class AckPort implements AckEngine.Port {
        private final StreamScheduler.Iter deliveryStreams = new StreamScheduler.Iter();
        @Override public void activity() {
            deadlines.changed(ProtocolTimeline.Reason.KEEPALIVE.bit());
            ka.activity(now);
        }
        @Override public void rttSampled(Pipe pipe, long min) {
            tuner.loopRtt(min, now);
            if (performanceFeedback != null && pipe.mp() != null && pipe.out() != null) {
                var health = pipe.mp().projection.snapshot();
                if (health != null) pipe.out().snd.quality(health.send(), now, cfg).currentRtt()
                        .ifPresent(sample -> performanceFeedback.record(pipe.member().id(), sample.sampledAt(),
                                sample.validUntil(), sample.rtt(), 0));
            }
            if (pipe.mp() != null) {
                mp().health.refreshSilence(pipe);
                deadlines.changed(ProtocolTimeline.Reason.HEALTH.bit());
            }
        }
        @Override public void deliveryClosed(Pipe pipe) {
            // A backlogged window is capacity evidence for the member's carrier.
            if (performanceFeedback == null || pipe.mp() == null
                    || pipe.out().snd.deliveryLoad() != io.zmux.PeerReceiveQuality.Load.BACKLOGGED) return;
            var health = pipe.mp().projection.snapshot();
            if (health == null) return;
            pipe.out().snd.quality(health.send(), now, cfg).delivery().ifPresent(rate ->
                    performanceFeedback.record(pipe.member().id(), rate.end(), rate.validUntil(), null, (long) rate.bytesPerSecond()));
        }

        @Override public boolean peerAttached(Pipe pipe) { return path.peerAttached(pipe); }

        @Override public long deliveryTopology() { return path instanceof PathSession ps ? ps.health.stateGen() : 0; }

        @Override public boolean connCreditHolds() { return conn.sent() >= conn.sendMax() && unsentData(); }

        @Override public boolean unsentData() {
            var streams = deliveryStreams.reset(sched);
            for (Stream stream = streams.next(); stream != null; stream = streams.next()) {
                if (stream.unsent() > 0) return true;
            }
            return false;
        }

        @Override public boolean quiet() { return path instanceof PathSession ps && ps.quiet(); }

        @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) {
            if (cum) {
                if (p.mp() != null && p.out() != null) {
                    var health = p.mp().projection.snapshot();
                    if (health != null && p.out().snd.qualityEvidence.observe(
                            p.out().snd.quality(health.send(), now, cfg), publishedLoss(p.id), now)) capacity.changed();
                }
                if (quality != null) quality.sample(p);
                if (p.mp() != null) mp().advanced(p, ol);
            } else if (p.mp() != null) {
                mp().laneAdvanced(p);
            }
            lanes.acked(p, ol);
        }
    }

    private final class PacerPort implements Pacer.Port {
        @Override public void wakeAllWriters() { pipes.wakeWriters(); }
        @Override public void wakePipe(Pipe p) { pipes.wake(p); }
    }

    // ---- receive-window auto-tuning and the memory budget ----

    private final class TunerPort implements WindowTuner.Port {
        @Override public long now() { return now; }
        @Override public boolean multipath() { return path instanceof PathSession; }
        @Override public long inputEpoch() { return pipes.inputEpoch(); }
        @Override public long inputClassRtt() { return pipes.classRtt(rx.rxPipe()); }
        @Override public boolean pressure() { return underPressure(); }
        @Override public boolean closing() { return isClosing(); }
    }

    /** The session's budget domain, absent only for an unmetered core. */
    public void bindCarrier(SharedMemory.Carrier grant) { conn.bindCarrier(grant); }

    public SharedMemory sharedBudget() { return cfg.budget(); }

    /** Host pressure pauses optional growth. Outstanding promises remain redeemable. */
    boolean underPressure() {
        return conn.underPressure();
    }

    /** The received GOAWAY watermarks [maxBidi, maxUni, code], or null while none was received. */
    public long[] peerGoAway() {
        return life.peerGoAway();
    }

    /** Pipe 0's parameters were written whole. */
    boolean parametersWritten() { return paramsWritten; }

    /** The own bytes the carriers proved so far. */
    long earned() { return accounts == null ? earnedBeforeShaping : accounts.earned(); }

    /** A close that the listener decides: before the session was the host's, or on a carrier without one ({@link OfferWriter}). */
    public void closeSetup(boolean application, long code, String reason) {
        cancelAccepts();
        byte[] phrase = io.zmux.internal.wire.Utf8.truncate(reason, io.zmux.internal.wire.Utf8.MAX_REASON);
        reason = new String(phrase, java.nio.charset.StandardCharsets.UTF_8);
        var error = application ? SessionError.application(code, reason, false) : SessionError.transport(code, 0, reason, "", false);
        closeWith(error, CloseFrame.of(application, code, 0, phrase));
    }

    /** The queued close was written; whoever wrote it shuts the carrier down. Also when none can be written any more. */
    boolean closeWritten() { return state == SessionState.CLOSED || (!life.closePending() && pipes.closeWritten()); }

    /** Ends the record machine of a carrier no session owns, whatever it still holds. */
    void abandonUnowned() {
        if (!abandon()) finishClose();
    }

    // ---- QX_PING and the no-effect budget ----

    /** Asks for a QX_PING request, or joins the outstanding one; returns a ticket. */
    public long ping(Waiter w) throws CoreException {
        deadlines.changed(ProtocolTimeline.Reason.KEEPALIVE.bit());
        if (err != null) throw CoreException.session(err);
        return ka.ping(w);
    }

    /** The RTT of a completed ticket, or -1 while it is pending. */
    public long pingResult(long ticket) throws CoreException {
        long r = ka.result(ticket);
        if (r < 0 && err != null) throw CoreException.session(err);
        return r;
    }

    /** Charges one no-effect frame. */
    void charge() {
        ka.charge(now);
    }

    private boolean peerZmux() {
        TransportParams peer = peerParams();
        return peer != null && peer.isZmux();
    }

    private final class KeepAlivePort implements KeepAlive.Port {
        @Override public long now() { return now; }
        @Override public boolean peerZmux() { return Session.this.peerZmux(); }
        @Override public void wantWrite() {
            deadlines.changed(ProtocolTimeline.Reason.PACING.bit() | ProtocolTimeline.Reason.SHAPING.bit()
                    | ProtocolTimeline.Reason.KEEPALIVE.bit());
            pipes.wakeWriters();
        }
        @Override public void budgetExhausted() { failLocal(new WireException(TransportError.EXCESSIVE_LOAD, "no-effect budget exhausted")); }
        @Override public void pingMeasured(long rtt) { tuner.loopRtt(rtt, now); if (pacer != null) pacer.onPing(pipes.get(0), rtt, now); }
        @Override public void fenceReached() { fenceDone(); }
    }

    // ---- GOAWAY and PRIORITY_UPDATE ----

    /** Starts a graceful close: the two-phase GOAWAY when it is in use, then CONNECTION_CLOSE once no stream remains. */
    public void shutdown(long code, byte[] reason) {
        if (isClosing()) return;
        life.shutdownRequested(code, reason);
        streams.wakeOpenWaiters();
        if (!feat.goAway() || !established) {
            checkShutdownDone();
            return;
        }
        if (life.beginGoAway(streams.remoteLimit(0), streams.remoteLimit(1))) {
            ctl.wantGoAway();
            ka.startFence();
            if (state == SessionState.ACTIVE) state = SessionState.DRAINING;
            pipes.wakeWriters();
        }
        checkShutdownDone();
    }

    /** The final GOAWAY. */
    void fenceDone() {
        ka.clearFence();
        boolean[] lowered = {false};
        if (!life.finalGoAway(lowered)) return;
        if (lowered[0]) {
            ctl.wantGoAway();
            pipes.wakeWriters();
        }
        streams.rejectAboveWater();
        checkShutdownDone();
    }

    /** Completes what an operation left pending; the driver calls it at the end of every round. */
    public void settle() {
        if (life.takeRecheck()) checkShutdownDone();
    }

    void checkShutdownDone() {
        if (!life.shutdownReady() || isClosing() || !streams.isEmpty()) return;
        close(life.shutdownCode(), life.shutdownReason());
    }

    void onGoAway(io.zmux.internal.wire.Frame f) {
        boolean lowered = life.onGoAway(f);
        if (!lowered) {
            if (!feat.multipath()) charge();
            return;
        }
        if (state == SessionState.ACTIVE) state = SessionState.DRAINING;
        for (Stream st : streams.locals()) {
            if (!st.idSet) {
                StreamError e = StreamError.of(StreamError.Kind.GOING_AWAY, 0);
                StreamSend.error(st, e, false);
                StreamRecv.error(st, e, false);
                send.cancelUnopened(st);
                StreamSend.wakeAll(outbox, st);
                wake(st.rcv.rsig());
                continue;
            }
            if ((st.id >>> 2) >= life.recvWater(Stream.typeIndex(st.bidi))) {
                StreamError e = StreamError.of(StreamError.Kind.REJECTED, st.id);
                if (st.hasSend) StreamSend.error(st, e, true);
                if (st.hasRecv) StreamRecv.error(st, e, true);
                StreamSend.wakeAll(outbox, st);
                wake(st.rcv.rsig());
            }
        }
        streams.wakeOpenWaiters();
        emit(Event.goAway(life.recvWater(0), life.recvWater(1), f.code));
    }

    void onPriorityUpdate(io.zmux.internal.wire.Frame f) throws WireException {
        long id = f.streamId;
        if (!Stream.isBidiId(id) && !StreamTable.isLocalId(id, role == Role.RESPONDER)) {
            throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "PRIORITY_UPDATE for the sender's unidirectional stream", "stream", id);
        }
        Stream st = streams.lookup(id, Stream.isBidiId(id));
        if (st == null || !st.hasSend) return;
        if (st.snd.state() == Stream.SEND_DATA_RECVD || st.snd.state() == Stream.SEND_RESET_RECVD) return;
        if (!streams.applyPeerPriority(st, f.seq, f.urgency, f.incremental) && !feat.multipath()) charge();
    }

    // ---- datagrams ----

    /** The session's datagram queues. */
    public Datagrams datagrams() {
        return dg;
    }

    /** Representations the caller can commit for this packet. */
    public enum DatagramMode { DATAGRAM_ONLY, DATAGRAM_OR_CAPSULE, CAPSULE_ONLY }

    /** A local submission either queued a datagram, selected reliable output, or is waiting for room. */
    public enum DatagramAdmission { QUEUED, CAPSULE, WAITING }

    /** Resolved datagram options with a deadline in the session clock domain. */
    public record DatagramOptions(DatagramSendOptions options, long deadline) {
        private static final DatagramOptions INHERIT = new DatagramOptions(DatagramSendOptions.INHERIT, Time.NEVER);

        public DatagramOptions expiresAt(long at) {
            return at == deadline ? this : new DatagramOptions(options, at);
        }
    }

    public DatagramOptions resolveDatagram(Stream st, DatagramSendOptions options, long at) {
        if (st != null) options = options.inheriting(st.datagramDefaults());
        options = options.inheriting(cfg.datagramDefaults());
        if (options == DatagramSendOptions.INHERIT) return DatagramOptions.INHERIT;
        long deadline = switch (options.deadline()) {
            case null -> Time.NEVER;
            case DatagramSendOptions.Deadline.None ignored -> Time.NEVER;
            case DatagramSendOptions.Deadline.After after -> Time.add(at, Time.nanos(after.ttl()));
            case DatagramSendOptions.Deadline.At deadlineAt -> deadlineAt.nanoTime();
        };
        return new DatagramOptions(options, deadline);
    }

    /** Queues an original, evicting older entries only after this send passes admission. */
    public void sendDatagram(Stream st, long context, byte[] payload) throws CoreException {
        sendDatagram(st, context, payload, DatagramSendOptions.INHERIT, now);
    }

    public void sendDatagram(Stream st, long context, byte[] payload, DatagramSendOptions options, long at)
            throws CoreException {
        admitDatagram(st, context, payload, payload.length, resolveDatagram(st, options, at),
                DatagramMode.DATAGRAM_ONLY, false, false, null);
    }

    public DatagramAdmission admitDatagram(Stream st, long context, byte[] payload, int length, DatagramOptions options,
                                          DatagramMode mode, boolean limited, boolean wait, CarrierCharge charge)
            throws CoreException {
        return admitPayload(st, context, payload, null, length, options, mode, limited, wait, charge);
    }

    public DatagramAdmission submitDatagram(Stream st, long context, ByteBuffer payload, DatagramOptions options,
                                             DatagramMode mode, boolean limited, boolean wait, Waiter waiter) throws CoreException {
        dg.beginAdmission(waiter);
        try { return admitPayload(st, context, null, payload, payload.remaining(), options, mode, limited, wait, null); }
        finally { dg.endAdmission(); }
    }

    private DatagramAdmission admitPayload(Stream st, long context, byte[] payload, ByteBuffer source, int length,
                                            DatagramOptions options, DatagramMode mode, boolean limited,
                                            boolean wait, CarrierCharge charge) throws CoreException {
        DatagramAdmission admission = planDatagram(st, context, length, 1, options, mode);
        if (admission == DatagramAdmission.CAPSULE) return admission;
        if (wait && (dg.sendQueueFull() || (dg.sendBytes() > 0 && length > cfg.datagramSendBytes() - dg.sendBytes())))
            return DatagramAdmission.WAITING;
        requireDatagramRoom(st, length, 1, limited, false);
        if (st != null) streams.pinId(st);
        if (!dg.admitPayload(st, context, payload, source, 0, length, options.deadline(), options.options(), charge, wait))
            return DatagramAdmission.WAITING;
        queuedDatagrams();
        return DatagramAdmission.QUEUED;
    }

    /**
     * Admits one packet of a packet stream as a datagram or as a capsule. The stream's capsule
     * queue commits the capsule at once when
     * it may go now. Either form first makes room in the stream's one send budget. Returns
     * {@link DatagramAdmission#QUEUED} for a datagram and {@link DatagramAdmission#CAPSULE} for a
     * capsule, whose entry then tells committed from queued. A withdrawn entry is not admitted.
     */
    public DatagramAdmission admitPacket(Stream st, PacketSend.Entry entry, int maxPacket, DatagramOptions options,
                                         DatagramMode mode, boolean limited) throws CoreException {
        return admitPacket(st, entry, maxPacket, options, mode, limited, null);
    }

    public DatagramAdmission admitPacket(Stream st, PacketSend.Entry entry, int maxPacket, DatagramOptions options,
                                         DatagramMode mode, boolean limited, Waiter request) throws CoreException {
        dg.beginAdmission(request);
        try { return admitEntry(st, entry, maxPacket, options, mode, limited); }
        finally { dg.endAdmission(); }
    }

    private DatagramAdmission admitEntry(Stream st, PacketSend.Entry entry, int maxPacket, DatagramOptions options,
                                         DatagramMode mode, boolean limited) throws CoreException {
        PacketSend.Flow flow = packets.flow(st, maxPacket);
        DatagramAdmission admission;
        try {
            admission = planDatagram(st, entry.context, entry.length(), 1, options, mode);
            // Z3 still admits the packet after all eligible evictions. Session datagrams
            // use requireDatagramRoom before mutating either queue.
            if (admission != DatagramAdmission.CAPSULE && limited) throw dg.reject(DatagramDrop.LIMITER);
        } catch (CoreException e) {
            packets.refused(flow, e, mode == DatagramMode.CAPSULE_ONLY);
            throw e;
        }
        if (entry.withdrawn()) return admission;
        CoreException ended = send.writeError(st);
        if (ended != null) throw ended;
        dg.beginPackets();
        try {
            return commitPacket(st, entry, options, flow, admission);
        } catch (CoreException failure) {
            dg.recordRefusal(failure);
            throw failure;
        } finally {
            dg.endPackets();
        }
    }

    /** Resolve the form once, then borrow the caller's buffer only for the funded copy. */
    public DatagramAdmission stagePacket(Stream st, PacketSend.Entry entry, DatagramOptions options,
                                         DatagramMode mode, boolean limited, int limit, long at) throws CoreException {
        var form = planDatagram(st, entry.context, entry.length(), 1, options, mode, limit, at);
        if (form != DatagramAdmission.CAPSULE && limited) throw CoreException.datagramDropped(DatagramDrop.LIMITER);
        entry.capture(dg, form == DatagramAdmission.CAPSULE);
        return form;
    }

    public void recordPacketRefusal(Stream st, int maxPacket, CoreException error, DatagramMode mode) {
        if (mode != DatagramMode.CAPSULE_ONLY || error.reason() == CoreException.Reason.MEMORY_BUDGET) dg.recordRefusal(error);
        packets.refused(packets.flow(st, maxPacket), error, mode == DatagramMode.CAPSULE_ONLY);
    }

    public void transferPacket(Stream st, PacketSend.Entry entry, int maxPacket, DatagramOptions options,
                               DatagramAdmission form, boolean retained) {
        boolean capsule = form == DatagramAdmission.CAPSULE;
        var flow = packets.flow(st, maxPacket);
        if (!retained) {
            flow.count(PacketSend.OVERFLOW);
            if (capsule) stats.capsuleDropped(DatagramDrop.QUEUE_OVERFLOW);
            else stats.datagramSendDrop(DatagramDrop.QUEUE_OVERFLOW);
            return;
        }
        dg.beginPackets();
        try {
            if (err != null || st.released() != null || send.writeError(st) != null)
                throw CoreException.datagramDropped(DatagramDrop.FLOW_CLOSED);
            commitPacket(st, entry, options, flow, form);
        } catch (CoreException failure) {
            if (entry.holdsBacking()) entry.takeRoot().unref();
            packets.refused(flow, failure, capsule);
        } finally { dg.endPackets(); }
    }

    private DatagramAdmission commitPacket(Stream st, PacketSend.Entry entry, DatagramOptions options,
                                             PacketSend.Flow flow, DatagramAdmission admission) throws CoreException {
        if (!entry.holdsBacking() && !entry.capture(dg, admission == DatagramAdmission.CAPSULE)) return DatagramAdmission.WAITING;
        if (admission == DatagramAdmission.CAPSULE) {
            packets.queue(flow, entry, options.deadline(), dg.nextOrder());
            return admission;
        }
        ReadBuf root = entry.takeRoot();
        try {
            if (!entry.takeAsDatagram()) return DatagramAdmission.QUEUED;
            streams.pinId(st);
            dg.enqueuePacket(st, entry, root, options.deadline(), options.options());
        } finally {
            root.unref();
        }
        flow.count(PacketSend.SENT_DATAGRAMS);
        queuedDatagrams();
        return DatagramAdmission.QUEUED;
    }

    /** A finish marker behind st's queued packets: FIN goes once they are all committed. */
    public void finishPackets(Stream st, PacketSend.Entry marker) throws CoreException {
        packets.queue(packets.flow(st, 0), marker, Time.NEVER, dg.nextOrder());
    }

    /** Removes a packet its caller withdrew before it was committed. */
    public void withdrawPacket(Stream st, PacketSend.Entry entry) {
        packets.purge(st, entry);
    }

    /** Validates and publishes a relay group in one session-owner turn. */
    public DatagramAdmission admitDatagramGroup(Stream st, long context, StreamRecv.Chunk[] payloads, int largest,
                                               long bytes, DatagramOptions options, DatagramMode mode,
                                               boolean limited, CarrierCharge[] charges) throws CoreException {
        DatagramAdmission admission = planDatagram(st, context, largest, payloads.length, options, mode);
        if (admission == DatagramAdmission.CAPSULE) return admission;
        requireDatagramRoom(st, bytes, payloads.length, limited, true);
        if (st != null) streams.pinId(st);
        dg.enqueueGroup(st, context, payloads, options.deadline(), options.options(), charges);
        queuedDatagrams();
        return DatagramAdmission.QUEUED;
    }

    /** Capture an immediate send against the most recently published path limits. */
    public void checkDatagram(Stream st, long context, int length, DatagramOptions options,
                                       boolean limited, int limit, long at) throws CoreException {
        planDatagram(st, context, length, 1, options, DatagramMode.DATAGRAM_ONLY, limit, at);
        if (limited) throw CoreException.datagramDropped(DatagramDrop.LIMITER);
    }

    public Datagrams.Out stageDatagram(Stream st, long context, ByteBuffer source, DatagramOptions options) throws CoreException {
        return dg.stage(st, context, source, options.deadline(), options.options());
    }

    /** Moves an already funded original into the scheduling queue on the owner. */
    public void transferDatagram(Datagrams.Out next) {
        try {
            if (err != null || (next.st != null && next.st.released() != null)) {
                stats.datagramSendDrop(DatagramDrop.FLOW_CLOSED);
                return;
            }
            if (next.st != null) streams.pinId(next.st);
            dg.transfer(next);
            queuedDatagrams();
        } catch (CoreException closed) {
            stats.datagramSendDrop(DatagramDrop.FLOW_CLOSED);
        } finally {
            dg.discardStaged(next);
        }
    }

    /** Quotes the representation for a relay's exact limiter request. Admission rechecks the quote. */
    public DatagramAdmission planDatagram(Stream st, long context, int largest, int count, DatagramOptions options,
                                          DatagramMode mode) throws CoreException {
        return planDatagram(st, context, largest, count, options, mode, -1, now);
    }

    private DatagramAdmission planDatagram(Stream st, long context, int largest, int count, DatagramOptions options,
                                            DatagramMode mode, int publishedLimit, long at) throws CoreException {
        if (err != null) throw CoreException.session(err);
        if (st != null && st.datagramsEnded())
            throw CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, st.id()));
        if (context < 0 || context > VarInt.MAX) throw CoreException.of(CoreException.Reason.INVALID_DATAGRAM_OPTIONS);
        boolean strict = options.options().carriage() == DatagramSendOptions.Carriage.REQUIRE_NATIVE;
        if (strict && mode == DatagramMode.CAPSULE_ONLY)
            throw CoreException.of(CoreException.Reason.INVALID_DATAGRAM_OPTIONS);
        if (options.deadline() <= at) {
            // A capsule-only packet never was a datagram: its caller counts the capsule drop.
            throw mode == DatagramMode.CAPSULE_ONLY || publishedLimit >= 0 ? CoreException.datagramDropped(DatagramDrop.DEADLINE) : dg.reject(DatagramDrop.DEADLINE);
        }
        if (mode == DatagramMode.CAPSULE_ONLY) return DatagramAdmission.CAPSULE;
        if (publishedLimit >= 0 ? dg.sequenceExhausted() : dg.exhausted(count)) {
            throw publishedLimit >= 0 ? CoreException.datagramDropped(DatagramDrop.SEQUENCE_EXHAUSTED)
                    : dg.reject(DatagramDrop.SEQUENCE_EXHAUSTED);
        }

        if (!established && st == null && cfg.datagrams()) return DatagramAdmission.QUEUED;
        boolean negotiated = established && peer.datagramLimit() > 0
                && (st == null || (feat.flows() && st.bidi));
        if (mode == DatagramMode.DATAGRAM_OR_CAPSULE && !strict && established) {
            // The limit a DATAGRAM can actually be sent with: the frame limit capped by the
            // carriers' record limit (TLS), so what no hop can carry becomes a capsule (Z17).
            int sendable = !negotiated ? -1 : publishedLimit >= 0
                    ? publishedLimit - flowWidth(st, context, true) : dg.admissionPayload(flowWidth(st, context, true));
            if (largest > sendable) return DatagramAdmission.CAPSULE;
        }
        if (!negotiated) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (strict && !feat.carrierDatagrams()) throw publishedLimit >= 0
                ? CoreException.datagramDropped(DatagramDrop.NO_NATIVE_PATH) : dg.reject(DatagramDrop.NO_NATIVE_PATH);
        int width = flowWidth(st, context, false);
        int max = publishedLimit >= 0 ? publishedLimit - (feat.flows() ? width : 0) : dg.admissionPayload(width);
        if (largest > max) throw CoreException.tooLarge(Math.max(0, max));
        return DatagramAdmission.QUEUED;
    }

    private int flowWidth(Stream st, long context, boolean structural) throws CoreException {
        if (st == null) return 1;
        long id = structural && !st.idSet ? 0 : streams.candidateId(st);
        if (id >= VarInt.MAX) throw CoreException.of(CoreException.Reason.STREAM_LIMIT);
        return VarInt.length(id + 1) + VarInt.length(context);
    }

    private void requireDatagramRoom(Stream st, long bytes, int count,
                                     boolean limited, boolean group) throws CoreException {
        if (limited) throw dg.reject(DatagramDrop.LIMITER);
        if (!dg.sendFits(st, count, bytes, group)) throw dg.reject(DatagramDrop.QUEUE_OVERFLOW);
    }

    private void queuedDatagrams() {
        deadlines.changed(ProtocolTimeline.DATAGRAM);
        pipes.wakeWriters();
    }

    private final java.util.function.LongUnaryOperator feedbackRtt = pipe -> {
        Pipe p = pipes.get(pipe);
        if (p == null) return 0;
        var rtt = p.mp() == null ? (p.out() == null ? null : p.out().snd.rtt()) : p.mp().rtt();
        return rtt != null && rtt.has() ? rtt.smoothed() : 0;
    };

    private int feedbackInboundPipes() {
        int count = 0;
        for (Pipe p : pipes.all()) {
            if (p.in() != null && (p.mp() == null || p.mp().in() == Attach.IN_OPEN)) count++;
        }
        return count;
    }

    private long nextDatagramAck() {
        return dg.reportPending() ? dg.feedback().next(now, feedbackInboundPipes(), feedbackRtt) : Time.NEVER;
    }

    // ---- datagram channels ----

    private final Datagrams.FlowLookup flows = new Datagrams.FlowLookup() {
        @Override public Stream flow(long id) throws WireException { return streams.flow(id); }
        @Override public boolean unopened(long id) { return streams.unopenedPeer(id); }
        // A measured RTT of zero still leaves the opening frame one timer tick to arrive.
        @Override public long holdUntil() {
            return Time.add(now, cfg.datagramHoldNanos() < 0 ? Math.max(srtt(), Limiter.GRANULARITY) : cfg.datagramHoldNanos());
        }
    };

    /**
     * The pipe a datagram of st follows in a multipath session: the pipe of st's opening frame, or of its latest
     * reinjected copy, while that frame is unacknowledged and the pipe lives (MULTIPATH.md S7); null: the usual rule.
     */
    static Pipe followPipe(Stream st) {
        PathStreamState m = st.snd.mps();
        Pipe p = m == null ? null : m.openingPipe();
        if (p == null || p.mp() == null || p.out() == null || p.out().failed() || !p.mp().liveOut() || p.mp().retired()) return null;
        return p;
    }

    /** The pipe DATAGRAM frames go to now: the primary pipe of a multipath session, else the outbound pipe. */
    Pipe datagramPipe() {
        if (path instanceof PathSession mp) return mp.primary();
        for (Pipe p : pipes.all()) if (p.out() != null && !p.out().failed()) return p;
        return null;
    }

    /**
     * How DATAGRAM frames for p may use its carrier's datagram channel: when both endpoints sent
     * zmux_carrier_datagrams, the carrier has a channel that takes datagrams now, and the pipe has an outbound direction.
     */
    Datagrams.ChannelUse channelOf(Pipe p) {
        if (!feat.carrierDatagrams() || p == null || p.out() == null || p.out().failed()) return Datagrams.ChannelUse.NONE;
        Pipe.OutLane l0 = p.out().lane(0);
        DatagramChannel ch = l0 == null ? null : l0.st.info().channel();
        if (ch == null) return Datagrams.ChannelUse.NONE;
        int room = ch.maxChannelDatagram();
        int limit = ch.channelDatagramLimit(room);
        if (limit == 0) return Datagrams.ChannelUse.NONE;
        return new Datagrams.ChannelUse(limit, limit < 0 ? room : Math.min(room, limit), ch.channelStreamId(), feat.carrierDatagramPadding());
    }

    public java.util.Set<io.zmux.DatagramCopyPolicy.IndependentPair> datagramIndependence() { return datagramIndependence; }

    private volatile java.util.Set<io.zmux.DatagramCopyPolicy.IndependentPair> datagramIndependence = java.util.Set.of();

    public void datagramIndependence(java.util.Set<io.zmux.DatagramCopyPolicy.IndependentPair> paths) {
        for (var prior : datagramIndependence) {
            if (!paths.contains(prior)) dg.feedback().clearPairings(prior.first().value(), prior.second().value());
        }
        datagramIndependence = java.util.Set.copyOf(paths);
    }

    private void carrierReplaced(long pipeId) {
        tuner.pathChanged();
        dg.feedback().resetOutbound(new DatagramFeedback.Path(pipeId, false));
        dg.feedback().resetOutbound(new DatagramFeedback.Path(pipeId, true));
        var current = new java.util.HashSet<>(datagramIndependence);
        current.removeIf(pair -> pair.first().value() == pipeId || pair.second().value() == pipeId);
        datagramIndependence = java.util.Set.copyOf(current);
    }

    /** The outcome of submitting a carrier loss observation. */
    public enum DatagramLossReport { ACCEPTED, IGNORED, SOURCE_EXPIRED }

    public DatagramLossReport reportDatagramLoss(long pipeId, boolean nativePath, long observed, long generation,
                                                 long finalized, long lost) {
        Pipe pipe = evidencePipe(pipeId, nativePath);
        if (pipe == null) return DatagramLossReport.IGNORED;
        return dg.feedback().reportLoss(new DatagramFeedback.Path(pipe.id, nativePath), observed, generation,
                finalized, lost, now);
    }

    /**
     * Replaces the provider's source of one path and representation with a strictly higher generation, which
     * clears that path's loss and timing evidence also when it installs the first generation.
     */
    public boolean setDatagramSourceGeneration(long pipeId, boolean nativePath, long generation) {
        Pipe pipe = evidencePipe(pipeId, nativePath);
        return generation > 0 && pipe != null
                && dg.feedback().replaceSource(new DatagramFeedback.Path(pipe.id, nativePath), generation);
    }

    private Pipe evidencePipe(long pipeId, boolean nativePath) {
        Pipe pipe = pipes.get(pipeId);
        if (!established() || isClosing() || !feat.flows() || pipe == null || pipe.out() == null || pipe.out().failed()
                || (pipe.mp() != null && pipe.mp().retired())
                || (nativePath && observeChannel(pipe).limit() == 0)) return null;
        return pipe;
    }

    private boolean hasIndependenceEvidence(Pipe first, Pipe second) {
        return datagramIndependence.contains(new io.zmux.DatagramCopyPolicy.IndependentPair(
                io.zmux.PipeId.of(first.id), io.zmux.PipeId.of(second.id)));
    }

    private final class ChannelsPort implements Datagrams.Channels {
        @Override public Pipe datagramPipe() { return Session.this.datagramPipe(); }
        @Override public Datagrams.ChannelUse of(Pipe p) { return channelOf(p); }
        @Override public boolean fixedRecordPath() { return !(path instanceof PathSession); }
        @Override public boolean nativeNegotiated() { return feat.carrierDatagrams(); }

        @Override public int recordRoom() {
            int best = 0;
            for (Pipe pipe : pipes.all()) {
                if (pathEligible(pipe)) best = Math.max(best, tx.recordRoom(pipe));
            }
            return best;
        }

        @Override public int nativeLimit() { return nativeCapacity(false); }

        @Override public int nativeRoom() { return nativeCapacity(true); }

        private int nativeCapacity(boolean available) {
            if (!feat.carrierDatagrams()) return -1;
            int best = -1;
            for (Pipe pipe : pipes.all()) {
                if (!pathEligible(pipe)) continue;
                var use = of(pipe);
                int limit = available ? use.room() : Math.max(use.room(), use.limit());
                best = Math.max(best, limit - ChannelDatagram.length(use.id(), 0));
            }
            return best;
        }

        private boolean pathEligible(Pipe pipe) {
            if (!carries(null, pipe) || isClosing()) return false;
            if (!(path instanceof PathSession mp)) return true;
            int eligible = mp.tiers.usableClass();
            return (eligible & 4) != 0 && mp.tiers.classUsable(eligible, pipe);
        }

        @Override public Pipe pick(Stream stream, Pipe current, int bytes, long deadline,
                                   io.zmux.DatagramSendOptions.Carriage carriage) {
            if (!(path instanceof PathSession mp)) {
                return deadline == Time.NEVER || Time.add(now, Math.max(cfg.test().rtt(), srttMax().orElse(0)) / 2) <= deadline ? current : null;
            }
            var selected = select(mp, stream, null, java.util.Set.of(), bytes, deadline, carriage, false, false, null);
            return selected == null ? null : selected.pipe();
        }

        @Override public boolean redundant(Stream stream, Pipe original) {
            if (!(path instanceof PathSession) || original == null) return false;
            return stream == null || !stream.local || (stream.snd.mps() != null && stream.snd.mps().openingConfirmed());
        }

        @Override public Datagrams.CopyPath copyPath(Stream stream, Pipe original, java.util.Set<Pipe> selected,
                                                     int length, long deadline, io.zmux.DatagramSendOptions.Carriage carriage,
                                                     boolean distinct, boolean adaptive, DatagramFeedback.Path impaired) {
            return select((PathSession) path, stream, original, selected, length, deadline, carriage, distinct, adaptive, impaired);
        }

        @Override public boolean copyEligible(Stream stream, Pipe original, Pipe candidate, java.util.Set<Pipe> selected,
                                              int length, long deadline, io.zmux.DatagramSendOptions.Carriage carriage,
                                              boolean distinct) {
            if (!(path instanceof PathSession mp) || !redundant(stream, original)
                    || pipes.get(original.id) != original) return false;
            int eligible = mp.tiers.usableClass();
            if ((eligible & 4) == 0) return false;
            if (!canCarry(mp, stream, candidate, eligible, true)) return false;
            long firstTier = original.mp().effPrio();
            if (!inCopyTier(candidate, firstTier, nextCopyTier(mp, stream, firstTier, eligible))) return false;
            if (distinct && !independent(candidate, selected)) return false;
            return arrival(mp, candidate, of(candidate).supports(length), length, deadline, carriage, false) < Double.POSITIVE_INFINITY;
        }

        @Override public void wake(Pipe pipe) { pipes.wake(pipe); }

        private record Alternative(Datagrams.CopyPath path, double eta) {}

        private Datagrams.CopyPath select(PathSession mp, Stream stream, Pipe original, java.util.Set<Pipe> selected,
                                          int bytes, long deadline, io.zmux.DatagramSendOptions.Carriage carriage,
                                          boolean distinct, boolean adaptive, DatagramFeedback.Path impaired) {
            int eligible = mp.tiers.usableClass();
            if ((eligible & 4) == 0) {
                if (impaired != null) dg.feedback().clearImpairment(impaired);
                return null;
            }
            long firstTier = original == null ? Long.MIN_VALUE : original.mp().effPrio();
            long nextTier = original == null ? Long.MAX_VALUE : nextCopyTier(mp, stream, firstTier, eligible);
            Pipe best = null;
            boolean bestNative = false;
            var alternatives = impaired == null ? null : new java.util.ArrayList<Alternative>();
            long tier = Long.MAX_VALUE;
            double eta = Double.POSITIVE_INFINITY;
            for (Pipe candidate : pipes.all()) {
                if (selected.contains(candidate) || !canCarry(mp, stream, candidate, eligible, original != null)) continue;
                long priority = candidate.mp().effPrio();
                if (original != null && !inCopyTier(candidate, firstTier, nextTier)) continue;
                if (distinct && !independent(candidate, selected)) continue;
                var use = of(candidate);
                boolean nativePath = use.supports(bytes);
                if (nativePath && !use.takes(bytes)) continue;
                double arrival = arrival(mp, candidate, nativePath, bytes, deadline, carriage, original != null);
                if (arrival == Double.POSITIVE_INFINITY) continue;
                if (alternatives != null) {
                    alternatives.add(new Alternative(new Datagrams.CopyPath(candidate, nativePath), arrival));
                } else if (best == null || (adaptive ? arrival < eta
                        : priority < tier || (priority == tier && ((nativePath && !bestNative)
                        || (nativePath == bestNative && arrival < eta))))) {
                    best = candidate;
                    bestNative = nativePath;
                    tier = priority;
                    eta = arrival;
                }
            }
            if (alternatives == null) return best == null ? null : new Datagrams.CopyPath(best, bestNative);
            alternatives.sort(java.util.Comparator.comparingDouble(Alternative::eta));
            for (Alternative alternative : alternatives) {
                var choice = alternative.path();
                if (dg.feedback().impairment(impaired, new DatagramFeedback.Path(choice.pipe().id, choice.nativePath()), now)) {
                    return choice;
                }
            }
            dg.feedback().clearImpairment(impaired);
            return null;
        }

        private long nextCopyTier(PathSession mp, Stream stream, long firstTier, int eligible) {
            long next = Long.MAX_VALUE;
            for (Pipe candidate : pipes.all()) {
                if (candidate.mp() == null) continue;
                long priority = candidate.mp().effPrio();
                if (priority > firstTier && priority < next && canCarry(mp, stream, candidate, eligible, true)) next = priority;
            }
            return next;
        }

        private static boolean inCopyTier(Pipe candidate, long firstTier, long nextTier) {
            long tier = candidate.mp().effPrio();
            return tier == firstTier || tier == nextTier;
        }

        private double arrival(PathSession mp, Pipe candidate, boolean nativePath, int bytes, long deadline,
                               io.zmux.DatagramSendOptions.Carriage carriage, boolean planCopy) {
            if (!nativePath && (carriage == io.zmux.DatagramSendOptions.Carriage.REQUIRE_NATIVE
                    || !(mp.metrics.laneZeroOpen(candidate) || (planCopy && mp.metrics.writingOnLaneZero(candidate)))
                    || !dg.fitsRecord(tx.recordRoom(candidate), bytes))) return Double.POSITIVE_INFINITY;
            var shape = candidate.shape();
            long wait = nativePath && shape != null ? Math.max(0, Time.sub(shape.nativeReady(), now)) : 0;
            double seconds = nativePath ? (mp.metrics.owd(candidate) + (double) wait) / 1e9 : mp.scheduler.eta(candidate, bytes);
            return deadline != Time.NEVER && (deadline <= now || seconds * 1e9 > deadline - now)
                    ? Double.POSITIVE_INFINITY : seconds;
        }

        private boolean canCarry(PathSession mp, Stream stream, Pipe pipe, int eligible, boolean copy) {
            if (!carries(stream, pipe)) return false;
            if (copy && pipe.mp().effStandby() && !cfg.copyPolicy().standby()) return false;
            return mp.tiers.classUsable(eligible, pipe)
                    || (copy && cfg.copyPolicy().standby() && mp.tiers.classUsable(eligible | 1, pipe));
        }

        private boolean independent(Pipe candidate, java.util.Set<Pipe> selected) {
            for (Pipe used : selected) {
                var a = candidate.mp();
                var b = used.mp();
                if (candidate.conn() != null && candidate.conn() == used.conn()) return false;
                if (a.fate != 0 && a.fate == b.fate && a.joinerLocal == b.joinerLocal) return false;
                if (!hasIndependenceEvidence(candidate, used)) return false;
            }
            return true;
        }

        @Override public boolean carries(Stream st, Pipe p) {
            if (p == null || p.out() == null || p.out().failed()) return false;
            if (!(path instanceof PathSession)) return true;
            if (!FrameClass.DATA.maySend(p) || p.mp().out() != Attach.OUT_ACTIVE || p.mp().handshaking() || p.mp().retired()) return false;
            Pipe opening = st == null ? null : followPipe(st);
            return opening == null || opening == p;
        }
    }

    /**
     * Appends to dst the channel datagrams due on the datagram channel of pipe, in order; the
     * driver reports each outcome through {@link #channelDone}.
     */
    public void pollChannel(long pipeId, List<byte[]> dst, List<Datagrams.ChannelSent> sent, long t) {
        if (path instanceof PathSession mp) mp.beginRoute();
        deadlines.changed(ProtocolTimeline.DATAGRAM | ProtocolTimeline.Reason.SHAPING.bit());
        setNow(t);
        if (!established || isClosing()) return;
        noteDatagramPath(); // the channel's room as read now
        Pipe p = pipes.get(pipeId);
        if (p == null) return;
        if (pipes.shaping() != null) pipes.shaping().of(p);
        int first = sent.size();
        dg.pollChannel(p, observeChannel(p), dst, sent, pipes.shaping());

        if (sent.size() != first) noteDatagramPath();
    }

    /** Settles the carrier receipt for a submitted datagram. */
    public void channelDone(Datagrams.ChannelSent ticket, io.zmux.carrier.CarrierChannel.Outcome outcome, long t) {
        deadlines.changed(ProtocolTimeline.DATAGRAM | ProtocolTimeline.Reason.SHAPING.bit());
        setNow(t);
        boolean accepted = outcome == io.zmux.carrier.CarrierChannel.Outcome.ACCEPTED;
        if (!dg.channelDone(ticket, outcome)) return;
        Shaping sh = pipes.shaping();
        if (!accepted) {
            if (sh != null) sh.reason(outcome == io.zmux.carrier.CarrierChannel.Outcome.EXPIRED
                    ? io.zmux.shaping.RuntimeReason.APPLICATION_EXPIRED : io.zmux.shaping.RuntimeReason.CARRIER_REJECTED);
            return;
        }
        var pipe = pipes.get(ticket.pipe);
        if (pipe != null) memberBytes(pipe, true, ticket.length);
        if (ticket.copy) return;
        tx.earn(ticket.origin, ticket.payload);
        if (sh != null) sh.outbound(ticket.shape, 0, ticket.length, io.zmux.shaping.Event.Unit.NATIVE_DATAGRAM, true, false);
    }

    /** Whether any datagram remains for a record or a native channel. */
    public boolean hasChannelOutput() {
        return established && feat.carrierDatagrams() && !isClosing() && dg.queued();
    }

    public void channelChanged(long pipeId, long at) {
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
        setNow(at);
        Pipe p = pipes.get(pipeId);
        if (p != null) observeChannel(p);
        noteDatagramPath();
    }

    /** Observes a channel identity at the send boundary, without changing pure capacity probes. */
    private Datagrams.ChannelUse observeChannel(Pipe pipe) {
        var use = channelOf(pipe);
        Pipe.OutLane lane = pipe.out() == null ? null : pipe.out().lane(0);
        if (lane == null) return use;
        long id = use.limit() == 0 ? Long.MIN_VALUE + 1 : use.id();
        long previous = lane.replaceNativeChannel(id);
        var shape = pipe.shape();
        if (previous != Long.MIN_VALUE && previous != id) {
            dg.feedback().resetOutbound(new DatagramFeedback.Path(pipe.id, true));
            if (shape != null) shape.cancelNative(io.zmux.shaping.RuntimeReason.STALE_GENERATION);
        } else if (shape != null && shape.nativeItem() != null) {
            shape.nativeRoom(use);
        }
        return use;
    }

    /** A native completion needs a fresh clock sample for shaping meters and callbacks. */
    public boolean usesCompletionClock() { return pipes.shaping() != null || path instanceof PathSession; }

    private FrameDecoder channelDecoder;
    private io.zmux.internal.wire.Frame channelFrame;

    /**
     * Processes a channel datagram received for pipe, b[pos, end) without its Pipe Stream ID
     *. It is not a record: it advances no PIPE_ACK position, is not
     * charged to the no-effect budget and restarts no idle timer. The payload is copied.
     */
    public void receiveChannelDatagram(long pipeId, java.nio.ByteBuffer b, int pos, int end, long t) {
        deadlines.changed(ProtocolTimeline.DATAGRAM | ProtocolTimeline.Reason.SHAPING.bit());
        setNow(t);
        if (isClosing()) return;
        Pipe pipe = pipes.get(pipeId);
        if (pipe == null || !peerSeen || !feat.carrierDatagrams()) {
            dg.dropReceived();
            return;
        }
        if (channelFrame == null) {
            channelDecoder = new FrameDecoder();
            channelFrame = new io.zmux.internal.wire.Frame();
        }
        io.zmux.internal.wire.Frame f = channelFrame;
        try {
            ChannelDatagram.decodeFrame(channelDecoder, b, pos, end, f, feat.carrierDatagramPadding());
            gates.check(f);
            dg.onFrame(f, flows, pipeId, true);
            stats.arrived(pipe, 1);
            memberBytes(pipe, false, end - pos);
            pipes.wakeWriters();
        } catch (WireException e) {
            failLocal(e);
        } finally {
            channelDecoder.releaseInput(f);
        }
    }

    /** Applies a receive-limiter decision once; true when the datagram reached the application's queue. */
    public boolean deliverDatagram(Datagrams.Limited token, boolean drop) {
        return dg.deliver(token, drop, isClosing());
    }

    // ---- multipath API ----

    private PathSession requireMultipath() throws CoreException {
        if (!(path instanceof PathSession mp)) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (err != null) throw CoreException.session(err);
        return mp;
    }

    /** The handshake timeout of the session's carriers. */
    public boolean preambleInUse() { return peerSeen ? feat.preamble() : cfg.local().has(TransportParams.PREAMBLE); }

    /** The join deadline in nanoseconds. */
    public long joinDeadline() { return cfg.joinDeadline(); }

    /** Establishment is bounded by at, a deadline its carrier's setup already runs under. */
    public void handshakeEndsAt(long at) {
        life.handshakeEndsAt(at);
    }

    /** Whether the peer's Join refusal still blocks local openings. */
    public boolean joinBackedOff() {
        return joinRefusalUntil() != 0;
    }

    /** The active Join refusal deadline in owner time, or zero without one. */
    public long joinRefusalUntil() {
        if (!(path instanceof PathSession mp)) return 0;
        long retry = mp.joins.backoffTimer(now, false);
        return retry != Time.NEVER && retry > now ? retry : 0;
    }

    /** Reserves local protocol room after the optional controller grant succeeds in the same owner turn. */
    public Joins.JoinReservation reserveJoins(int count, java.util.Set<io.zmux.MemberId> drain, int directions,
                                               java.util.function.BooleanSupplier grant) throws CoreException {
        var joins = requireMultipath().joins;
        return joins.reserve(count, !drain.isEmpty(), joins.drainedJoins(drain), directions, grant);
    }

    /** The local attachments a replacement batch draining {@code drain} may add now: the rule {@link #reserveJoins} applies. */
    public int replacementJoinRoom(java.util.Set<io.zmux.MemberId> drain) {
        return path instanceof PathSession mp ? mp.joins.replacementRoom(drain) : 0;
    }

    /** Releases all slots this batch still holds. */
    public void releaseJoins(Joins.JoinReservation reservation) {
        if (path instanceof PathSession mp) mp.joins.release(reservation);
    }

    /** Starts a local join; returns the pipe ID, or -id - 1 when the cap or the refusal backoff holds it. */
    public long addPipe(Joins.JoinOptions options) throws CoreException {
        deadlines.changed(ProtocolTimeline.PATH);
        return addPipe(options, null, null);
    }

    /** Starts a local Join using the given batch's reservation. */
    public long addPipe(Joins.JoinOptions options, Joins.JoinReservation reservation, SessionCapacity.Member member)
            throws CoreException {
        if (options.hold()) requirePipeHold();
        if (joinPending()) throw CoreException.joinPending(joinMissing());
        Joins joins = requireMultipath().joins;
        if (reservation != null && !joins.consume(reservation)) throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
        return joins.addPipe(options, member);
    }

    /** Binds the intended group before publishing its first attachment. */
    public SessionCapacity.Member newMember(String candidate, int directions, int attachments) throws CoreException {
        requireMultipath();
        if (!sessionPolicy.allows(candidate, directions)) throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
        return pipes.member(candidate, directions, attachments);
    }

    /** The session's own locator (joins name it). */
    public byte[] locator() {
        return cfg.local().locator;
    }

    /** The session is closing and a local join's carrier is gone: its pipe takes no part in the close. */
    public void closingWithoutPipe(long id) {
        if (state == SessionState.CLOSED) return; // An earlier one ended the close: everything is released.
        Pipe p = pipes.get(id);
        if (p != null && p.mp() != null) mp().health.failPipe(p, TransportError.PIPE_FAILED, null);
        checkLingerDone();
    }

    /**
     * Whether removing pipe id would leave a direction without a serving attachment while the
     * session has open streams: an application's removal that suspends or ends the session.
     */
    public boolean removalStrands(long id) {
        if (!(path instanceof PathSession) || streams.count() == 0) return false;
        Pipe p = pipes.get(id);
        if (p == null || p.mp() == null || p.mp().retired()) return false;
        boolean otherOut = false, otherIn = false;
        for (Pipe q : pipes.all()) {
            if (q == p) continue;
            otherOut |= q.servingOut();
            otherIn |= q.servingIn();
        }
        return (p.servingOut() && !otherOut) || (p.servingIn() && !otherIn);
    }

    public void removePipe(long id, boolean graceful) throws CoreException {
        if (!requireMultipath().health.removePipe(id, graceful)) throw CoreException.of(CoreException.Reason.INVALID);
    }

    /** Starts a planned single-attachment drain if the remaining members cover both directions. */
    public boolean drainPipe(long id) throws CoreException {
        return capacity.drainPipe(requireMultipath(), id);
    }

    /** Checks the host hold operation before any setting in a batched update changes. */
    public void requirePipeHold() throws CoreException {
        if (!feat.multipath()) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
    }

    /** The attachment's hold at this owner turn, or null once retired. */
    public Boolean pipeHeld(long id) {
        Pipe p = pipes.get(id);
        if (p == null || (p.mp() != null && p.mp().retired())) return null;
        return p.held();
    }

    public void setPipe(long id, Tiers.PipeSettings o) throws CoreException {
        if (o.hold() != null) requirePipeHold();
        deadlines.changed(ProtocolTimeline.PATH);
        if (!requireMultipath().tiers.setPipe(id, o)) throw CoreException.of(CoreException.Reason.INVALID);
    }

    public void revalidatePipes(long id, boolean all) throws CoreException {
        if (!requireMultipath().probation.revalidate(id, all)) throw CoreException.of(CoreException.Reason.INVALID);
    }

    /** Changes the session's scheduling policy; the previous policy's state is discarded. */
    public void setPolicy(CoreConfig.Policy p) {
        deadlines.changed(ProtocolTimeline.PATH);
        policy = p;
        path.policyChanged();
        pipes.wakeWriters();
    }

    /** Sets a stream direction's own policy; null returns it to the session's. */
    public void setStreamPolicy(Stream st, CoreConfig.Policy p) {
        deadlines.changed(ProtocolTimeline.PATH);
        PathScheduler.streamPolicy(st, p);
        if (path instanceof PathSession mp) mp.scheduler.rebindCredit(st);
        pipes.wakeWriters();
    }

    /** Overrides the session's redundancy for a stream direction; null returns it to the default. */
    public void setRedundant(Stream st, Boolean on) {
        deadlines.changed(ProtocolTimeline.PATH);
        PathScheduler.streamRedundant(st, on == null ? 0 : on ? 1 : -1);
        pipes.wakeWriters();
    }

    /** A pool that dials for the session started (+1) or stopped (-1); its absence makes a suspension unattended. */
    public void attend(int delta) {
        if (path != null) path.attend(delta);
    }

    public boolean joinReady() {
        return !isClosing() && path.joinReady();
    }

    /** Closes a suspended session with ZMUX_RESUME_TIMEOUT (a listener's limit). */
    public void closeResumeTimeout() {
        if (state != SessionState.SUSPENDED) return;
        closeWith(new SessionError(SessionError.Kind.RESUME_TIMEOUT, TransportError.RESUME_TIMEOUT, 0, "", "",
                mp().resume.cause(), false), CloseFrame.of(false, TransportError.RESUME_TIMEOUT, 0, null));
    }

    // ---- record shaping ----

    private Shaping shaping() {
        Shaping active = pipes.shaping();
        if (active == null) {
            active = newShaping();
            pipes.shaping(active);
            active.published();
        }
        return active;
    }

    private Shaping newShaping() {
        if (accounts == null) {
            accounts = new Accounts(() -> Math.floorDiv(Time.sub(this.now, start), 1000));
            accounts.earn(null, earnedBeforeShaping);
            earnedBeforeShaping = 0;
        }
        return new Shaping(new Shaping.Port() {
            @Override public long now() { return now; }
            @Override public int preambleLimit() {
                return preambleInUse() ? (peerSeen ? streams.preambleLimit() : StreamTable.MAX_PREAMBLE) : 0;
            }
            @Override public int peerRecordLimit() { return tx.peerRecordLimit(); }
            @Override public boolean peerZmux() { return Session.this.peerZmux(); }
            @Override public boolean standaloneRoom(int earlier) { return ka.limitedRoom(now, earlier); }
            @Override public void markStandalone() { ka.markLimited(now); }
            @Override public boolean dataWaiting() { return !sched.isEmpty(); }
            @Override public boolean coverEligible(Pipe p) {
                if (!established || isClosing() || p.activeHeld() || p.out() == null || p.out().failed()) return false;
                Attach a = p.mp();
                if (a != null && (a.out() != Attach.OUT_ACTIVE || a.handshaking() || a.retired()
                        || (a.topologyExcluded() & Action.DIR_OUT) != 0)) return false;
                Pipe.OutLane lane = p.out().lane(0);
                return lane != null && lane.st.confirmed() && !lane.st.shut() && !lane.st.laneFirst()
                        && (p.id != 0 || lane.tx.tpSent());
            }
            @Override public long ackRelease(Pipe p) {
                if (ack == null) return Time.NEVER;
                return path instanceof PathSession m ? m.ackRelease(p) : ack.release();
            }
        }, pipes, accounts, cfg.shapingBudget(), shapingLimits, start);
    }

    /**
     * Installs f on every outbound pipe, replacing earlier instances, under the budget in force, Lightweight when
     * shaping is disabled; null: no machine.
     */
    public void setShaper(io.zmux.shaping.ShaperFactory f) {
        var budget = shapingBudget();
        setShaper(f, budget == null ? io.zmux.shaping.ShapingBudget.LIGHTWEIGHT : budget);
    }

    /** Installs f under budget, enabling shaping when it was disabled. */
    public void setShaper(io.zmux.shaping.ShaperFactory f, io.zmux.shaping.ShapingBudget budget) {
        java.util.Objects.requireNonNull(budget, "budget");
        installShaping(f, budget);
    }

    /**
     * Disables shaping on the send direction: every account freezes, the local ones included, and units, handshake
     * messages and peer quality reports go as they would unshaped until a shaper is installed again.
     */
    public void disableShaping() {
        installShaping(null, null);
    }

    private void installShaping(io.zmux.shaping.ShaperFactory f, io.zmux.shaping.ShapingBudget budget) {
        var shape = shapingCandidate();
        shape.setFactory(f, budget, shapingLimits, () -> publishShaping(shape));
    }

    /** Installs x on one outbound pipe until the next setShaper; false when the pipe has no outbound direction. */
    public boolean setPipeShaper(long pipe, io.zmux.shaping.Shaper x) {
        var shape = shapingCandidate();
        return shape.setPipe(pipe, x, () -> publishShaping(shape));
    }

    private Shaping shapingCandidate() {
        Shaping active = pipes.shaping();
        return active == null ? newShaping() : active;
    }

    private void publishShaping(Shaping shape) {
        pipes.shaping(shape);
        shape.published();
        deadlines.changed(ProtocolTimeline.Reason.SHAPING.bit());
    }

    void observeShaping(java.util.function.Consumer<io.zmux.shaping.Event> observer) {
        shaping().observe(observer);
    }

    /** A value that grows whenever a shaping counter changes; -1 when no shaper was ever set. */
    public long shapingSignature() {
        return (pipes.shaping() == null ? -1 : pipes.shaping().signature()) + handshakeFaults + handshakeUnplanned;
    }

    /** The shaping counters; null when no shaper was ever set. */
    public io.zmux.shaping.ShapingStats shapingStats() {
        if (pipes.shaping() == null && handshakeFaults == 0 && handshakeUnplanned == 0) return null;
        return shaping().stats(handshakeFaults, handshakeUnplanned);
    }

    /** The handshake shaper threw on a Join. */
    public void handshakeFault() { handshakeFaults++; }

    /** The handshake shaper had no plan for a Join's message. */
    public void handshakeUnplanned() { handshakeUnplanned++; }

    /** The counters of a Join's handshake, which exist with or without a shaper. */
    private long handshakeFaults, handshakeUnplanned;

    /**
     * Sets the quality band of one pipe, or (pipe negative) the default of the session's pipes;
     * false when the pipe has no outbound direction.
     */
    public boolean setQualityBand(long pipe, long rtt, double rateRatio, long minInterval) throws CoreException {
        return band(pipe, new QualityMonitor.Band(rtt, rateRatio, minInterval)); // minInterval 0: no floor
    }

    /** Turns pipe's quality reports off whatever the session's band is; false when it has no outbound direction. */
    public boolean offQualityBand(long pipe) throws CoreException {
        if (pipe < 0) throw new IllegalArgumentException("off is a pipe's setting");
        return band(pipe, QualityMonitor.Band.OFF);
    }

    /** Makes pipe follow the session's quality band again; false when it has no outbound direction. */
    public boolean clearQualityBand(long pipe) throws CoreException {
        return band(pipe, null);
    }

    private boolean band(long pipe, QualityMonitor.Band b) throws CoreException {
        Pipe p = null;
        if (pipe >= 0) {
            p = pipes.get(pipe);
            if (p == null) throw CoreException.of(CoreException.Reason.INVALID);
            if (p.out() == null) return false;
        }
        if (quality == null) {
            if (b == null) return true;
            quality = new QualityMonitor(this);
        }
        quality.band(p, b);
        return true;
    }

    /** Sets the capacity floor; it reports at once when the capacity is below it. */
    public void setCapacityFloor(double rate, double ratio) {
        if (quality == null) quality = new QualityMonitor(this);
        quality.setFloor(rate, ratio);
    }

    /** The multipath layer; only where multipath state (an {@link Attach}, a decision) shows it is in use. */
    PathSession mp() {
        return (PathSession) path;
    }

    /** A multipath layer of this session over its current pipes. */
    PathSession multiPath() {
        return new PathSession(cfg, peer, role == Role.INITIATOR, feat, stats, pipes, lanes, streamsView, sched, ack, ctl, conn, tx, ka, life,
                outbox, now, new PathPort(), exporterValue, joinPsk);
    }

    /** A single-pipe path layer of this session. */
    PathLayer singlePath() {
        return new SinglePath(new SinglePort());
    }

    /** The single-pipe behaviour behind {@link SinglePath}. */
    private final class SinglePort implements SinglePath.Port {
        @Override public boolean wantsControl(Pipe p, Pipe.OutLane ol) {
            return ol.lane == 0 && (tx.controlPending(true) || tx.datagramsPending(p, ol));
        }
        @Override public void write(RecordWriter w, Pipe p, Pipe.OutLane ol) { tx.writeSingle(w, p, ol); }

        @Override public void onPipeAck(io.zmux.internal.wire.Frame.AckEntries it) throws WireException { ack.onSinglePipeAck(it, pipes.get(0), now); }
        @Override public void inboundEnded(boolean failed, boolean allEnded, Throwable cause) { singleInboundEnded(failed, allEnded, cause); }
        @Override public void outboundFailed(Throwable cause) { closeWith(SessionError.pipesLost(cause), null); }
        @Override public OptionalLong srttMax() { return pipes.srttMax(); }
    }

    /** The session behind the multipath layer. */
    private final class PathPort implements PathSession.Port {
        @Override public CoreSessionPolicy sessionPolicy() { return sessionPolicy; }
        @Override public long authGeneration() { return authGeneration; }
        @Override public long now() { return now; }
        @Override public int firstBatchStreamCount() { return streams.count(); }
        @Override public StreamSend.FirstBatch firstBatch(int limit, Batch receipt) {
            return ack == null ? null : send.firstBatch(limit, tx::canSendNow, path, receipt);
        }
        @Override public void firstBatchAccepted(List<Long> streams) {
            Shaping sh = pipes.shaping();
            if (sh != null) for (long stream : streams) sh.endStreamCover(stream);
        }
        @Override public void applyBatch(Pipe pipe, byte[] frames) { Session.this.applyBatch(pipe, frames); }
        @Override public long joinPaddingRoom(OutputObservation output, String charge) { return handshakeRoom(output, charge); }
        @Override public long reserveJoinPadding(OutputObservation output, String charge, int bytes) {
            return Session.this.reserveJoinPadding(output, charge, bytes);
        }
        @Override public boolean shapingEnabled() {
            Shaping sh = pipes.shaping();
            return sh != null && !sh.disabled();
        }
        @Override public CoreConfig.Policy policy() { return policy; }
        @Override public void emit(Event e) { Session.this.emit(e); }
        @Override public void failLocal(WireException e) { Session.this.failLocal(e); }
        @Override public void closeWith(SessionError e, CloseFrame fr) { Session.this.closeWith(e, fr); }
        @Override public void checkLingerDone() { Session.this.checkLingerDone(); }
        @Override public boolean isClosing() { return Session.this.isClosing(); }
        @Override public long idleTimeout() { return Session.this.idleTimeout(); }
        @Override public long lingerTimeout() { return Session.this.lingerTimeout(); }
        @Override public SessionState state() { return state; }

        @Override
        public void prefixRepairChanged() { deadlines.changed(ProtocolTimeline.Reason.PREFIX_REPAIR.bit()); }

        @Override
        public void capacityChanged() {
            capacity.changed();
            if (quality != null && quality.floorSet()) quality.checkFloor();
        }

        @Override
        public void memberHealth(Pipe pipe, io.zmux.PipeHealth before, io.zmux.PipeHealth after) {
            if (path instanceof PathSession mp) capacity.healthChanged(mp, pipe, before, after);
        }

        @Override
        public void suspended(long graceDeadline) {
            deadlines.changed(ProtocolTimeline.Reason.RESUME.bit() | ProtocolTimeline.Reason.KEEPALIVE.bit());
            preSuspend = state;
            state = SessionState.SUSPENDED;
            stats.suspended(now);
            grace = graceDeadline;
            if (suspensionObservers != null) for (var observer : suspensionObservers) observer.accept(graceDeadline);
        }

        @Override
        public void resumed() {
            stats.resumed(now);
            deadlines.changed(ProtocolTimeline.Reason.RESUME.bit() | ProtocolTimeline.Reason.KEEPALIVE.bit());
            state = preSuspend;
            if (life.goAwaySent() || life.goAwayReceived()) state = SessionState.DRAINING;
            grace = Time.NEVER;
            ka.activity(now);
        }
    }

    /** The session behind the stream components and the path layer's view of the streams. */
    private final class StreamsPort implements StreamTable.Port, StreamSend.Port, StreamRecv.Port, StreamsView {
        @Override public void memoryCommand(Runnable command) { onOwner.accept(command); }

        @Override public long now() { return now; }
        @Override public void holdCredit(Stream st) { tx.holdCredit(st); }
        @Override public void wantWrite() {
            deadlines.changed(ProtocolTimeline.Reason.PACING.bit() | ProtocolTimeline.Reason.SHAPING.bit()
                    | ProtocolTimeline.Reason.KEEPALIVE.bit());
            pipes.wakeWriters();
        }
        @Override public SessionError error() { return err; }
        @Override public boolean established() { return established; }
        @Override public boolean peerKnown() { return peerSeen; }
        @Override public boolean earlySending() { return earlyPending && !earlyWritesBlocked; }
        @Override public TransportParams peer() { return earlyPending ? rememberedPlain : peer; }
        @Override public Features features() { return feat; }
        @Override public boolean responder() { return role == Role.RESPONDER; }
        @Override public void reset(Stream st, long code) { send.reset(st, code); }
        @Override public void rejectSend(Stream st) { send.reject(st); }
        @Override public void stopRecv(Stream st, long code) { recv.stop(st, code); }
        @Override public void readAdvanced() { life.readAdvanced(now); }
        @Override public void unreadDrained() {
            if (state == SessionState.CLOSING) life.checkReads(now);
        }
        @Override public void duplicateReceived(long n) {
            stats.duplicateReceived(n);
            Pipe p = rx.rxPipe();
            if (p != null && p.mp() != null) p.mp().ret.duplicate(n);
        }
        @Override public void endStreamCover(long id) {
            if (pipes.shaping() != null) pipes.shaping().endStreamCover(id);
        }
        @Override public void discarded(Stream st) {
            packets.discarded(st);
            if (path instanceof PathSession mp) mp.retention.discarded(st);
            lanes.unbind(st);
            if (pipes.shaping() != null) pipes.shaping().stream(io.zmux.shaping.EventKind.STREAM_END, st.id);
        }
        @Override public void opened(Stream st) {
            dg.releaseHeld(st);
            if (pipes.shaping() != null) {
                long id = st.id;
                // We never send a frame on a peer's unidirectional stream: its open creates no cover intent.
                boolean cover = Stream.isBidiId(id) || StreamTable.isLocalId(id, role == Role.RESPONDER);
                pipes.shaping().stream(io.zmux.shaping.EventKind.STREAM_OPEN, id, cover);
            }
        }
        @Override public long sendBuffer() { return cfg.sendBuffer(); }
        @Override public void unretain(long n) { path.unretain(n); }

        @Override public Stream get(long id) { return streams.get(id); }
        @Override public boolean pinId(Stream st) {
            if (st.idSet) return true;
            if (!streams.idAvailable(Stream.typeIndex(st.bidi))) return false;
            try { streams.pinId(st); return true; } catch (CoreException e) { return false; }
        }
        @Override public Iterable<Stream> live() { return streams.live(); }
        @Override public long localLimit(int t) { return streams.localLimit(t); }
        @Override public long remoteLimit(int t) { return streams.remoteLimit(t); }
        @Override public boolean streamsBlockedAtLimit(int t) { return streams.streamsBlockedAtLimit(t); }
        @Override public void releaseAcked(Stream st, long upTo) { send.release(st, upTo); }
        @Override public void sendTerminal(Stream st, int sendState) { send.sendTerminal(st, sendState); }
    }

    /** The session behind the lanes, the record receiver and the transmitter. */
    private final class IoPort implements Lanes.Port, RecordReceiver.Port, Transmitter.Port {
        @Override public long now() { return now; }
        @Override public SessionState state() { return state; }
        @Override public boolean established() { return established; }
        @Override public boolean peerKnown() { return peerSeen; }
        @Override public boolean earlySending() { return earlyPending; }
        @Override public boolean earlyWritesBlocked() { return earlyWritesBlocked; }
        @Override public void earlyStreamSent() { earlyStreamSent = true; }
        @Override public boolean peerIsZmux() { return peer.isZmux(); }

        @Override public boolean datagramAckDue() { return nextDatagramAck() <= now; }

        @Override public void writeDatagramAcks(RecordWriter writer) {
            if (dg.reportPending()) dg.feedback().write(writer, now, feedbackInboundPipes(), feedbackRtt);
        }
        @Override public boolean closing() { return isClosing(); }
        @Override public Features features() { return feat; }
        @Override public TransportParams peer() { return peer; }
        @Override public boolean urgentLane(Stream st) { return path.urgentLane(st); }
        @Override public void failLocal(WireException e) { Session.this.failLocal(e); }
        @Override public void laneAdvanced() {
            if (life.closeWait()) {
                life.laneAdvanced(now);
                recheckCloseWait();
            }
        }

        @Override public Gates gates() { return gates; }
        @Override public void peerParams(TransportParams tp) throws WireException { processPeerParams(tp); }
        @Override public void dispatch(Pipe p, io.zmux.internal.wire.Frame f, ReadBuf buf) throws WireException { Session.this.dispatch(p, f, buf); }

        @Override
        public void closingFrame(Pipe p, io.zmux.internal.wire.Frame f, ReadBuf buf) {
            try {
                dispatch(p, f, buf);
            } catch (WireException ignored) {
                // The session is closing already.
            }
        }

        @Override public void charge() { Session.this.charge(); }

        @Override
        public void recorded(Pipe p, Pipe.InLane il, long posBytes, boolean elicit, boolean pipePing, boolean pingOnly, boolean traffic,
                             boolean activity) {
            Session.this.recorded(p, il, posBytes, elicit, pipePing, pingOnly, traffic, activity);
        }

        @Override public void timedAck(Pipe p, Pipe.InLane lane, long timestamp) {
            if (peerQuality != null && peerQuality.timedAck(p, lane, now, timestamp)) capacity.changed();
        }

        @Override public void quality(Pipe p, Pipe.InLane lane, io.zmux.internal.wire.Frame f) {
            if (peerQuality.receive(p, lane, f, now, cfg.local().initialMaxData)) capacity.changed();
        }

        @Override public long srtt() { return Session.this.srtt(); }
        @Override public AckEngine ack() { return ack; }
        @Override public PeerQuality peerQuality() { return feat.peerQuality() ? peerQuality : null; }
        @Override public Pacer pacer() { return pacer; }
        @Override public PathLayer path() { return path; }
        @Override public void closeSent() { closeSentOn(); }
        @Override public void earn(Pipe p, long n) {
            if (accounts == null) earnedBeforeShaping += Math.min(n, Long.MAX_VALUE - earnedBeforeShaping);
            else accounts.earn(p == null ? null : p.accounts(), n);
        }
        @Override public void closeRead() { checkLingerDone(); }
        @Override public void closeWaitDone() { endCloseWait(); }
    }
}
