package io.zmux.internal.loop;

import io.zmux.internal.core.TimerHeap;
import io.zmux.CarrierSample;
import io.zmux.PipeStats;
import io.zmux.internal.diag.PipeSnapshot;
import io.zmux.carrier.CarrierChannel;
import io.zmux.internal.core.Datagrams;
import io.zmux.internal.core.Action;
import io.zmux.internal.core.CarrierAdmission;
import io.zmux.internal.core.Joins;
import io.zmux.internal.core.Batch;
import io.zmux.internal.core.HandshakePlans;
import io.zmux.internal.buffer.ReadBuf;
import java.nio.ByteBuffer;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.Event;
import io.zmux.internal.join.Kdf;
import io.zmux.internal.core.OfferReceipt;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.SessionCapacity;
import io.zmux.internal.core.SessionError;
import io.zmux.internal.core.SessionState;
import io.zmux.internal.core.Time;
import io.zmux.internal.core.Waiter;
import io.zmux.internal.platform.Logs;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.spi.AttachmentRelease;
import io.zmux.internal.util.Atomics;
import io.zmux.internal.util.Bufs;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Drives one core session on its loop: feeds carrier input, writes batches while the core
 * wants to write, fires wake-ups, applies carrier actions, delivers events and keeps the
 * session's one timer. Application threads reach it only through its {@link #mailbox}
 * and {@link #post}.
 */
public final class SessionRuntime implements SessionHost.RoundEnd {
    final SessionHost loop;
    final Session core;
    private final CarrierSet carriers = new CarrierSet(this);
    private final CarrierCapacity carrierCapacity = new CarrierCapacity(this);
    private ArrayList<Waiter> wakes;
    private ArrayList<Action> actions;
    /** Operations registered with the core (loop only), settled when the session ends. */
    private Operation<?> live;
    private final Mailbox mailbox;
    private final EventQueue events;
    private Consumer<Event> eventSink;
    private final DriverHooks hooks;
    private io.zmux.carrier.HandshakeShaper handshakeShaper;
    private volatile io.zmux.SessionPolicy policySnapshot;

    public io.zmux.SessionPolicy sessionPolicy() { return policySnapshot; }

    /** Commit the owner's settings before publishing all fields, including the authorizer, together. */
    public void setSessionPolicy(io.zmux.internal.core.CoreSessionPolicy settings, io.zmux.SessionPolicy policy)
            throws CoreException {
        boolean revoke = policy.revokeJoinAuthorization();
        var snapshot = revoke ? policy.withRevokeJoinAuthorization(false) : policy;
        core.setSessionPolicy(settings, revoke);
        policySnapshot = snapshot;
    }

    private final SerialCallbacks callbacks = new SerialCallbacks(this);
    /**
     * Future completions of this session, in the order the loop settled them. Never closed:
     * operations failed by the session's end still complete. Not a hook context, so blocking
     * calls stay allowed there.
     */
    private final SerialCallbacks completions = new SerialCallbacks();

    SerialCallbacks completions() { return completions; }

    /** Whether the calling thread runs this session's completions now. */
    public boolean onCompletionContext() { return SerialCallbacks.onContext(completions); }
    /** Events handed to the tracer and not yet delivered (the loop adds, the hook context subtracts). */
    private final java.util.concurrent.atomic.AtomicInteger traceBacklog = new java.util.concurrent.atomic.AtomicInteger();
    /** Events lost to a full backlog and not yet reported (loop only). */
    private long traceLost;
    private boolean receiveHookBusy;
    /** The tracer was told of the establishment (loop only). */
    private boolean traceEstablished;
    /** The application events that arrived before the establishment, for the tracer (loop only; null once established). */
    private List<io.zmux.SessionEvent> heldApplication;
    /** CLOSED was delivered: the tracer is told nothing more, nor does the event queue take anything (loop only). */
    private boolean ended;
    private static final java.util.concurrent.atomic.AtomicLong IDS = new java.util.concurrent.atomic.AtomicLong();
    /** The session's identity in this process. */
    private final io.zmux.SessionId id = new io.zmux.SessionId(IDS.incrementAndGet());
    public io.zmux.SessionId id() { return id; }

    /** Listener snapshots are published on the owner loop, never by reading a foreign core. */
    public record Resources(SessionState state, long bytes, long suspendedAt) {}
    private volatile Resources resources = new Resources(SessionState.ESTABLISHING, 0, 0);
    private Consumer<Resources> resourceListener;
    public Resources resources() { return resources; }
    public void resourceListener(Consumer<Resources> listener) { resourceListener = listener; }
    void publishResources() {
        var memory = core.sharedBudget();
        if (resourceListener == null && memory == null) return;
        SessionState state = core.state();
        long at = state == SessionState.SUSPENDED ? resources.state() == state ? resources.suspendedAt() : now() : 0;
        long bytes = state == SessionState.SUSPENDED ? core.netReleasable() : 0;
        if (state != resources.state() || bytes != resources.bytes() || at != resources.suspendedAt()) {
            SessionState previous = resources.state();
            resources = new Resources(state, bytes, at);
            if (memory != null && (state == SessionState.SUSPENDED || previous == SessionState.SUSPENDED))
                memory.ledger().suspended.publish(this, resources);
            if (resourceListener != null) resourceListener.accept(resources);
        }
    }

    /** The outbound datagram limiter, called only by application threads. */
    public io.zmux.helper.Limiter datagramSendLimiter() { return hooks.datagramSend(); }

    /** The tracer's backlog per session: events accepted and not yet delivered; established, dropped and closed take no room. */
    static final int TRACE_BACKLOG = 256;

    private void trace(Event event) {
        var sink = hooks.tracer();
        if (sink == null) return;
        switch (event.kind()) {
            case ESTABLISHED -> {
                traceEstablished = true;
                callbacks.execute(() -> sink.established(id));
                // The application events that came first follow, in order.
                var held = heldApplication;
                heldApplication = null;
                if (held != null) for (var view : held) traceEvent(sink, view);
            }
            case CLOSED -> {
                // Nothing follows: the loss count that stands before it, then the end.
                reportLost(sink);
                callbacks.execute(() -> sink.closed(id, event.error()));
            }
            default -> {
                var view = sink.view(event);
                if (view != null) traceEvent(sink, view);
            }
        }
    }

    /** Hands an event to the tracer, or counts it lost when the backlog is full; a count already lost is reported first. */
    private void traceEvent(DriverHooks.TraceSink sink, io.zmux.SessionEvent view) {
        if (traceBacklog.get() >= TRACE_BACKLOG) {
            traceLost++;
            return;
        }
        reportLost(sink);
        traceBacklog.incrementAndGet();
        callbacks.execute(() -> {
            try { sink.event(id, view); }
            finally { traceBacklog.decrementAndGet(); }
        });
    }

    /** Queues the count of events lost since the last report, where they stood: before the next accepted event or the end. */
    private void reportLost(DriverHooks.TraceSink sink) {
        long lost = traceLost;
        if (lost == 0) return;
        traceLost = 0;
        callbacks.execute(() -> sink.dropped(id, lost));
    }

    private void runHooks() {
        if (core.state() == SessionState.CLOSING || core.state() == SessionState.CLOSED) return;
        if (hooks.allowWindowGrowth() != null) {
            long proposal = core.tuner().proposal();
            if (proposal >= 0) {
                long delta = core.tuner().increase(proposal);
                callbacks.execute(() -> {
                    boolean allowed;
                    try { allowed = hooks.allowWindowGrowth().test(delta); }
                    catch (RuntimeException | AssertionError e) { allowed = false; }
                    boolean answer = allowed;
                    post(() -> {
                        core.setNow(now());
                        core.tuner().applyProposal(proposal, answer);
                    });
                });
            }
        }
        if (!receiveHookBusy && hooks.datagramReceive() != null) {
            Datagrams.Limited data = core.datagrams().pollLimited();
            if (data != null) {
                receiveHookBusy = true;
                callbacks.execute(() -> {
                    // tryAcquire(n, n) for the whole payload; a failing limiter counts as nothing taken.
                    boolean accepted = data.active() && io.zmux.helper.Permit.police(hooks.datagramReceive(), data.bytes());
                    // The grant was taken: it is refunded when the queue refuses the datagram, and here when the session
                    // is gone and cannot take the answer (this runs on the callback context, not on the loop).
                    if (!post(() -> {
                        receiveHookBusy = false;
                        if (!core.deliverDatagram(data, !accepted) && accepted) {
                            callbacks.execute(() -> io.zmux.helper.Permit.refund(hooks.datagramReceive(), data.bytes()));
                        }
                    }) && accepted) {
                        io.zmux.helper.Permit.refund(hooks.datagramReceive(), data.bytes());
                    }
                });
            }
        }
    }

    /** Operations waiting for a pipe state change (joins). */
    private final ArrayList<Waiter> pipeWaiters = new ArrayList<>();
    /** Peer joins the core holds until establishment. */
    private final ArrayList<HeldJoin> heldJoins = new ArrayList<>();
    private final CompletableFuture<SessionError> closed = new CompletableFuture<>();
    private final Runnable shutdownHook = () -> failInternalNow(new IllegalStateException("event loop closed"));
    private boolean finished;
    private long inputBatch;
    private boolean domainInputChecked;

    /**
     * Applies one bounded batch of available input before judging the remaining waits.
     * Returns false if the session had already finished.
     */
    boolean applyArrivedInput() {
        if (finished) return false;
        // Host waits and protocol timers in the same turn share one read budget.
        long batch = loop.timerBatch();
        if (domainInputChecked || (batch != 0 && batch == inputBatch)) return true;
        inputBatch = batch;
        domainInputChecked = runningDomainTimers;
        carriers.readPending();
        markDirty();
        return true;
    }

    private final TimerHeap.Timer timer = new TimerHeap.Timer() {
        @Override
        public void fire(long now) {
            try {
                if (core.inputTimeoutDue(now) && applyArrivedInput()) {
                    if (core.state() == SessionState.CLOSED) { markDirty(); return; }
                    // Judge at a reading taken after that input was applied, never before it (as Go and Rust do).
                    now = Math.max(now, now());
                }
                core.handleTimeout(now);
            } catch (RuntimeException | AssertionError | StackOverflowError e) {
                internalError(e);
                return;
            }
            markDirty();
        }
    };

    /** A driver for core; every method runs on loop. eventSink receives events on the loop (may be null). */
    SessionRuntime(SessionHost loop, Session core, DriverHooks hooks) {
        this.loop = loop;
        this.core = core;
        core.pipes().sharedWriter(this::sharedReady);
        this.hooks = hooks;
        policySnapshot = hooks.joinPolicy().initialPolicy();
        handshakeShaper = hooks.handshakeShaper();
        if (handshakeShaper == null && core.config().shaper() != null) handshakeShaper = core.config().shaper().handshakeShaper();
        publishSnapshots();
        pickers = new PickerBridge(core, hooks.picker());
        mailbox = new Mailbox(loop, this);
        events = new EventQueue();
        // Native counter samples are stamped by the carrier, including before this session existed.
        long nativeOrigin = CarrierSampler.nanoTime();
        long sessionOrigin = now();
        java.util.function.LongUnaryOperator sampleClock = at -> clockDomain() == io.zmux.ClockDomain.system()
                ? Clock.fromNanoTime(at) : Time.add(sessionOrigin, Time.sub(at, nativeOrigin));
        core.sampleClock(sampleClock);
        core.carrierLoss(pipe -> {
            var connection = carriers.carrierConnection(pipe);
            var interval = connection == null ? null : connection.publishedLoss();
            if (interval == null) return null;
            long sampledAt = sampleClock.applyAsLong(interval.end());
            long validUntil = Time.add(sampledAt, 60 * Time.SECOND);
            long at = core.now();
            return sampledAt <= at && at < validUntil
                    ? new LossEvidence(new io.zmux.CapacitySnapshot.ObservedLoss(interval, sampledAt, validUntil)) : null;
        });
        core.pool(loop.pool);
        core.onReceiveRoom(() -> post(core::receiveRoom));
        core.onMemoryCommand(this::post);
        core.streams().onDiscard(lanes::discarded);
        LaneRoutes.add(this); // the process routes lanes naming this session's Lane Key to it
    }

    /** Publishes record, native and Join policy in a single owner turn. */
    public void installShaper(io.zmux.shaping.ShaperFactory factory, io.zmux.shaping.ShapingBudget budget) {
        var handshake = factory == null ? null : factory.handshakeShaper();
        core.setShaper(factory, budget);
        handshakeShaper = handshake;
    }

    /** Disables shaping in a single owner turn: Join messages go unplanned until a shaper is installed again. */
    public void disableShaping() {
        core.disableShaping();
        handshakeShaper = null;
    }

    /** Carries a native loss interval and its session-clock observation metadata. */
    public record LossEvidence(io.zmux.CapacitySnapshot.ObservedLoss observed) implements io.zmux.internal.core.PathEvidence.Loss {
        @Override public long sampledAt() { return observed.sampledAt(); }
        @Override public long validUntil() { return observed.validUntil(); }
        @Override public Object connection() { return observed.interval().carrierId(); }
        @Override public long counterGeneration() { return observed.interval().generation(); }
        @Override public long sent() { return observed.interval().sent(); }
        @Override public long lost() { return observed.interval().lost(); }
        @Override public Object source() { return java.util.Map.entry(observed.interval().source(), observed.interval().unit()); }
    }

    private boolean transferScheduled;

    /** Stage a funded datagram. The first entry schedules the transfer for the entire burst. */
    public void queueDatagram(io.zmux.internal.core.Datagrams.Out entry) throws CoreException {
        var queue = core.datagrams();
        synchronized (queue) {
            try {
                queue.offerStaged(entry);
            } catch (CoreException failure) {
                queue.discardStaged(entry);
                throw failure;
            }
            if (transferScheduled) return;
            transferScheduled = true;
            if (!mailbox.offer(datagramTransfer)) {
                transferScheduled = false;
                queue.discardStaged(queue.pollStaged());
                throw CoreException.session(terminal());
            }
        }
    }

    private final Mailbox.Command datagramTransfer = new Mailbox.Command() {
        @Override public void run() {
            var queue = core.datagrams();
            long drops;
            int count;
            synchronized (queue) {
                count = queue.stagedCount();
                drops = queue.takeStagedDrops();
            }
            queue.recordEvictions(drops);
            while (count-- > 0) {
                io.zmux.internal.core.Datagrams.Out entry;
                synchronized (queue) {
                    if (queue.stagedCount() == 0) break;
                    entry = queue.pollStaged();
                }
                core.transferDatagram(entry);
            }
            synchronized (queue) {
                transferScheduled = queue.stagedCount() > 0;
                if (transferScheduled && !mailbox.offer(this)) abandon(null);
            }
        }

        @Override public void abandon(Throwable failure) {
            var queue = core.datagrams();
            synchronized (queue) {
                transferScheduled = false;
                while (queue.stagedCount() > 0) queue.discardStaged(queue.pollStaged());
            }
        }
    };

    /** The session's command queue. */
    public Mailbox mailbox() { return mailbox; }

    public io.zmux.PipeAccounting.Ticket accounting(long pipe) { return carriers.ticket(pipe); }

    public java.util.concurrent.CompletionStage<Void> attachmentClosed(long pipe) { return carriers.pipeClosed(pipe); }

    public SessionHost loop() { return loop; }

    public io.zmux.ClockDomain clockDomain() { return hooks.clockDomain(); }

    public long now() { return clockDomain().now(); }

    // PipeStats publishes System.nanoTime instants even when protocol ages use a custom clock.
    private long statsTime(long nano) {
        return clockDomain() == io.zmux.ClockDomain.system() ? Clock.fromNanoTime(nano) : now();
    }

    Operation.Deadlines operations;
    private TimerHeap domainTimers;
    private long armedDomainDeadline = Time.NEVER;
    private long domainGeneration;
    private Runnable cancelDomainWake;
    private boolean runningDomainTimers;

    boolean scheduled(TimerHeap.Timer key) { return key.deadline() != Time.NEVER; }

    void schedule(TimerHeap.Timer key, long deadline) {
        if (clockDomain() == io.zmux.ClockDomain.system()) {
            loop.schedule(key, deadline);
            return;
        }
        if (domainTimers == null) {
            if (deadline == Time.NEVER) return;
            domainTimers = new TimerHeap();
        }
        domainTimers.schedule(key, deadline);
        if (!runningDomainTimers) rearmDomain();
    }

    private void rearmDomain() {
        long deadline = domainTimers.earliest();
        if (deadline == armedDomainDeadline) return;
        armedDomainDeadline = deadline;
        long generation = ++domainGeneration;
        if (cancelDomainWake != null) {
            cancelDomainWake.run();
            cancelDomainWake = null;
        }
        if (deadline != Time.NEVER) {
            var cancel = clockDomain().schedule(deadline, () -> loop.tryExecute(() -> fireDomain(generation)));
            if (generation == domainGeneration) cancelDomainWake = cancel;
            else cancel.run();
        }
    }

    private void fireDomain(long generation) {
        if (generation != domainGeneration) return;
        ++domainGeneration;
        armedDomainDeadline = Time.NEVER;
        cancelDomainWake = null;
        runningDomainTimers = true;
        try {
            domainTimers.fireDue(now());
        } finally {
            runningDomainTimers = false;
            domainInputChecked = false;
            rearmDomain();
        }
    }

    public Session core() { return core; }

    /** Completed with the terminal error once the session is CLOSED (on the callback executor). */
    public CompletableFuture<SessionError> closedFuture() { return closed; }

    /** Arms a capacity deadline using the session owner's protocol timer heap. */
    public Runnable capacityDeadline(long deadline, Runnable onDue) {
        var deadlineTimer = new TimerHeap.Timer() {
            @Override public void fire(long now) {
                // It judges after the input already held: applying it settles what it confirms (a pipe's
                // attachment), so a confirmation in it came in time.
                if (applyArrivedInput() && finished) return;
                onDue.run();
            }
        };
        schedule(deadlineTimer, deadline);
        return () -> {
            if (loop.inLoop()) schedule(deadlineTimer, Time.NEVER);
            else loop.tryExecute(() -> schedule(deadlineTimer, Time.NEVER));
        };
    }

    /** Internal, removable terminal observation; the callback performs no application work. */
    public Runnable watchClosed(java.util.function.Consumer<SessionError> observer) {
        return watchEnd(observer, false);
    }

    /** Internal observation of terminal arbitration before final carrier cleanup. */
    public Runnable watchEnding(java.util.function.Consumer<SessionError> observer) {
        return watchEnd(observer, true);
    }

    private Runnable watchEnd(java.util.function.Consumer<SessionError> observer, boolean ending) {
        var active = new java.util.concurrent.atomic.AtomicBoolean(true);
        Runnable[] shutdown = new Runnable[1];
        var signal = new io.zmux.internal.core.Waiter() {
            @Override public void wake() {
                if (!active.compareAndSet(true, false)) return;
                withdrawEndWait(this, ending);
                loop.removeShutdownHook(shutdown[0]);
                observer.accept(terminal());
            }
        };
        shutdown[0] = signal::wake;
        Runnable install = () -> {
            if (!active.get()) return;
            loop.onShutdown(shutdown[0]);
            if (ending ? core.waitEnding(signal) : core.waitClosed(signal)) signal.wake();
        };
        if (loop.inLoop()) install.run();
        else if (!loop.tryExecute(install)) closed.whenComplete((error, cause) -> {
            if (active.compareAndSet(true, false)) observer.accept(error == null ? terminal() : error);
        });
        return () -> {
            active.set(false);
            loop.tryExecute(() -> { withdrawEndWait(signal, ending); loop.removeShutdownHook(shutdown[0]); });
        };
    }

    private void withdrawEndWait(Waiter signal, boolean ending) {
        if (ending) core.cancelEndingWait(signal);
        else core.cancelClosedWait(signal);
    }

    /** The session's transports (tests). */
    CarrierSet carriers() { return carriers; }

    /** Attaches the bootstrap transport and starts it (unless a listener already did): its inbound; on the loop. */
    CarrierSet.Attached attachBootstrap(Transport c) throws NotAdmitted {
        return attachBootstrap(admitBootstrap(c, OfferReceipt.NONE));
    }

    /** The session does not take the carrier it was to start on. */
    static final class NotAdmitted extends java.io.IOException {
        @java.io.Serial private static final long serialVersionUID = 1L;

        NotAdmitted(String reason) { super(reason); }
    }

    /** What the session holds for a bootstrap carrier it is still to take over; used once, by one of the two ways. */
    static final class BootAdmission {
        private final Transport carrier;
        private final Runnable edge;
        private final CarrierCapacity.Lease lease;
        private final io.zmux.internal.core.HandshakeAdmission handshake;

        private BootAdmission(Transport carrier, Runnable edge, CarrierCapacity.Lease lease, io.zmux.internal.core.HandshakeAdmission handshake) {
            this.carrier = carrier;
            this.edge = edge;
            this.lease = lease;
            this.handshake = handshake;
        }

        /** The session will not start on the carrier, which stays with its owner. */
        void cancel() {
            handshake.cancel();
            lease.releaseAfter(rejectedCarrierRelease(carrier));
            edge.run();
        }
    }

    /**
     * Admits c, which bears offer, as the bootstrap carrier: every check that may refuse it, and none touches it.
     * Parameters of a listener are on it before the session is known.
     */
    BootAdmission admitBootstrap(Transport c, OfferReceipt offer) throws NotAdmitted {
        Runnable edge = Nesting.tryAttach(this, c.info().connection());
        if (edge == null) throw new NotAdmitted("nested carrier would form a cycle");
        String refusal;
        if (!carriers.accountingAdmits(c, 0, c.directions())) refusal = "bootstrap accounting sources rejected";
        else {
            core.setNow(now());
            // Its dispatch times are System.nanoTime stamps from before attachment.
            var handshake = core.admitHandshake(c.handshakeCost(), offer, System.nanoTime());
            if (handshake == null) refusal = "bootstrap handshake exceeds shaping profile";
            else {
                var lease = carrierCapacity.acquire(c);
                if (lease != null) return new BootAdmission(c, edge, lease, handshake);
                handshake.cancel();
                refusal = "bootstrap carrier capacity exhausted";
            }
        }
        edge.run();
        throw new NotAdmitted(refusal);
    }

    /** Takes the admitted carrier over. */
    CarrierSet.Attached attachBootstrap(BootAdmission admission) {
        Transport c = admission.carrier;
        boot = c;
        bootTls = c.tlsSession();
        loop.onShutdown(shutdownHook);
        var carrier = c.info().carrier();
        if (!bootstrapVariant.isEmpty()) carrier = carrier.withVariant(bootstrapVariant);
        core.setNow(now());
        core.attachBootstrap(carrier, carrier, admission.handshake);
        core.pipes().setCarrierConn(0, c.info().connection());
        var activation = hooks.joinPolicy().beforeActive();
        if (activation != null && core.transportRole() == io.zmux.internal.core.CoreConfig.Role.RESPONDER) {
            // Pipe 0 writes only its transport parameters until the hook returns.
            core.holdActive(0, io.zmux.internal.core.HoldState.PRESENTING);
            bootHold = new BootHold(activation);
        }
        var in = carriers.attach(c, 0, 0, admission.edge);
        admission.lease.releaseAfter(in.attachment.completion());
        markDirty();
        return in;
    }

    private volatile SessionBootstrap unaccepted;

    public void awaitingAccept(SessionBootstrap boot) { unaccepted = boot; }

    public boolean awaitingAccept() { return unaccepted != null; }

    public void shutdownFromListener(long code, byte[] phrase, String reason) {
        var boot = unaccepted;
        if (boot == null) core.shutdown(code, phrase);
        else boot.shutdown(this, reason);
    }

    /** The listener ends the setup of this session, which still owns its carrier: it closes with reason. On the loop. */
    void endSetup(SetupOutcome.Close reason) {
        if (finished || reason == null) return;
        core.setNow(now());
        core.closeSetup(reason.application(), reason.code(), reason.reason());
        markDirty();
    }

    /** Sets the event sink; on the loop, before the first round. */
    public void eventSink(Consumer<Event> sink) {
        eventSink = sink;
    }

    /** The custom scheduling policies; run on the loop. */
    public final PickerBridge pickers;

    // ---- stream lanes ----

    /** The session's stream lanes; their loop side. */
    public final LaneTable lanes = new LaneTable(this);

    // ---- pipes ----

    private static io.zmux.internal.join.Framing joinFraming(Transport c) {
        return c.info().carrier().framing() == io.zmux.internal.core.Framing.RECORDS
                ? io.zmux.internal.join.Framing.MESSAGE : io.zmux.internal.join.Framing.STREAM;
    }

    private static byte[] unit(ByteBuffer data, int pos, int lim) {
        byte[] b = new byte[lim - pos];
        Bufs.get(data, pos, b);
        return b;
    }

    /** The owner keeps the structural receipt until the gate's carrier proves its write or retires. */
    private abstract class HandshakeGate extends TimerHeap.Timer implements Inbound {
        private Batch inFlight;
        private final long outputPipe;
        private final Joins.PeerJoin peerJoin;

        HandshakeGate(long outputPipe, Joins.PeerJoin peerJoin) {
            this.outputPipe = outputPipe;
            this.peerJoin = peerJoin;
        }

        final void writeUnit(Transport carrier, byte[] bytes, HandshakePlans.Padding padding) {
            Batch batch = new Batch();
            batch.wrap(io.zmux.carrier.OutboundBatch.of(ByteBuffer.wrap(bytes)));
            batch.handshakePadding(padding);
            writeUnit(carrier, batch);
        }

        final void writeUnit(Transport carrier, Batch batch) {
            var info = carrier.info().carrier();
            core.submitHandshake(batch, outputPipe, peerJoin, info.framing() == io.zmux.internal.core.Framing.RECORDS, now());
            inFlight = batch;
            try {
                carrier.write(batch);
            } catch (RuntimeException | Error failure) {
                abandonWrite();
                throw failure;
            }
        }

        @Override public final void progress(Transport carrier, Batch batch, int prefix) {
            if (batch != inFlight) return;
            core.setNow(now());
            batch.handshakeProgress(prefix, false);
            markDirty();
        }

        @Override public final void written(Transport carrier, Batch batch, int prefix, Throwable cause) {
            boolean current = batch == inFlight;
            try {
                if (current) core.setNow(now());
                batch.releaseAfterWrite(prefix);
            } finally {
                if (current) inFlight = null;
            }
            if (current) {
                if (finished) publishSnapshots();
                else markDirty();
                unitWritten(cause);
            }
        }

        final void abandonWrite() { settleWrite(-1); }

        private void settleWrite(int prefix) {
            Batch batch = inFlight;
            if (batch == null) return;
            core.setNow(now());
            try {
                batch.handshakeProgress(prefix, true);
            } finally {
                inFlight = null;
            }
            if (finished) publishSnapshots();
            else markDirty();
        }

        abstract void unitWritten(Throwable cause);
    }

    private static java.util.concurrent.CompletionStage<Void> rejectedCarrierRelease(Transport c) {
        if (c.setup() == CarrierSetup.NONE) {
            return c.whenClosed().handle((v, e) -> c.writesReleased()).thenCompose(stage -> stage);
        }
        return c.setup().closed();
    }

    /** The local endpoint's handshake on a JOINING attachment: nothing read reaches the session before the Reply verifies. */
    private final class JoinerGate extends HandshakeGate {
        final Transport c;
        final long id;
        final int dir;
        final Runnable edge;
        final JoinAttempt future;
        final CarrierCapacity.Lease lease;
        /** What the carrier's handshakes paid: the attachment takes it over once its Confirm is written. */
        final io.zmux.internal.core.HandshakeAdmission admitted;
        final long due = Time.add(core.now(), joinWait());
        final io.zmux.internal.join.Framing framing;
        private final Waiter capacityReady = new Waiter() {
            @Override public void wake() { hello(); }
        };
        boolean helloWritten, verified, confirming, done, inputEnded, endedGracefully;
        Joins.Finished finishedJoin;
        /** The Hello's Reply reader, once the Hello is made. */
        Joins.ReplyReader reply;
        /** Why the attempt gave up the Join while this gate keeps reading its carrier; null while the Join is the attempt's. */
        Throwable withdrawn;

        JoinerGate(Transport c, long id, int dir, Runnable edge, JoinAttempt future, CarrierCapacity.Lease lease,
                   io.zmux.internal.core.HandshakeAdmission admitted) {
            super(id, null);
            this.admitted = admitted;
            this.c = c;
            this.id = id;
            this.dir = dir;
            this.edge = edge;
            this.future = future;
            this.lease = lease;
            framing = joinFraming(c);
        }

        void begin() {
            joinerGates.put(id, this);
            c.taken();
            c.start(this);
            schedule(this, due);
            hello();
        }

        private void hello() {
            if (!withinDeadline()) return;
            String message;
            for (;;) {
                long observed = core.capacityRevision();
                try {
                    message = core.joinPrepare(id, now());
                } catch (CoreException e) {
                    fail(e);
                    return;
                }
                markDirty();
                if (message != null) break;
                if (!core.waitCapacity(observed, capacityReady)) return;
            }
            joinPlan(this, c, message, () -> !done, this::assemble);
        }

        private void assemble(io.zmux.carrier.HandshakeShaper.UnitPlan plan) {
            if (!withinDeadline()) return;
            Batch hello = new Batch();
            try {
                core.joinHello(hello, id, framing, plan, c.info().carrier().writeOverhead(), now());
            } catch (io.zmux.seal.SecureCarrierException | CoreException e) {
                hello.discard();
                fail(e);
                return;
            }
            reply = core.replyReader(id);
            writeUnit(c, hello);
            markDirty();
        }

        @Override public void fire(long now) {
            if (!done && now >= due) fail(new io.zmux.JoinTimeoutException());
        }

        /** Fails the attachment and the carrier. */
        void fail(Throwable cause) {
            if (done) return;
            future.receipt.fail(cause);
            remove(cause);
        }

        private void remove(Throwable outcome) {
            end(outcome);
            try { core.removePipe(id, false); } catch (CoreException gone) { /* Already retired. */ }
            markDirty();
        }

        /** The caller of the Join gave up: the attempt keeps the carrier for its Reply if it was cancelled, otherwise the Join fails. */
        void cancel(Throwable cause) {
            if (!withdraw(cause)) {
                fail(cause);
                return;
            }
            try { core.removePipe(id, false); } catch (CoreException gone) { /* Already retired. */ }
            markDirty();
        }

        /** The attachment failed or was removed in the core. */
        void end(Throwable cause) {
            if (done) return;
            done = true;
            if (finishedJoin != null && !confirming) core.dropHandshake(finishedJoin.padding());
            joinerGates.remove(id);
            core.cancelJoinHold(this, now());
            core.cancelCapacityWait(capacityReady);
            schedule(this, Time.NEVER);
            c.reject(null);
            release(rejectedCarrierRelease(c));
            edge.run();
            handshakeFailed(cause);
        }

        /**
         * The cancelled attempt that owns the Join gives it up, while its carrier may already have been answered. The waiters
         * fail now. The carrier is read on until its Reply verifies, fails or the Join deadline passes: a verified Reply
         * reports its handshake to the attempt and nothing else, and nothing read reaches the session. False when the
         * Join ends at once.
         */
        boolean withdraw(Throwable cause) {
            if (withdrawn != null) return true;
            if (done || verified || reply == null || !future.cancelled() || core.state().compareTo(SessionState.CLOSING) >= 0) return false;
            withdrawn = cause;
            core.cancelJoinHold(this, now());
            handshakeFailed(cause);
            return true;
        }

        private void handshakeFailed(Throwable cause) {
            core.setNow(now());
            admitted.cancel();
            core.endFirstRtt(id, cause);
            // After Reply the caller may already hold a handle. Fail the same receipt as its proof waiter.
            if (!future.completeExceptionally(cause))
                future.report(cause instanceof CoreException e ? hooks.joinPolicy().publicError(e) : cause);
        }

        private void release(java.util.concurrent.CompletionStage<Void> released) {
            lease.releaseAfter(released);
            future.releaseAfter(released);
        }

        private int step(byte[] b) {
            if (done) return GONE;
            long received = now();
            if (received >= due) { fail(new io.zmux.JoinTimeoutException()); return GONE; }
            Joins.JoinStep st = withdrawn == null ? core.verifyReply(id, b, 0, b.length, received) : reply.observe(b, 0, b.length);
            switch (st.status()) {
                case MORE -> { }
                case PROVEN -> {
                    verified = true;
                    future.provenReply(received);
                    if (withdrawn != null) {
                        end(withdrawn);
                        break;
                    }
                    c.pauseInput();
                    if (core.pipeMode(id) == io.zmux.internal.join.Mode.BOUND) finish(io.zmux.carrier.HandshakeShaper.UnitPlan.NONE);
                    else joinPlan(this, c, "confirm", () -> !done, this::finish);
                }
                case DECLINED -> end(CoreException.joinRefused(id));
                case FAILED -> end(st.failure() != null ? st.failure() : future.receipt.gone());
            }
            markDirty();
            return st.consumed();
        }

        private boolean withinDeadline() {
            if (!done && now() >= due) fail(new io.zmux.JoinTimeoutException());
            return !done;
        }

        private void finish(io.zmux.carrier.HandshakeShaper.UnitPlan plan) {
            if (done) return;
            Joins.Finished f;
            try { f = core.joinFinish(id, plan, c.info().carrier().writeOverhead(), now()); }
            catch (io.zmux.seal.SecureCarrierException failure) { end(failure); markDirty(); return; }
            markDirty();
            if (f == null) {
                end(future.receipt.gone());
                return;
            }
            finishedJoin = f;
            future.complete(id);
            if (helloWritten) proven();
        }

        /** Proven with the Hello's write complete (a Reply can overtake its report): the carrier's only write is this one. */
        private void proven() {
            if (done) return;
            if (finishedJoin.confirm() != null && finishedJoin.confirm().length > 0) {
                confirming = true;
                writeUnit(c, finishedJoin.confirm(), finishedJoin.padding());
            } else {
                queueAttachment();
            }
        }

        // A Confirm write can still time out after a verified Reply. Its
        // completion ends the wait before the attachment is posted.
        private void queueAttachment() {
            schedule(this, Time.NEVER);
            post(this::attach);
        }

        private void attach() {
            if (done) return;
            done = true;
            joinerGates.remove(id);
            // The session may have ended, or the attachment failed, while the Confirm was written.
            boolean ended = finished || core.state().compareTo(SessionState.CLOSING) >= 0;
            if (ended || !core.pipeAttached(id)) {
                c.reject(null);
                release(rejectedCarrierRelease(c));
                edge.run();
                // Proven made the attachment live in the core, so a close waits for it to take
                // CONNECTION_CLOSE: it has no carrier now (as in endHandshakes).
                if (ended) core.closingWithoutPipe(id);
                handshakeFailed(ended ? CoreException.session(terminal()) : future.receipt.gone());
                markDirty();
                return;
            }
            var result = finishedJoin.result();
            Transport t = result.mode() == io.zmux.internal.join.Mode.SEALED ? new SealedTransport(c, result) : c;
            core.setNow(now());
            core.joinActive(id, admitted);
            t.restrict(dir == 0 ? Action.DIR_OUT : dir == 1 ? Action.DIR_IN : Action.DIR_BIDI);
            var in = carriers.attach(t, id, 0, edge);
            release(in.attachment.completion());
            c.resumeInput();
            if (inputEnded && dir != 0) in.ended(t, endedGracefully, false);
            core.pipes().wakeWriters(id);
            markDirty();
            publishInfo();
        }

        @Override public boolean session() { return true; }
        @Override public int bytes(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) {
            if (verified) return 0;
            return step(unit(data, pos, lim));
        }
        @Override public void message(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) {
            if (!verified) step(unit(data, pos, lim));
        }
        @Override public void ended(Transport t, boolean graceful, boolean partial) {
            if (verified) { // Proven: the attachment takes it.
                inputEnded = true;
                endedGracefully = graceful;
                return;
            }
            if (done) return;
            future.receipt.fail(t.inputError());
            remove(future.receipt.gone());
        }
        @Override void unitWritten(Throwable cause) {
            if (done) return;
            if (cause != null) { fail(cause); return; }
            if (!helloWritten) {
                helloWritten = true;
                if (finishedJoin != null) proven();
            } else if (confirming) {
                confirming = false;
                queueAttachment();
            }
        }
    }

    private record JoinDecision(Throwable error) {}

    /** The attempt that owns a Join receipt: told of the Reply its carrier proves. */
    public interface ReplyProof {
        /** A Reply verified at the owner clock's reading at. */
        void verified(long at);

        /** Whether the attempt was cancelled and still wants the Reply of its carrier, which commits nothing to the session. */
        boolean cancelled();
    }

    /** The local Join receipt, shared by the Reply and confirmation waiters. */
    public static final class JoinAttempt extends CompletableFuture<Long> {
        private final Joins.JoinReservation reservation;
        private final SessionCapacity.Member member;
        private final CompletableFuture<Void> released;

        public JoinAttempt() { this(null, null, null); }

        private JoinAttempt(Joins.JoinReservation reservation, SessionCapacity.Member member, ReplyProof proof) {
            this.reservation = reservation;
            this.member = member;
            this.proof = proof;
            released = reservation == null ? null : new CompletableFuture<>();
        }

        private final ReplyProof proof;
        private final CompletableFuture<Long> verifiedReply = new CompletableFuture<>();

        public CompletableFuture<Long> verifiedReply() { return verifiedReply; }

        private boolean cancelled() { return proof != null && proof.cancelled(); }

        private void provenReply(long at) {
            if (proof != null) proof.verified(at);
            verifiedReply.complete(at);
        }

        @Override public boolean completeExceptionally(Throwable failure) {
            verifiedReply.completeExceptionally(failure);
            return super.completeExceptionally(failure);
        }

        private volatile long pipe = io.zmux.PipeId.UNASSIGNED.value();

        public io.zmux.PipeId assignedPipe() { return io.zmux.PipeId.of(pipe); }

        private void identify(long id) {
            pipe = id;
        }

        private final java.util.concurrent.atomic.AtomicReference<JoinDecision> decision = new java.util.concurrent.atomic.AtomicReference<>();
        private final CompletableFuture<Void> confirmation = new CompletableFuture<>();

        public CompletableFuture<Void> confirmation() { return confirmation; }
        private io.zmux.internal.core.PipeReceipt receipt;
        public io.zmux.internal.core.PipeReceipt receipt() { return receipt; }

        /** The I/O tail that still owns the handed-off carrier, even after this Join finishes. */
        public java.util.concurrent.CompletionStage<Void> released() { return released == null ? Transport.RELEASED : released; }

        private void releaseAfter(java.util.concurrent.CompletionStage<Void> release) {
            if (released != null) release.whenComplete((value, error) -> released.complete(null));
        }

        private final CompletableFuture<Throwable> outcome = confirmation.handle((v, error) -> error);

        public CompletableFuture<Throwable> report(Throwable error) { return report(error, null); }

        /** Only the winner retires a failed join and publishes confirmation. All contenders read its decision. */
        public CompletableFuture<Throwable> report(Throwable error, Runnable retire) {
            var winner = Atomics.setIfNull(decision, new JoinDecision(error));
            if (winner != null) return outcome;
            if (retire != null) retire.run();
            if (error == null) confirmation.complete(null);
            else confirmation.completeExceptionally(error);
            return outcome;
        }
    }

    private Throwable dropReason(ListenerHub.Outcome how) {
        if (core.state().compareTo(SessionState.CLOSING) >= 0) return hooks.joinPolicy().publicError(CoreException.session(terminal()));
        return how == ListenerHub.Outcome.TIMED_OUT ? new io.zmux.JoinTimeoutException() : null;
    }

    /** A Hello that passed the listener, with what it needs once the session goes on. */
    record OfferedHello(io.zmux.internal.join.Hello hello, int skip, byte[] binding, Object admitted, String variant,
                        java.net.InetSocketAddress source,
                        ListenerHub.Counts counts, CarrierSetup setup, java.util.function.BiConsumer<Transport, String> reject, long deadline,
                        OfferReceipt offered) {
        Transport carrier() { return setup.borrow(); }

        private PeerOffer authenticated() {
            return new PeerOffer(skip, Math.max(hello.consumed(), skip), admitted, variant, source, counts, setup, reject, deadline, offered);
        }
    }

    /** Only the acceptor's paid state survives authentication. The parsed wire Hello is dropped. */
    private record PeerOffer(int skip, int received, Object admitted, String variant, java.net.InetSocketAddress source,
                             ListenerHub.Counts counts, CarrierSetup setup,
                             java.util.function.BiConsumer<Transport, String> reject, long deadline, OfferReceipt offered) {
        Transport carrier() { return setup.borrow(); }
    }

    private java.util.Set<CarrierSetup> inboundJoinCarriers;

    private boolean admitPeerJoin(OfferedHello offer) {
        if (inboundJoinCarriers != null && inboundJoinCarriers.contains(offer.setup)) return true;
        var lease = carrierCapacity.acquire(offer.carrier());
        if (lease == null) {
            offer.counts.refused();
            offer.setup.refused();
            return false;
        }
        lease.releaseAfter(offer.setup.closed());
        if (!CarrierCapacity.reserve(offer.carrier(), core.sharedBudget(),
                offer.hello.mode() == io.zmux.internal.join.Mode.SEALED)) {
            offer.reject.accept(offer.carrier(), "memory_pressure");
            return false;
        }
        CarrierSetup setup = offer.setup;
        if (inboundJoinCarriers == null) {
            inboundJoinCarriers = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>(1));
        }
        inboundJoinCarriers.add(setup);
        setup.onFinished(() -> executeCarrier(() -> inboundJoinCarriers.remove(setup)));
        return true;
    }

    /** The acceptor's handling of a Hello that named this session; on the loop. */
    void acceptHello(OfferedHello o) {
        Transport c = o.carrier();
        if (finished || core.state().compareTo(SessionState.CLOSING) >= 0 || c.setup().interrupted()) {
            c.reject(null);
            o.counts.refused();
            return;
        }
        core.setNow(now());
        if (core.now() >= o.deadline()) {
            o.counts.timedOut();
            o.setup.refused(new io.zmux.JoinTimeoutException());
            return;
        }
        if (!admitPeerJoin(o)) return;
        if ((c.directions() & Action.DIR_OUT) == 0) {
            o.reject.accept(c, "missing reply direction");
            return;
        }
        if (o.hello.mode() == io.zmux.internal.join.Mode.BOUND && o.binding == null) {
            core.helloWithoutBinding();
            markDirty();
            o.reject.accept(c, "binding_unavailable");
            return;
        }
        var framing = joinFraming(c);
        Joins.Opened opened = core.openHello(o.hello, framing, o.binding == null ? new byte[0] : o.binding);
        markDirty();
        switch (opened.result()) {
            case HOLD, KEY_WAIT -> {
                hold(o, o.deadline);
                return;
            }
            case ACCEPTED -> { }
            default -> {
                o.reject.accept(c, opened.rejectionReason());
                return;
            }
        }
        var planning = new PlanningHello(o.authenticated(), opened.join());
        if (planningHellos == NO_PLANNING_HELLOS) planningHellos = new ArrayList<>(1);
        planningHellos.add(planning);
        schedule(planning, planning.expiresAt);
        planning.authorize(c);
    }

    /** An authenticated Hello waiting for policy and optionally a Reply plan. */
    private final class PlanningHello extends TimerHeap.Timer {
        final PeerOffer o;
        final Joins.PeerJoin pj;
        final long expiresAt;
        boolean done;

        PlanningHello(PeerOffer o, Joins.PeerJoin pj) {
            this.o = o;
            this.pj = pj;
            expiresAt = o.deadline;
        }

        void authorize(Transport c) {
            if (!live()) return;
            var policy = hooks.joinPolicy();
            var authorize = policySnapshot.authorizeJoin();
            var direction = switch (pj.directions()) {
                case Action.DIR_IN -> io.zmux.PipeOptions.Direction.RECEIVE_ONLY;
                case Action.DIR_OUT -> io.zmux.PipeOptions.Direction.SEND_ONLY;
                default -> io.zmux.PipeOptions.Direction.BIDIRECTIONAL;
            };
            var request = new io.zmux.AuthorizeJoin.Request(pj.authGeneration(), id, io.zmux.PipeId.of(pj.pipe().id()), pj.epoch(),
                    direction, io.zmux.internal.join.Mode.record(pj.mode()), c.info().carrier().kind(), o.source,
                    pj.firstBatchBytes(), java.util.Optional.ofNullable(o.admitted));
            var worker = o.setup.cleanup();
            if (!worker.active()) { worker.close(); drop(ListenerHub.Outcome.REFUSED); return; }
            if (!core.acquireJoinAuthorization()) {
                worker.close();
                drop(ListenerHub.Outcome.REFUSED);
                return;
            }
            try {
                Callbacks.EXECUTOR.execute(() -> runPolicy(c, policy, authorize, request, worker));
            } catch (RuntimeException failed) {
                worker.close();
                core.releaseJoinAuthorization();
                policyFailed(failed);
            }
        }

        private void runPolicy(Transport c, DriverHooks.JoinPolicy policy, io.zmux.AuthorizeJoin authorizer,
                               io.zmux.AuthorizeJoin.Request request, AttachmentRelease worker) {
            try (worker) {
                // The local record-mode check first: a Join it rejects never reaches the host authorizer.
                boolean allowed = policy.allow(c, io.zmux.internal.join.Mode.record(pj.mode()), o.admitted);
                boolean accepted = allowed && (authorizer == null || authorizer.authorize(request));
                if (accepted) authorized(o, pj.pipe().id());
                post(() -> policyResult(c, allowed, accepted));
            } catch (RuntimeException | Error failed) {
                post(() -> policyFailed(failed));
            } finally {
                executeCarrier(core::releaseJoinAuthorization);
            }
        }

        void policyFailed(Throwable failed) {
            if (done) return;
            finish();
            pj.close();
            o.setup.fail(failed);
            o.counts.rejected();
            hooks.log(io.zmux.LogSink.Level.WARNING, "join authorization failed", failed);
        }

        boolean live() {
            if (done) return false;
            if (finished || o.setup.interrupted() || o.setup.finished()
                    || core.state().compareTo(SessionState.CLOSING) >= 0) {
                drop(ListenerHub.Outcome.REFUSED);
                return false;
            }
            if (now() >= expiresAt) {
                drop(ListenerHub.Outcome.TIMED_OUT);
                return false;
            }
            return true;
        }

        void refuse(Transport c, String reason) {
            if (done) return;
            finish();
            pj.close();
            o.reject.accept(c, reason);
        }

        void policyResult(Transport c, boolean allowed, boolean accepted) {
            if (!live()) return;
            if (!allowed) { refuse(c, "auth"); return; }
            if (!accepted) { refuse(c, "denied"); return; }
            o.setup.authorizedJoin(pj.pipe().id());
            if (!core.currentJoinAuthorization(pj)) {
                markDirty();
                refuse(c, "authorization_changed");
                return;
            }
            joinPlan(this, c, "reply", this::live, plan -> {
                if (!live()) return;
                finish();
                claimAuthorized(o, c, pj, plan);
            });
        }

        void finish() {
            done = true;
            core.cancelJoinHold(this, now());
            planningHellos.remove(this);
            schedule(this, Time.NEVER);
        }

        void drop(ListenerHub.Outcome how) {
            if (done) return;
            finish();
            pj.close();
            o.setup.refused(dropReason(how));
            o.counts.count(how);
        }

        @Override public void fire(long now) { drop(ListenerHub.Outcome.TIMED_OUT); }
    }

    private static final List<PlanningHello> NO_PLANNING_HELLOS = java.util.Collections.emptyList();
    private List<PlanningHello> planningHellos = NO_PLANNING_HELLOS;

    /**
     * The one terminal report of an inbound Join that passed host authorization. Its carrier setup's result reports
     * every failure up to the attachment; the attachment reports success after the release, or a later failure.
     */
    private final class InboundReport {
        private final long pipe;
        private final Object admitted;
        private final io.zmux.InboundJoinHook hook;
        private final java.util.concurrent.atomic.AtomicBoolean sent = new java.util.concurrent.atomic.AtomicBoolean();
        /** The Join attached: the setup's success no longer ends it. */
        private volatile boolean attached;

        InboundReport(long pipe, Object admitted, io.zmux.InboundJoinHook hook) {
            this.pipe = pipe;
            this.admitted = admitted;
            this.hook = hook;
        }

        void setupEnded(Throwable failure) {
            if (failure != null) fail(failure);
            else if (!attached) fail(new java.io.IOException("join ended before attachment"));
        }

        void succeed() { send(null); }

        void fail(Throwable failure) { send(java.util.Objects.requireNonNull(failure)); }

        private void send(Throwable failure) {
            if (!sent.compareAndSet(false, true)) return;
            var result = new io.zmux.InboundJoin(io.zmux.PipeId.of(pipe), java.util.Optional.ofNullable(admitted),
                    java.util.Optional.ofNullable(failure));
            try {
                Callbacks.EXECUTOR.execute(() -> {
                    try {
                        hook.inboundJoin(result);
                    } catch (RuntimeException | Error failed) {
                        hooks.log(io.zmux.LogSink.Level.WARNING, "inbound join hook failed", failed);
                    }
                });
            } catch (RuntimeException rejected) {
                hooks.log(io.zmux.LogSink.Level.WARNING, "inbound join result not delivered", rejected);
            }
        }
    }

    /** Authorized Joins by their carrier setup until they attach; written on the authorizing thread. */
    private final java.util.IdentityHashMap<CarrierSetup, InboundReport> inboundReports = new java.util.IdentityHashMap<>(1);

    private InboundReport takeReport(CarrierSetup setup) {
        synchronized (inboundReports) {
            var report = inboundReports.get(setup);
            if (report != null) inboundReports.remove(setup);
            return report;
        }
    }

    /** The host authorized the Join: from here it reports exactly one terminal result. */
    private void authorized(PeerOffer o, long pipe) {
        var hook = hooks.joinPolicy().inboundJoin();
        if (hook == null) return;
        var report = new InboundReport(pipe, o.admitted, hook);
        CarrierSetup setup = o.setup;
        synchronized (inboundReports) { inboundReports.put(setup, report); }
        setup.onResult(failure -> {
            synchronized (inboundReports) { inboundReports.remove(setup, report); }
            report.setupEnded(failure);
        });
    }

    /** Attached pipes held in {@link io.zmux.BeforeActive}; loop only. */
    private static final List<ActiveHold> NO_ACTIVE_HOLDS = java.util.Collections.emptyList();
    private List<ActiveHold> activeHolds = NO_ACTIVE_HOLDS;

    /**
     * An attached pipe held before its first active record while the host's activation hook runs. The attachment
     * already settled the Join; the hook's return releases the pipe or retires it.
     */
    private final class ActiveHold extends TimerHeap.Timer {
        private final CarrierSet.Attached attached;
        private final Transport input;
        private final long pipe;
        private final int directions;
        private final InboundReport report;
        private final io.zmux.internal.core.PipeReceipt receipt;
        private final boolean inputEnded, endedGracefully;
        private final io.zmux.Cancellation cancellation = new io.zmux.Cancellation();

        ActiveHold(CarrierSet.Attached attached, Transport input, long pipe, int directions, InboundReport report,
                   boolean inputEnded, boolean endedGracefully) {
            this.attached = attached;
            this.input = input;
            this.pipe = pipe;
            this.directions = directions;
            this.report = report;
            receipt = core.receipt(pipe);
            this.inputEnded = inputEnded;
            this.endedGracefully = endedGracefully;
        }

        void begin(io.zmux.BeforeActive hook, Object admitted) {
            if (activeHolds == NO_ACTIVE_HOLDS) activeHolds = new ArrayList<>(1);
            activeHolds.add(this);
            long bound = hooks.joinPolicy().beforeActiveNanos();
            if (bound != Time.NEVER) schedule(this, Time.add(now(), bound));
            var point = new io.zmux.ActivePoint(id, io.zmux.PipeId.of(pipe), false, java.util.Optional.ofNullable(admitted),
                    cancellation);
            try {
                Callbacks.EXECUTOR.execute(() -> {
                    Throwable failed = null;
                    try {
                        hook.beforeActive(point);
                    } catch (java.io.IOException | RuntimeException | Error error) {
                        failed = error;
                    }
                    Throwable result = failed;
                    if (!executeCarrier(() -> returned(result))) {
                        report(result == null ? new java.io.IOException("session loop ended") : result);
                    }
                });
            } catch (RuntimeException rejected) {
                returned(rejected);
            }
        }

        /** The bound passed: only the cancellation fires; the pipe still waits for the return. */
        @Override public void fire(long now) { cancel(); }

        void cancel() {
            try {
                cancellation.cancel();
            } catch (RuntimeException | Error failed) {
                hooks.log(io.zmux.LogSink.Level.WARNING, "activation cancellation callback failed", failed);
            }
        }

        private void returned(Throwable failed) {
            activeHolds.remove(this);
            schedule(this, Time.NEVER);
            boolean ended = finished || core.state().compareTo(SessionState.CLOSING) >= 0;
            if (failed == null && !ended && carriers.releaseHold(attached)) {
                inboundAttached(pipe);
                input.resumeInput();
                if (inputEnded && (directions & Action.DIR_IN) != 0) attached.ended(attached.t, endedGracefully, false);
                core.pipes().wakeWriters(pipe);
                markDirty();
                if (report != null) report.succeed();
                return;
            }
            Throwable cause = failed != null ? new io.zmux.JoinRefusedException(io.zmux.PipeId.of(pipe), failed)
                    : ended ? sessionEnded() : receipt.gone();
            // Failed (or ended while held): the pipe never writes, CONNECTION_CLOSE included.
            if (failed != null) core.holdActive(pipe, io.zmux.internal.core.HoldState.FAILED);
            if (failed != null && !ended) {
                receipt.fail(failed);
                core.endFirstRtt(pipe, cause);
                try { core.removePipe(pipe, false); } catch (CoreException gone) { /* Already retired. */ }
            }
            carriers.remove(attached, failed);
            carriers.releaseHold(attached);
            if (!finished) markDirty();
            report(cause);
        }

        private void report(Throwable cause) {
            if (report != null) report.fail(cause);
        }
    }

    private EarlyHandshake earlyHandshake;

    /** Watches this writer's verdict, leaving bootstrap reads stopped until it has been applied. */
    void startEarlyHandshake(ExternalTransport carrier, CarrierSet.Attached attachment,
                             io.zmux.carrier.PlainQmuxResumption resumption) {
        var flight = new EarlyHandshake(carrier, attachment, resumption);
        earlyHandshake = flight;
        resumption.accepted().whenComplete((accepted, failure) ->
                executeCarrier(() -> flight.verdict(accepted, failure)));
    }

    private final class EarlyHandshake {
        private final ExternalTransport carrier;
        private final CarrierSet.Attached attachment;
        private final io.zmux.carrier.PlainQmuxResumption resumption;
        private Boolean accepted;

        EarlyHandshake(ExternalTransport carrier, CarrierSet.Attached attachment, io.zmux.carrier.PlainQmuxResumption resumption) {
            this.carrier = carrier;
            this.attachment = attachment;
            this.resumption = resumption;
        }

        void verdict(Boolean result, Throwable failure) {
            if (finished || core.state().compareTo(SessionState.CLOSING) >= 0) return;
            if (failure != null || result == null) {
                fail(failure);
                return;
            }
            core.quiesceEarlyData();
            accepted = result;
            progress(attachment);
        }

        void progress(CarrierSet.Attached attachment) {
            if (attachment != this.attachment || accepted == null || !attachment.writeIdle() || finished || core.state().compareTo(SessionState.CLOSING) >= 0) return;
            boolean result = accepted;
            accepted = null;
            if (result) settle(true);
            else {
                try {
                    resumption.restart().whenComplete((ignored, failure) ->
                            executeCarrier(() -> {
                                if (failure == null) settle(false);
                                else fail(failure);
                            }));
                } catch (RuntimeException failure) {
                    fail(failure);
                }
            }
        }

        private void fail(Throwable cause) {
            earlyHandshake = null;
            core.carrierHandshakeFailed(cause instanceof java.util.concurrent.CompletionException wrapped && wrapped.getCause() != null
                    ? wrapped.getCause() : cause);
        }

        private void settle(boolean result) {
            if (finished || core.state().compareTo(SessionState.CLOSING) >= 0) return;
            earlyHandshake = null;
            core.settleEarlyData(result);
            carrier.startBootstrapReader();
        }
    }

    private BootHold bootHold;

    /** Cancels the context of every activation hook still running; idempotent. */
    private void cancelActivations() {
        if (!activeHolds.isEmpty()) for (var held : new java.util.ArrayList<>(activeHolds)) held.cancel();
        if (bootHold != null && bootHold.due) bootHold.cancel();
    }

    /**
     * A bootstrap responder's activation hold: pipe 0 wrote its transport parameters and no more; once those
     * writes returned and the peer's parameters were processed, reading pauses and the hook runs.
     */
    private final class BootHold extends TimerHeap.Timer {
        private final io.zmux.BeforeActive hook;
        private final io.zmux.Cancellation cancellation = new io.zmux.Cancellation();
        private boolean paused, due;

        BootHold(io.zmux.BeforeActive hook) { this.hook = hook; }

        void progress(CarrierSet.Attached a) {
            if (due || finished) return;
            // A session that ends while Presenting never calls the hook: the close goes out behind the parameters,
            // and the held input resumes so that the peer's ending is read without waiting for the linger.
            if (core.state().compareTo(SessionState.CLOSING) >= 0) {
                if (paused) {
                    paused = false;
                    a.t.resumeInput();
                }
                return;
            }
            if (!core.established()) return;
            if (!paused) {
                paused = true;
                a.t.pauseInput();
            }
            if (!core.pipes().paramsSent(0) || !a.writeIdle()) return;
            // A pending close or a Closing session keeps the pipe Presenting: no hook, the close follows the parameters.
            if (!core.enterActivating(0)) return;
            due = true;
            long bound = hooks.joinPolicy().beforeActiveNanos();
            if (bound != Time.NEVER) schedule(this, Time.add(now(), bound));
            var point = new io.zmux.ActivePoint(id, io.zmux.PipeId.BOOTSTRAP, true,
                    java.util.Optional.ofNullable(bootstrapIdentity.admission()), cancellation);
            try {
                Callbacks.EXECUTOR.execute(() -> {
                    Throwable failed = null;
                    try {
                        hook.beforeActive(point);
                    } catch (java.io.IOException | RuntimeException | Error error) {
                        failed = error;
                    }
                    Throwable result = failed;
                    executeCarrier(() -> returned(a, result));
                });
            } catch (RuntimeException rejected) {
                returned(a, rejected);
            }
        }

        @Override public void fire(long now) { cancel(); }

        void cancel() {
            try {
                cancellation.cancel();
            } catch (RuntimeException | Error failed) {
                hooks.log(io.zmux.LogSink.Level.WARNING, "activation cancellation callback failed", failed);
            }
        }

        private void returned(CarrierSet.Attached a, Throwable failed) {
            schedule(this, Time.NEVER);
            // A release after Closed writes nothing: the core refuses every write once Closed (HoldStateTest).
            if (finished) return;
            if (failed != null) {
                // Failed: the session ends locally with the host's error; the carrier closes without a record,
                // CONNECTION_CLOSE included, even for a close that became pending while the hook ran.
                core.setNow(now());
                core.bootstrapActivationFailed(new java.io.IOException("BeforeActive refused the bootstrap pipe", failed));
                markDirty();
                return;
            }
            // Released: a close that became pending while the hook ran is written now, by the ordinary close path.
            core.holdActive(0, io.zmux.internal.core.HoldState.NONE);
            a.t.resumeInput();
            markDirty();
        }
    }

    /** Pipe 0 read or wrote: the bootstrap activation point may have come. */
    void bootstrapProgress(CarrierSet.Attached a) {
        if (earlyHandshake != null) earlyHandshake.progress(a);
        if (bootHold != null) bootHold.progress(a);
    }

    private Throwable sessionEnded() {
        return hooks.joinPolicy().publicError(CoreException.session(terminal()));
    }

    private void claimAuthorized(PeerOffer o, Transport c, Joins.PeerJoin pj,
                                 io.zmux.carrier.HandshakeShaper.UnitPlan plan) {
        var base = o.variant.isEmpty() ? c.info().carrier() : c.info().carrier().withVariant(o.variant);
        io.zmux.internal.core.CarrierInfo carrier;
        try {
            carrier = pj.mode() == io.zmux.internal.join.Mode.SEALED ? SealedTransport.sealedInfo(base) : base;
        } catch (IllegalArgumentException belowFloor) {
            pj.close();
            o.reject.accept(c, "record limit");
            hooks.log(io.zmux.LogSink.Level.WARNING, "a Sealed join's carrier takes records below the floor; refused", belowFloor);
            return;
        }
        Runnable edge = Nesting.tryAttach(this, c.info().connection());
        Joins.JoinCarrier jc = new Joins.JoinCarrier((c.directions() & Action.DIR_IN) != 0,
                (c.directions() & Action.DIR_OUT) != 0, carrier, carrier, edge == null);
        core.setNow(now());
        claim(o, pj, jc, edge, plan);
    }

    /** The plan of an outgoing message, off the session and after its delay; next runs on the loop while live holds. */
    private void joinPlan(Object key, Transport c, String message, java.util.function.BooleanSupplier live, java.util.function.Consumer<io.zmux.carrier.HandshakeShaper.UnitPlan> next) {
        var shaper = handshakeShaper;
        if (shaper == null) {
            next.accept(io.zmux.carrier.HandshakeShaper.UnitPlan.NONE);
            return;
        }
        long generation = core.shapingGeneration();
        var view = new io.zmux.carrier.HandshakeShaper.View(c.info().carrier().kind(), "join", message);
        CarrierSetup setup = c.setup();
        var worker = setup == CarrierSetup.NONE ? null : setup.cleanup();
        if (worker != null && !worker.active()) { endOffered(setup); return; }
        completions.execute(() -> {
            boolean[] fault = new boolean[1];
            io.zmux.carrier.HandshakeShaper.UnitPlan asked;
            try (worker) {
                // An advisory shaper fault is treated as an unshaped unit.
                asked = setup.host(() -> io.zmux.internal.core.HandshakePlans.ask(shaper, view, () -> fault[0] = true));
            }
            post(() -> {
                if (fault[0]) core.handshakeFault();
                else if (asked == null) core.handshakeUnplanned();
                if (!live.getAsBoolean()) return;
                var baseline = io.zmux.carrier.HandshakeShaper.UnitPlan.NONE;
                var plan = generation != core.shapingGeneration() || asked == null ? baseline : asked;
                core.setNow(now());
                var limited = io.zmux.internal.core.HandshakePlans.limited(plan, core.shapingLimits(), core.shapingBudget());
                long wait = Math.min(io.zmux.internal.core.HandshakePlans.delayNanos(limited), joinWait());
                if (wait <= 0) {
                    next.accept(limited);
                } else {
                    core.holdJoin(key, wait, live, () -> next.accept(generation == core.shapingGeneration()
                            ? io.zmux.internal.core.HandshakePlans.limited(limited, core.shapingLimits(), core.shapingBudget()) : baseline));
                }
                markDirty();
            });
        });
    }

    private void claim(PeerOffer o, Joins.PeerJoin pj, Joins.JoinCarrier jc, Runnable edge, io.zmux.carrier.HandshakeShaper.UnitPlan plan) {
        Transport c = o.carrier();
        core.setNow(now());
        if (!core.admitHandshake(pj, c.handshakeCost(), o.offered, System.nanoTime())) {
            pj.close();
            if (edge != null) edge.run();
            o.reject.accept(c, "shaping_profile");
            return;
        }
        if (!carriers.accountingAdmits(c, pj.pipe().id(), pj.directions())) {
            pj.close();
            if (edge != null) edge.run();
            o.reject.accept(c, "accounting_sources");
            return;
        }
        Joins.Claimed claimed = core.claimHello(pj, jc, plan, c.info().carrier().writeOverhead(), o.received,
                o.deadline);
        markDirty();
        switch (claimed.result()) {
            case ACCEPTED -> {
                // The session's bound on Unconfirmed carriers: the core named the oldest, closed as a failed join first.
                // The core already closed this join; the runtime uses it to find the gate to drop (null: none evicted).
                AcceptorGate evicted = unconfirmed == null ? null : unconfirmed.get(claimed.evicted());
                if (evicted != null) evicted.drop(ListenerHub.Outcome.REFUSED, new io.zmux.JoinEvictedException());
                admit(new AcceptorGate(o, pj, edge), claimed);
            }
            case REFUSED -> {
                if (edge != null) edge.run();
                o.counts.refused();
                var drain = o.setup.drain();
                o.setup.refused();
                if (drain != null) new RefusedReply(drain).send(claimed, o.deadline);
                else core.dropHandshake(claimed.padding());
            }
            default -> {
                core.dropHandshake(claimed.padding());
                if (edge != null) edge.run();
                o.reject.accept(c, claimed.reason());
            }
        }
    }

    private java.util.Set<RefusedReply> refusedReplies;

    /** A refused join has no slot. Its final reply still owns the transport until the write or deadline. */
    private final class RefusedReply extends HandshakeGate {
        private final CarrierSetup.Drain drain;
        RefusedReply(CarrierSetup.Drain drain) {
            super(-1, null);
            this.drain = drain;
        }

        void send(Joins.Claimed reply, long deadline) {
            Transport carrier = drain.binding.carrier;
            if (refusedReplies == null) refusedReplies = new java.util.HashSet<>();
            refusedReplies.add(this);
            schedule(this, deadline);
            carrier.taken();
            carrier.start(this);
            if (refusedReplies.contains(this)) writeUnit(carrier, reply.reply(), reply.padding());
            else core.dropHandshake(reply.padding());
        }

        private void close(Throwable cause) {
            if (!refusedReplies.remove(this)) return;
            schedule(this, Time.NEVER);
            drain.close(cause);
        }

        @Override public void fire(long now) { close(new java.io.IOException("refused join reply timed out")); }
        @Override public int bytes(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) { return lim - pos; }
        @Override public void ended(Transport t, boolean graceful, boolean partial) { close(null); }
        @Override void unitWritten(Throwable cause) { close(cause); }
    }

    /** An Unconfirmed carrier: it holds no session state until Confirmed. */
    private final class AcceptorGate extends HandshakeGate {
        final PeerOffer o;
        final Joins.PeerJoin pj;
        final Runnable edge;
        boolean replyWritten, confirmed, held, done, inputEnded, endedGracefully;
        long completedAt;
        /** The Hello's bytes, still in the carrier's input: the listener read them before moving it here. */
        int skip;

        AcceptorGate(PeerOffer o, Joins.PeerJoin pj, Runnable edge) {
            super(-1, pj);
            this.o = o;
            this.pj = pj;
            this.edge = edge;
            skip = o.skip;
            confirmed = pj.mode() == io.zmux.internal.join.Mode.BOUND;
        }

        void begin(Joins.Claimed reply) {
            if (confirmed) completedAt = now();
            else schedule(this, o.deadline);
            o.carrier().taken();
            o.carrier().start(this);
            if (!done) go();
            if (!done) writeUnit(o.carrier(), reply.reply(), reply.padding());
            else core.dropHandshake(reply.padding());
        }

        void drop(ListenerHub.Outcome how) { drop(how, dropReason(how)); }

        void drop(ListenerHub.Outcome how, Throwable reason) {
            if (done) return;
            done = true;
            if (unconfirmed.remove(pj) != null) core.unconfirmedEnded(pj);
            schedule(this, Time.NEVER);
            o.setup.refused(reason);
            edge.run();
            o.counts.count(how);
        }

        private void confirmed() {
            if (done) return;
            if (finished || core.state().compareTo(SessionState.CLOSING) >= 0) {
                drop(ListenerHub.Outcome.REFUSED);
                return;
            }
            try (var publication = o.setup.claim()) {
                if (publication == null) { drop(ListenerHub.Outcome.REFUSED); return; }
                publish(publication);
            }
        }

        private void publish(CarrierSetup.Handoff publication) {
            done = true;
            unconfirmed.remove(pj);
            schedule(this, Time.NEVER);
            core.setNow(now());
            var result = core.confirmJoin(pj, hooks.joinPolicy().beforeActive() != null, completedAt);
            if (result.result() != Joins.JoinResult.ACCEPTED) {
                Throwable cause = switch (result.reason()) {
                    case "authorization_changed" -> new io.zmux.JoinAuthorizationChangedException();
                    case "expired" -> new io.zmux.JoinTimeoutException();
                    default -> null;
                };
                o.setup.close(cause);
                edge.run();
                if (result.result() == Joins.JoinResult.REFUSED) o.counts.refused();
                else if (cause instanceof io.zmux.JoinTimeoutException) o.counts.timedOut();
                else o.counts.rejected();
                markDirty();
                return;
            }
            long pipe = pj.pipe().id();
            int directions = pj.directions();
            Transport input = o.carrier();
            Transport t = pj.mode() == io.zmux.internal.join.Mode.SEALED ? new SealedTransport(input, result.protection()) : input;
            t.restrict(directions);
            core.pipes().setCarrierConn(pipe, input.info().connection());
            core.pipes().setAdmitted(pipe, o.admitted);
            var report = takeReport(o.setup);
            var activation = hooks.joinPolicy().beforeActive();
            // With an activation hook the pipe attaches held: its I/O starts when the hook returns.
            boolean hold = activation != null;
            CarrierSet.Attached in = carriers.attach(t, pipe, 0, edge, hold);
            if (report != null) report.attached = true;
            if (!hold) {
                input.resumeInput();
                if (inputEnded && (directions & Action.DIR_IN) != 0) in.ended(t, endedGracefully, false);
                core.pipes().wakeWriters(pipe);
            }
            publication.commit();
            o.counts.joined();
            if (!hold) inboundAttached(pipe);
            markDirty();
            if (!hold) {
                if (report != null) report.succeed();
            } else {
                new ActiveHold(in, input, pipe, directions, report, inputEnded, endedGracefully).begin(activation, o.admitted);
            }
        }

        /** What follows the Confirm (a Bound join's Hello) is the attachment's: it stays unread from here, whenever the Reply's write reports. */
        private void go() {
            if (done || !confirmed || skip > 0) return;
            if (!held) {
                held = true;
                o.carrier().pauseInput();
            }
            if (replyWritten) post(this::confirmed);
        }

        private int read(byte[] b) {
            if (done || confirmed) return 0;
            long received = now();
            if (received >= o.deadline) { drop(ListenerHub.Outcome.TIMED_OUT); return GONE; }
            int n;
            try {
                n = pj.readConfirm(b, 0, b.length);
            } catch (io.zmux.seal.SecureCarrierException e) {
                if (e.kind() == io.zmux.seal.SecureCarrierException.Kind.INCOMPLETE) return 0;
                drop(ListenerHub.Outcome.REJECTED);
                return GONE;
            }
            // Publication may still wait for the Reply's write receipt.
            completedAt = received;
            confirmed = true;
            schedule(this, Time.NEVER);
            go();
            return n;
        }

        @Override public void fire(long now) { drop(ListenerHub.Outcome.TIMED_OUT); }
        @Override public boolean session() { return true; }
        @Override public int bytes(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) {
            int skipped = Math.min(skip, lim - pos);
            skip -= skipped;
            if (skip > 0) return skipped;
            if (skipped > 0) go();
            if (pos + skipped == lim) return skipped;
            int n = read(unit(data, pos + skipped, lim));
            return n == GONE ? GONE : skipped + n;
        }
        @Override public void message(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) { read(unit(data, pos, lim)); }
        @Override public void ended(Transport t, boolean graceful, boolean partial) {
            if (!confirmed) {
                drop(ListenerHub.Outcome.REJECTED);
                return;
            }
            inputEnded = true; // Confirmed: the attachment takes it.
            endedGracefully = graceful;
        }
        @Override void unitWritten(Throwable cause) {
            if (done) return;
            if (cause != null) { drop(ListenerHub.Outcome.REJECTED); return; }
            replyWritten = true;
            go();
        }
    }

    private final java.util.HashMap<Long, JoinerGate> joinerGates = new java.util.HashMap<>();
    /** The Unconfirmed carriers by their join; the core keeps their order and bound. */
    private java.util.IdentityHashMap<Joins.PeerJoin, AcceptorGate> unconfirmed;

    /** Registers gate in {@link #unconfirmed}, which owns it and its carrier through validation or refusal, and starts it. */
    private void admit(AcceptorGate gate, Joins.Claimed reply) {
        if (unconfirmed == null) unconfirmed = new java.util.IdentityHashMap<>(1);
        unconfirmed.put(gate.pj, gate);
        gate.begin(reply);
    }

    /** The configured callbacks, the logger among them. */
    public DriverHooks hooks() { return hooks; }

    /** A local join over c, which this loop owns and nobody started; completes at Proven. */
    private void addPipe(Transport c, Joins.JoinOptions o, JoinAttempt f) throws CoreException {
        if (finished) {
            c.reject(null);
            throw CoreException.session(terminal());
        }
        if (c.directions() != Action.DIR_BIDI) {
            c.reject(null);
            throw new IllegalArgumentException("a join needs both directions of its carrier for its handshake");
        }
        var base = c.info().carrier();
        if (o.mode() == null) {
            io.zmux.RecordMode chosen;
            try {
                chosen = hooks.joinPolicy().choose(c);
                if (chosen == null || chosen == io.zmux.RecordMode.UNMANAGED) throw new IllegalArgumentException("a handshake has no Unmanaged mode");
            } catch (RuntimeException failed) {
                c.reject(failed);
                hooks.log(io.zmux.LogSink.Level.WARNING, "the record policy failed; the join's carrier is closed", failed);
                throw failed;
            }
            o = o.toBuilder().mode(io.zmux.internal.join.Mode.of(chosen)).build();
        }
        Joins.JoinOptions.Builder ob = o.toBuilder();
        io.zmux.internal.core.CarrierInfo joined;
        try {
            joined = o.mode() == io.zmux.internal.join.Mode.SEALED ? SealedTransport.sealedInfo(base) : base;
        } catch (IllegalArgumentException belowFloor) {
            c.reject(null);
            throw belowFloor;
        }
        ob.in(joined);
        ob.out(joined);
        if (o.fateGroup() == 0) ob.fateGroup(c.info().fateGroup());
        if (o.mode() == io.zmux.internal.join.Mode.BOUND) {
            byte[] binding;
            try {
                binding = c.bindable() ? c.export(Kdf.EXPORTER_JOIN, null, Kdf.BINDING_LEN) : null;
            } catch (RuntimeException failed) {
                c.reject(failed);
                throw failed;
            }
            if (binding == null) {
                c.reject(null);
                throw new IllegalArgumentException("Bound on a carrier without a Secure declaration or an exporter");
            }
            ob.binding(binding);
        }
        Runnable edge = Nesting.tryAttach(this, c.info().connection());
        if (edge == null) {
            c.reject(null);
            throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
        }
        var lease = carrierCapacity.acquire(c);
        if (lease == null) {
            edge.run();
            c.reject(null);
            throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
        }
        long r;
        io.zmux.internal.core.HandshakeAdmission admitted = null;
        try {
            int directions = switch (o.dir()) {
                case 0 -> Action.DIR_OUT;
                case 1 -> Action.DIR_IN;
                default -> Action.DIR_BIDI;
            };
            if (!carriers.accountingAdmits(c, io.zmux.PipeId.UNASSIGNED.value(), directions)) {
                throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
            }
            if (!CarrierCapacity.reserve(c, core.sharedBudget(), o.mode() == io.zmux.internal.join.Mode.SEALED)) {
                throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
            }
            // JOINING and its carrier gate must start from the same owner-clock sample.
            core.setNow(now());
            admitted = core.admitHandshake(c.handshakeCost(), OfferReceipt.NONE, System.nanoTime());
            if (admitted == null) throw CoreException.of(CoreException.Reason.PIPE_REFUSED);
            r = core.addPipe(ob.build(), f.reservation, f.member);
            core.startJoin(r < 0 ? -r - 1 : r, admitted);
        } catch (CoreException | RuntimeException refused) {
            if (admitted != null) admitted.cancel();
            edge.run();
            c.reject(null);
            lease.releaseAfter(rejectedCarrierRelease(c));
            throw refused;
        }
        long id = r < 0 ? -r - 1 : r;
        f.identify(id);
        f.receipt = core.receipt(id);
        confirmations.put(id, f.confirmation);
        core.pipes().setCarrierConn(id, c.info().connection());
        var gate = new JoinerGate(c, id, o.dir(), edge, f, lease, admitted);
        try { gate.begin(); }
        catch (RuntimeException failure) { gate.fail(failure); }
    }

    /** Joins a pipe input to the session (in band). */
    public JoinAttempt addPipe(io.zmux.carrier.PipeIo io, Joins.JoinOptions o) {
        return addPipe(io, o, null, null, null, null);
    }

    /** Transfers one attachment. A member reservation carries its admission and reply proof. */
    public JoinAttempt addPipe(io.zmux.carrier.PipeIo io, Joins.JoinOptions o, Joins.JoinReservation reservation,
                               SessionCapacity.Member member, java.util.function.BooleanSupplier admit,
                               ReplyProof proof) {
        var attempt = new JoinAttempt(reservation, member, proof);
        try (var release = reservation == null ? AttachmentRelease.inactive() : new AttachmentRelease()) {
            Throwable failure;
            try {
                var transport = Transport.of(loop, io, release);
                if (transport != null) return submitPipe(transport, o, attempt, admit);
                release.track(AdapterPorts.released(io));
                failure = new java.io.IOException("carrier closed");
            } catch (IllegalArgumentException belowFloor) {
                // Transport.of rejects the carrier when sealing fails and the guard owns its I/O tail.
                failure = belowFloor;
            }
            attempt.releaseAfter(release.completion());
            attempt.completeExceptionally(failure);
            return attempt;
        }
    }

    /** The waiter of a join gave up: its setup and its handshake end, a join the cap or the backoff holds included. */
    public void cancelJoinSetup(CompletableFuture<Long> future, Throwable cause) {
        executeCarrier(() -> {
            for (JoinerGate g : new ArrayList<>(joinerGates.values())) {
                if (g.future == future) g.cancel(cause);
            }
        });
    }

    /** The recovery that obtained the carrier has become obsolete. */
    public static final class ObsoleteJoin extends java.io.IOException {
        private ObsoleteJoin() { super("carrier is no longer needed for recovery"); }
    }

    private JoinAttempt submitPipe(Transport c, Joins.JoinOptions o, JoinAttempt f, java.util.function.BooleanSupplier admit) {
        if (!loop.tryExecute(() -> {
            if (admit != null && !admit.getAsBoolean()) {
                c.reject(null);
                f.releaseAfter(rejectedCarrierRelease(c));
                f.completeExceptionally(new ObsoleteJoin());
            } else complete(f, c, o);
        })) {
            c.reject(null);
            if (f.released != null) f.releaseAfter(rejectedCarrierRelease(c));
            f.completeExceptionally(CoreException.session(terminal()));
        }
        return f;
    }

    private void complete(JoinAttempt f, Transport c, Joins.JoinOptions o) {
        try {
            addPipe(c, o, f);
        } catch (CoreException | RuntimeException e) {
            if (f.released != null) f.releaseAfter(rejectedCarrierRelease(c));
            f.completeExceptionally(e);
        }
    }

    /** The TLS session this process ran for the bootstrap carrier; null without one. */
    private volatile javax.net.ssl.SSLSession bootTls;

    public javax.net.ssl.SSLSession bootstrapTls() { return bootTls; }

    private volatile Transport boot;

    /** The final bootstrap carrier label supplied by admission or its transform; before it attaches. */
    private String bootstrapVariant = "";

    void bootstrapVariant(String v) { bootstrapVariant = v; }

    /** The exporter of the bootstrap carrier ({@link Transport#export}); null while it is unavailable. Any thread. */
    public byte[] exportKeyingMaterial(String label, byte[] context, int length) {
        return boot.export(label, context, length);
    }

    /** Whether the bootstrap carrier has an exporter; any thread. */
    public boolean bootExporterPresent() { return boot.exporterPresent(); }

    private record BootstrapIdentity(Object admission, Object peer) {}
    private volatile BootstrapIdentity bootstrapIdentity = new BootstrapIdentity(null, null);

    void admitted(Object admission, Object peer) { bootstrapIdentity = new BootstrapIdentity(admission, peer); }

    /** The authenticated peer, when supplied, or the admission value of the bootstrap carrier. */
    public Object admitted() {
        var identity = bootstrapIdentity;
        return identity.peer() != null ? identity.peer() : identity.admission();
    }

    /** The original admission value of the bootstrap carrier, independently of its inner peer. */
    public Object bootstrapAdmission() { return bootstrapIdentity.admission(); }

    /** An inbound lane of this session over carrier: its inbound, or null when refused (the carrier is closed). */
    Inbound acceptLane(Transport carrier, byte[] body) {
        var frame = CarrierAdmission.parseLane(body);
        if (finished || frame == null || !core.lanes().keyMatches(CarrierAdmission.laneKey(frame))) {
            carrier.reject(null); return null;
        }
        try (var publication = carrier.setup().claim()) {
            if (publication == null) { carrier.reject(null); return null; }
            return attachLane(carrier, frame, publication);
        }
    }

    private Inbound attachLane(Transport carrier, io.zmux.internal.wire.Frame frame, CarrierSetup.Handoff publication) {
        if (!carriers.accountingAdmits(carrier, frame.pipeId, Action.DIR_IN)
                || !CarrierCapacity.reserve(carrier, core.sharedBudget(), false)) {
            carrier.reject(null);
            return null;
        }
        boolean accepted = core.lanes().accept(carrier.info().connection(), frame.pipeId, frame.lane, carrier.info().carrier());
        markDirty(); // Admission may have queued a fatal protocol close even when refused.
        if (!accepted) { carrier.reject(null); return null; }
        carrier.restrict(io.zmux.internal.core.Action.DIR_IN);
        Inbound in = carriers.attach(carrier, frame.pipeId, frame.lane, null);
        publication.commit();
        markDirty(); return in;
    }

    private void openLane(CarrierSet.Attached parent) {
        var setup = new CarrierSetup();
        parent.attachment.track(setup.closed());
        java.util.concurrent.CompletionStage<io.zmux.carrier.PipeIo> opening;
        try { opening = setup.host(parent.t::openLane); }
        catch (RuntimeException error) { core.lanes().openFailed(parent.pipe); return; }
        if (opening == null) { setup.refused(); core.lanes().openFailed(parent.pipe); return; }
        opening.whenComplete((io, error) -> {
            if (!loop.tryExecute(() -> {
                if (error != null || io == null || finished || carriers.find(parent.t) != parent) {
                    if (io != null) setup.receive(io);
                    setup.close(aborted());
                    core.lanes().openFailed(parent.pipe); markDirty(); return;
                }
                Transport lane = setup.lane(io, loop, false);
                if (lane == null || parent.t.info().connection() == null || parent.t.info().connection() != lane.info().connection()) {
                    setup.close(aborted()); core.lanes().openFailed(parent.pipe); markDirty(); return;
                }
                try (var publication = setup.claim()) {
                    if (publication == null) { core.lanes().openFailed(parent.pipe); return; }
                    if (!carriers.accountingAdmits(lane, parent.pipe, Action.DIR_OUT)
                            || !CarrierCapacity.reserve(lane, core.sharedBudget(), false)) {
                        core.lanes().openFailed(parent.pipe);
                        return;
                    }
                    long id = core.lanes().opened(parent.pipe, lane.info().carrier());
                    if (id < 0) return;
                    carriers.attach(lane, parent.pipe, id, null);
                    publication.commit();
                    markDirty();
                }
            })) {
                if (io != null) setup.receive(io);
                setup.close(aborted());
            }
        });
    }

    private record HeldJoin(OfferedHello o, long due, long charge) {}

    private long joinWait() { return core.joinDeadline(); }

    private void hold(OfferedHello o, long due) {
        var budget = core.sharedBudget();
        // Parsed wire arrays can overlap the clear header and locator. The carrier
        // workspace separately pays for the reader root they were copied from.
        long charge = 2L * o.hello.consumed() + 512;
        if (budget != null && !budget.tryCharge(charge)) {
            o.reject.accept(o.carrier(), "memory_pressure");
            return;
        }
        heldJoins.add(new HeldJoin(o, due, charge));
        armHeldJoins();
    }

    private OfferedHello unhold(HeldJoin j) {
        var budget = core.sharedBudget();
        if (budget != null) budget.release(j.charge);
        return j.o;
    }

    private void endHeld(HeldJoin j, ListenerHub.Outcome how) {
        unhold(j).setup.close(null);
        j.o.counts.count(how);
    }

    /** Ends what is still in a handshake on this session: nothing the peer did, so no rejection. On the loop. */
    private void endHandshakes(Throwable cause) {
        if (refusedReplies != null) for (RefusedReply reply : List.copyOf(refusedReplies)) reply.close(cause);
        for (HeldJoin j : heldJoins) endHeld(j, ListenerHub.Outcome.REFUSED);
        heldJoins.clear();
        schedule(heldTimer, Time.NEVER);
        if (!joinerGates.isEmpty()) {
            for (JoinerGate g : new ArrayList<>(joinerGates.values())) {
                long id = g.id;
                g.end(cause);
                // A close waits for every pipe that could take it, and this one has no carrier now.
                core.closingWithoutPipe(id);
            }
        }
        if (unconfirmed != null && !unconfirmed.isEmpty()) for (AcceptorGate g : new ArrayList<>(unconfirmed.values())) g.drop(ListenerHub.Outcome.REFUSED);
        if (!planningHellos.isEmpty()) for (PlanningHello h : new ArrayList<>(planningHellos)) h.drop(ListenerHub.Outcome.REFUSED);
    }

    /** The listener closed: the joins of this slot end, not an attached pipe. On the loop. */
    void endOffered(CarrierSetup setup) {
        heldJoins.removeIf(j -> {
            if (j.o.setup != setup) return false;
            endHeld(j, ListenerHub.Outcome.REFUSED);
            return true;
        });
        armHeldJoins();
        if (unconfirmed != null) {
            for (AcceptorGate g : new ArrayList<>(unconfirmed.values())) if (g.o.setup == setup) g.drop(ListenerHub.Outcome.REFUSED);
        }
        for (PlanningHello h : new ArrayList<>(planningHellos)) if (h.o.setup == setup) h.drop(ListenerHub.Outcome.REFUSED);
        markDirty();
    }

    private void armHeldJoins() {
        long next = Time.NEVER;
        for (HeldJoin j : heldJoins) next = Math.min(next, j.due);
        schedule(heldTimer, next);
    }

    /** Closes the held joins whose wait is over, silently. */
    private final TimerHeap.Timer heldTimer = new TimerHeap.Timer() {
        @Override
        public void fire(long now) {
            heldJoins.removeIf(j -> {
                if (j.due - now > 0) return false;
                endHeld(j, ListenerHub.Outcome.TIMED_OUT);
                return true;
            });
            armHeldJoins();
        }
    };

    /** The held joins go on: the session is established, or the join keys now exist. */
    private void retryHeldJoins() {
        List<HeldJoin> h = new ArrayList<>(heldJoins);
        heldJoins.clear();
        schedule(heldTimer, Time.NEVER);
        for (HeldJoin j : h) acceptHello(unhold(j));
    }

    /** The host proved pipe 0 end to end; on the loop. Held joins go on in the next round. */
    public void declareEndToEnd() {
        core.declareEndToEnd();
        List<Waiter> w = new ArrayList<>(pipeWaiters);
        pipeWaiters.clear();
        for (Waiter op : w) op.wake();
        markDirty();
    }

    /** The deferred PSK arrived; on the loop. */
    public void setJoinSecret(byte[] psk) throws CoreException {
        boolean wasPending = core.joinPending();
        core.setJoinSecret(psk);
        if (wasPending) {
            retryHeldJoins();
            List<Waiter> w = new ArrayList<>(pipeWaiters);
            pipeWaiters.clear();
            for (Waiter op : w) op.wake();
            markDirty();
        }
    }

    /** Registers op to be attempted again at the next pipe state change; on the loop. */
    public void waitPipe(Waiter op) {
        if (!pipeWaiters.contains(op)) pipeWaiters.add(op);
    }

    public void cancelPipeWait(Waiter op) {
        pipeWaiters.remove(op);
    }

    void markDirty() {
        loop.markDirty(this);
    }

    /** Lists op as registered with the core; on the loop. */
    void track(Operation<?> op) {
        if (op.live) return;
        op.live = true;
        op.prevLive = null;
        op.nextLive = live;
        if (live != null) live.prevLive = op;
        live = op;
    }

    void untrack(Operation<?> op) {
        if (!op.live) return;
        op.live = false;
        if (op.prevLive == null) live = op.nextLive; else op.prevLive.nextLive = op.nextLive;
        if (op.nextLive != null) op.nextLive.prevLive = op.prevLive;
        op.prevLive = op.nextLive = null;
    }

    // ---- application side ----

    /** Queues a nonblocking command for the loop; false when the session is gone. */
    public boolean post(Runnable r) {
        return mailbox.offer(r::run);
    }

    /** Carrier cleanup/completions may still run after the session ended, on the same owner loop. */
    private long nestedLanes;

    /** Owner-loop-only lease, shared by all nested carriers on this outer session. */
    public boolean acquireNestedLane() {
        if (finished || nestedLanes >= core.nestedLaneAllowance()) return false;
        nestedLanes++;
        return true;
    }

    public void releaseNestedLane() {
        if (nestedLanes <= 0) throw new IllegalStateException("unbalanced nested lane lease");
        nestedLanes--;
    }

    public boolean executeCarrier(Runnable task) {
        return loop.tryExecute(() -> {
            task.run();
            if (!finished) markDirty();
        });
    }

    /** Whether the calling thread may block on this session: not its event loop or callback thread. */
    public boolean mayBlock() {
        return !SessionHost.onHostThread() && !SerialCallbacks.onContext(this);
    }

    public void checkBlocking() {
        if (SessionHost.onHostThread() || SerialCallbacks.onContext(this)) {
            throw new IllegalStateException("blocking zmux call on its event-loop or callback thread");
        }
    }

    // ---- snapshots the loop publishes for other threads ----

    /**
     * What the session negotiated, as of the loop's last round.
     *
     * @param idleTimeout the effective idle timeout in nanoseconds, 0 when none
     * @param datagramLimit the largest datagram payload the peer accepts now before a flow prefix, 0 when none
     * @param datagramPathLimit the eligible path maximum before a flow prefix
     * @param datagramNativeLimit the eligible native-channel maximum before a flow prefix, or -1 if unavailable
     * @param goAway the received GOAWAY watermarks [maxBidi, maxUni, code], null while none was received
     */
    public record SessionInfo(io.zmux.internal.join.Mode weakestMode, long idleTimeout, boolean established, boolean initiator, boolean peerIsZmux, boolean preamble,
                       boolean priority, boolean datagramFlows, boolean pipeAck, boolean multipath, boolean resume,
                       boolean lanesToPeer, boolean localDatagrams, boolean peerDatagrams, boolean localResetStreamAt,
                       boolean peerResetStreamAt, int datagramLimit, int datagramPathLimit, int datagramNativeLimit, boolean joinPending, boolean joinSecurityUnavailable,
                       boolean suspended, long[] goAway) {}

    private volatile io.zmux.internal.core.SessionStats.Snapshot stats;
    private volatile SessionInfo info;
    // Loop only: what the published info snapshot was made from.
    private boolean infoEstablished, infoSuspended, infoSecretPending;
    private int infoMaxDatagram, infoPathDatagram, infoNativeDatagram;
    private long[] infoGoAway;

    /** Set by the first read: the loop then also republishes when only a gauge changed. */
    private volatile boolean statsWanted;
    private static final class Meter implements io.zmux.SessionMeter {
        private volatile long bytesWritten;
        private volatile long bytesRead;
        private volatile long bytesSent;
        private volatile long bytesReceived;
        private volatile long datagramsSent;
        private volatile long datagramsReceived;

        @Override public long bytesWritten() { return bytesWritten; }
        @Override public long bytesRead() { return bytesRead; }
        @Override public long bytesSent() { return bytesSent; }
        @Override public long bytesReceived() { return bytesReceived; }
        @Override public long datagramsSent() { return datagramsSent; }
        @Override public long datagramsReceived() { return datagramsReceived; }
    }

    private final Meter meter = new Meter();

    public io.zmux.SessionMeter meter() { return meter; }

    private void publishMeter() {
        var counts = core.stats();
        meter.bytesWritten = counts.appBytesWritten();
        meter.bytesRead = counts.appBytesRead();
        meter.bytesSent = counts.bytesSent();
        meter.bytesReceived = counts.bytesReceived();
        meter.datagramsSent = counts.datagramsSent();
        meter.datagramsReceived = counts.datagramsReceived();
    }

    /**
     * The session's statistics as of the loop's last round; any thread. The first call starts
     * following the gauges and waits for one loop turn; an ended session returns its last snapshot.
     */
    public io.zmux.internal.core.SessionStats.Snapshot stats() {
        if (stats != null) return stats;
        statsWanted = true;
        if (loop.inLoop()) { stats = core.statsSnapshot(); return stats; }
        var done = new java.util.concurrent.CompletableFuture<Void>();
        if (executeCarrier(() -> { stats = core.statsSnapshot(); done.complete(null); })) done.join();
        return stats;
    }

    /** The negotiated features as of the loop's last round; any thread, no hand-off. */
    public SessionInfo info() { return info; }

    /** Published once requested, then refreshed with the counters: per-pipe information. */
    private volatile java.util.List<io.zmux.PipeStats> pipes;
    /** What the pipes of the {@link #pipes} snapshot were fixed as, by pipe ID; published with it. */
    private volatile java.util.Map<Long, io.zmux.internal.core.Session.PipeFixed> pipesFixed = java.util.Map.of();

    public io.zmux.internal.core.PipeReceipt receipt(long id) {
        if (loop.inLoop()) return core.receipt(id);
        var done = new CompletableFuture<io.zmux.internal.core.PipeReceipt>();
        return executeCarrier(() -> done.complete(core.receipt(id))) ? done.join() : null;
    }

    /** What the pipes of the last {@link #pipeSnapshot} were fixed as; any thread, never waits. */
    public java.util.Map<Long, io.zmux.internal.core.Session.PipeFixed> pipeFixed() { return pipesFixed; }
    // Loop only.
    private long pipesVersion = -1;
    private int pipesCount = -1;
    private List<Long> pipeIds = List.of();

    /** The pipes at the time of capture on the loop, or the last snapshot after shutdown. */
    public List<PipeStats> pipeSnapshot() {
        return takePipeSnapshot(this::publishPipes, this::lastPipes);
    }

    private List<PipeStats> lastPipes() {
        var last = pipes;
        return last != null ? last : List.of();
    }

    private <T> T takePipeSnapshot(Supplier<T> capture, Supplier<T> ended) {
        if (loop.inLoop()) return capture.get();
        var done = new CompletableFuture<T>();
        if (!executeCarrier(() -> done.complete(capture.get()))) return ended.get();
        return done.join();
    }

    private record PipeReadBatch(List<PipeStats> stats, Map<Long, CarrierSampler.Connection> connections) {}

    /** Captures pipe fields on the owner, then reads carrier publications on the calling thread. */
    public List<PipeStats> pipeStatsSnapshot() {
        var batch = takePipeSnapshot(() -> new PipeReadBatch(publishPipes(), carriers.carrierConnections()),
                () -> new PipeReadBatch(lastPipes(), Map.of()));
        if (batch.connections().isEmpty()) return batch.stats();

        // A publication could change concurrently. Take one value per connection for the whole result.
        Map<CarrierSampler.Connection, Optional<CarrierSample>> samples = new HashMap<>();
        List<PipeStats> out = new ArrayList<>(batch.stats().size());
        for (var stats : batch.stats()) {
            var connection = batch.connections().get(stats.pipe().value());
            out.add(connection == null || stats.outbound() == null ? stats
                    : PipeSnapshot.withCarrierSample(stats, samples.computeIfAbsent(connection, CarrierSampler::sample).orElse(null)));
        }
        return List.copyOf(out);
    }

    /** Invalidate membership on transitions even when the pipe count stays unchanged. */
    public void refreshPipes() {
        pipesVersion = -1;
    }

    private List<PipeStats> publishPipes() {
        // Reuse membership only. Elapsed times, probation and carrier state are read at the cut.
        if (pipesVersion != core.stats().version() || pipesCount != core.pipes().count()) {
            var current = new ArrayList<Long>();
            core.pipes().ids(current);
            pipeIds = List.copyOf(current);
        }
        var ids = pipeIds;
        long nano = System.nanoTime(), now = statsTime(nano);
        var out = new java.util.ArrayList<io.zmux.PipeStats>(ids.size());
        var fixed = new java.util.HashMap<Long, io.zmux.internal.core.Session.PipeFixed>();
        for (var id : ids) {
            // The core keeps a failed join for PIPE_ABANDON. Snapshot membership and receipt
            // retirement must be read on the same loop turn.
            var receipt = confirmations.get(id);
            if (receipt != null && receipt.isCompletedExceptionally()) continue;
            var i = core.pipeStats(id, now, nano);
            var f = i == null ? null : core.pipeFixed(id);
            if (f != null) { out.add(i); fixed.put(id, f); }
        }
        pipesFixed = java.util.Map.copyOf(fixed);
        pipesVersion = core.stats().version();
        pipesCount = ids.size();
        pipes = java.util.List.copyOf(out);
        return pipes;
    }

    private volatile io.zmux.shaping.ShapingStats shaping;
    private long shapingVersion = -1;

    /** The shaping counters as of the loop's last round; null when no shaper was set. Any thread. */
    public io.zmux.shaping.ShapingStats shapingStats() { return shaping; }

    /** Publishes changed counters and features; on the loop (or before the session starts). */
    private void publishSnapshots() {
        long sig = core.shapingSignature();
        if (sig != shapingVersion) {
            shapingVersion = sig;
            shaping = core.shapingStats();
        }
        if (finished && pipes != null) publishPipes();
        publishMeter();
        // Until the first request the core owns the only live copy of the counters.
        // Publish a terminal reading even when nobody requested statistics while open.
        if (statsWanted || finished || core.state().compareTo(SessionState.CLOSING) >= 0) stats = core.statsSnapshot();
        publishInfo();
    }

    /**
     * Republishes the negotiated features if they changed; on the loop. Run before an
     * operation completes too, so that whatever the loop observed when deciding it (an
     * established session) is in {@link #info()} by the time its caller wakes.
     */
    void publishInfo() {
        var f = core.features();
        boolean est = core.established(), pending = core.joinPending(), suspended = core.state() == SessionState.SUSPENDED;
        long[] away = core.peerGoAway();
        // The pipes' record caps move it as pipes join and leave.
        int maxDatagram = core.datagrams().maxPayload(0), pathDatagram = core.datagrams().pathPayload(0);
        int nativeDatagram = core.datagrams().nativePayload(0);
        long idle = core.idleTimeout();
        if (info == null || info.weakestMode() != core.weakestMode() || idle != info.idleTimeout() || est != infoEstablished || maxDatagram != infoMaxDatagram || pathDatagram != infoPathDatagram || nativeDatagram != infoNativeDatagram || !java.util.Arrays.equals(away, infoGoAway) || pending != infoSecretPending
                || suspended != infoSuspended) {
            infoSecretPending = pending;
            infoEstablished = est;
            infoGoAway = away;
            infoSuspended = suspended;
            infoMaxDatagram = maxDatagram;
            infoPathDatagram = pathDatagram;
            infoNativeDatagram = nativeDatagram;
            var p = core.peerParams();
            var local = core.config().local();
            info = new SessionInfo(core.weakestMode(), idle, est, core.initiator(), p != null && p.isZmux(), f.preamble(), f.priority(), f.flows(),
                    f.pipeAck(), f.multipath(), f.resume(), f.lanesOut(), core.config().datagrams(),
                    p != null && p.datagramLimit() > 0,
                    local.has(io.zmux.internal.wire.TransportParams.RESET_AT),
                    p != null && p.has(io.zmux.internal.wire.TransportParams.RESET_AT),
                    maxDatagram, pathDatagram, nativeDatagram, pending, f.joinSecurityUnavailable(), suspended, away);
        }
    }

    /** The session's error once it is closing or closed, set before any operation fails with it; any thread. */
    public SessionError error() { return core.error(); }

    SessionError terminal() {
        SessionError e = error();
        return e != null ? e : SessionError.transport(TransportError.INTERNAL_ERROR, 0, "event loop closed", "", false);
    }

    // ---- carrier side ----

    /** The outcome of a write of b by one of the session's transports. */
    void written(io.zmux.internal.core.Batch b, int confirmed, Throwable cause) {
        long now = now();
        core.writeDone(b, confirmed, cause, now);
        if (finished) publishSnapshots();
        else if (!writingOut) markDirty(); // Inside writeOut the same pass goes on writing.
    }

    // ---- the round ----

    @Override
    public void roundEnd() {
        if (finished) return;
        try {
            drive();
        } catch (RuntimeException | AssertionError | StackOverflowError e) {
            internalError(e);
        }
    }

    /**
     * One pass: write while carriers take batches, run the custom policy, apply carrier
     * actions, fire wake-ups. Work those produce (a woken operation queued data, an action
     * freed a carrier) marks the session for the next round instead of looping here.
     */
    private void drive() {
        core.beginShapingTurn(now());
        // A Locator the peer can learn from what this round writes (an epoch's answer, or the
        // acknowledgement that lets the peer switch) is routable first: its next join names it.
        for (Event e; (e = core.outbox().pollLocator()) != null; ) {
            if (locatorListener != null) locatorListener.accept(e.frame(), e.kind() == Event.Kind.LOCATOR_ADDED);
        }
        writeOut();
        boolean picked = pickers.pick();
        if (core.outbox().hasActions()) {
            if (actions == null) actions = new ArrayList<>(2);
            core.outbox().takeActions(actions);
            for (Action a : actions) apply(a);
            actions.clear();
        }
        if (core.state().compareTo(SessionState.CLOSING) >= 0) {
            endHandshakes(CoreException.session(terminal()));
            // A hook's context is cancelled when the session enters Closing, not only once it is Closed.
            cancelActivations();
        }
        publishSnapshots(); // Before anyone woken (an accepted or established session) reads them.
        if (core.outbox().hasWakes()) {
            if (wakes == null) wakes = new ArrayList<>(2);
            core.outbox().takeWakes(wakes);
            for (Waiter w : wakes) w.wake();
            wakes.clear();
        }
        core.settle();
        boolean pipeChanged = false;
        deliverControlEvents(null);
        for (Event e; (e = core.outbox().pollEvent()) != null; ) {
            pipeChanged |= e.kind() == Event.Kind.PIPE_STATE || e.kind() == Event.Kind.PIPE_HEALTH || e.kind() == Event.Kind.ESTABLISHED || e.kind() == Event.Kind.EPOCH_COMMITTED;
            deliver(e);
            deliverControlEvents(e);
        }
        if (pipeChanged) {
            refreshPipes();
            if (!heldJoins.isEmpty() && core.established() && !core.joinPending()) retryHeldJoins();
            if (!pipeWaiters.isEmpty()) {
                List<Waiter> w = new ArrayList<>(pipeWaiters);
                pipeWaiters.clear();
                for (Waiter op : w) op.wake();
            }
        }
        // Run again next round only for work this pass produced: queued output, new wake-ups
        // or actions, or a policy answer that changes what can be sent.
        runHooks();
        publishResources();
        publishSnapshots();
        if (picked || core.shapingTurnPending() || core.outbox().pending() || sharedWrite || !readyWriters.isEmpty()) markDirty();
        if (core.state() == SessionState.CLOSED) {
            finish();
            return;
        }
        core.refreshDeadlines();
        schedule(timer, core.nextTimeout());
    }

    /** Set while drive writes: a write that completes at once needs no further round. */
    private boolean writingOut;

    private void writeOut() {
        writingOut = true;
        try {
            drainWriters();
        } finally {
            writingOut = false;
        }
    }

    /** Channel datagrams polled from the core, sent at once; loop only. */
    private ArrayList<byte[]> channelOut;
    private ArrayList<io.zmux.internal.core.Datagrams.ChannelSent> channelSent;

    private void channelDone(CarrierSet.Attached carrier, io.zmux.internal.core.Datagrams.ChannelSent ticket,
                             CarrierChannel.Outcome outcome) {
        core.channelDone(ticket, outcome, core.usesCompletionClock() ? now() : core.now());
        if (finished) publishSnapshots();
        else {
            carrier.nativeReady();
            markDirty();
        }
    }

    private java.util.Set<NativeSubmission> nativeWrites;
    private final Runnable receiptShutdown = this::settleShutdownReceipts;
    private boolean watchingReceipts;

    private void watchReceipts() {
        if (watchingReceipts) return;
        watchingReceipts = true;
        loop.onShutdown(receiptShutdown);
    }

    private void unwatchReceipts() {
        if (!watchingReceipts || !nativeWrites.isEmpty()) return;
        watchingReceipts = false;
        loop.removeShutdownHook(receiptShutdown);
    }

    private void settleShutdownReceipts() {
        for (var send : List.copyOf(nativeWrites)) SessionHost.safe(() -> send.settle(CarrierChannel.Outcome.UNKNOWN));
    }

    private static final class NativeSubmission implements CarrierChannel.Expiry {
        private final long expiry;
        private volatile SessionRuntime owner;
        private CarrierSet.Attached carrier;
        private io.zmux.internal.core.Datagrams.ChannelSent ticket;
        private final java.util.concurrent.atomic.AtomicReference<CarrierChannel.Outcome> result =
                new java.util.concurrent.atomic.AtomicReference<>();

        NativeSubmission(SessionRuntime owner, CarrierSet.Attached carrier, io.zmux.internal.core.Datagrams.ChannelSent ticket) {
            this.owner = owner;
            this.carrier = carrier;
            this.ticket = ticket;
            expiry = ticket.expiry();
            if (owner.nativeWrites == null) owner.nativeWrites = new java.util.LinkedHashSet<>();
            owner.nativeWrites.add(this);
            owner.watchReceipts();
        }

        @Override public boolean expired() {
            SessionRuntime rt = owner;
            return rt == null || (expiry != Time.NEVER && rt.now() >= expiry);
        }

        void completed(CarrierChannel.Outcome outcome) {
            SessionRuntime rt = owner;
            if (rt == null || !result.compareAndSet(null, java.util.Objects.requireNonNull(outcome))) return;
            // A rejected post leaves the published outcome for the owner shutdown hook.
            if (rt.loop.inLoop()) settle(outcome);
            else rt.loop.tryExecute(() -> settle(outcome));
        }

        void settle(CarrierChannel.Outcome fallback) {
            SessionRuntime rt = owner;
            if (rt == null || !rt.nativeWrites.remove(this)) return;
            owner = null;
            try {
                CarrierChannel.Outcome outcome = result.get();
                rt.channelDone(carrier, ticket, outcome == null ? fallback : outcome);
            } finally {
                ticket = null;
                carrier = null;
                rt.unwatchReceipts();
            }
        }
    }

    private void writeChannel(CarrierSet.Attached carrier, CarrierChannel channel) {
        if (channelOut == null) {
            channelOut = new ArrayList<>();
            channelSent = new ArrayList<>();
        }
        int handedOff = 0;
        try {
            core.pollChannel(carrier.pipe, channelOut, channelSent, now());
            for (; handedOff < channelOut.size(); handedOff++) {
                var ticket = channelSent.get(handedOff);
                long expiry = ticket.expiry();
                if (expiry != Time.NEVER && now() >= expiry) {
                    channelDone(carrier, ticket, CarrierChannel.Outcome.EXPIRED);
                    continue;
                }
                var send = new NativeSubmission(this, carrier, ticket);
                boolean submitted = false;
                try {
                    channel.send(channelOut.get(handedOff), send, send::completed);
                    submitted = true;
                } finally {
                    if (!submitted) send.settle(CarrierChannel.Outcome.UNKNOWN);
                }
            }
        } finally {
            try {
                for (int i = handedOff; i < channelSent.size(); i++) {
                    var ticket = channelSent.get(i);
                    SessionHost.safe(() -> channelDone(carrier, ticket, CarrierChannel.Outcome.REJECTED));
                }
            } finally {
                channelOut.clear();
                channelSent.clear();
            }
        }
    }

    private final java.util.ArrayDeque<CarrierSet.Attached> readyWriters = new java.util.ArrayDeque<>();
    private boolean sharedWrite;

    void ready(CarrierSet.Attached carrier) {
        readyWriters.addLast(carrier);
        if (!writingOut) markDirty();
    }

    private void sharedReady() {
        if (sharedWrite) return;
        sharedWrite = true;
        if (!writingOut) markDirty();
    }

    private void drainWriters() {
        if (sharedWrite) {
            sharedWrite = false;
            core.routeOutput();
        }
        for (CarrierSet.Attached c; (c = readyWriters.pollFirst()) != null; ) {
            if (!c.claim()) continue;
            CarrierChannel ch = c.claimChannel();
            // Native datagrams may proceed while a record is in flight.
            if (ch != null && !loop.stopping() && core.hasChannelOutput()) writeChannel(c, ch);
            if (c.claimRecord() && core.pollReady(c.pipe, c.lane, c.batch, Session.DEFAULT_BATCH, c.t.recordWorkspace(), now(), c.unsent)) {
                c.t.write(c.batch);
            }
            if (ch != null) c.recheckNative();
        }
    }

    /** A pipe capture that reads its connection publication on the caller. */
    @FunctionalInterface
    public interface PipeRead { PipeStats read(); }

    /** Captures the owner-only fields and a handle whose immutable publication the caller can read. */
    public PipeRead capturePipeStats(long pipe) {
        refreshUnsent(pipe);
        long nano = System.nanoTime();
        var stats = core.pipeStats(pipe, statsTime(nano), nano);
        var connection = stats == null || stats.outbound() == null ? null : carriers.carrierConnection(pipe);
        return connection == null ? () -> stats : () -> PipeSnapshot.withCarrierSample(stats, CarrierSampler.sample(connection).orElse(null));
    }

    /** Queries the unsent counts of pipe's outbound lanes (for its statistics); on the loop. */
    public void refreshUnsent(long pipe) {
        for (int k = 0; k < carriers.size(); k++) {
            CarrierSet.Attached c = carriers.get(k);
            if (c.pipe == pipe && (c.t.directions() & io.zmux.internal.core.Action.DIR_OUT) != 0) core.unsentReported(c.pipe, c.lane, c.t.unsent());
        }
    }

    void apply(Action a) {
        if (a.kind() == Action.Kind.ABORT || (a.kind() == Action.Kind.CLOSE && a.dir() == Action.DIR_BIDI)) {
            JoinerGate g = joinerGates.get(a.pipe());
            if (g != null) {
                Throwable cause = core.state().compareTo(SessionState.CLOSING) >= 0 ? CoreException.session(terminal())
                        : a.cause() instanceof io.zmux.JoinTimeoutException timeout ? timeout
                        : g.future.receipt.gone();
                if (!g.withdraw(cause)) g.end(cause);
                return;
            }
        }
        if (a.kind() == Action.Kind.OPEN_LANE) {
            for (int i = 0; i < carriers.size(); i++) {
                CarrierSet.Attached c = carriers.get(i);
                if (c.pipe == a.pipe() && c.lane == 0) { openLane(c); break; }
            }
            return;
        }
        for (int i = carriers.size() - 1; i >= 0; i--) {
            CarrierSet.Attached c = carriers.get(i);
            if (c.pipe != a.pipe() || (c.t.directions() & a.dir()) == 0) continue;
            if ((a.kind() == Action.Kind.SHUTDOWN || a.kind() == Action.Kind.RESET_LANE) && c.lane != a.lane()) continue;
            switch (a.kind()) {
                case SHUTDOWN -> c.t.shutdownOutput();
                case CLOSE -> {
                    if ((c.t.directions() & ~a.dir()) == 0) {
                        carriers.remove(c, null);
                    } else {
                        if ((a.dir() & Action.DIR_IN) != 0) c.t.shutdownInput();
                        if ((a.dir() & Action.DIR_OUT) != 0) c.t.shutdownOutput();
                    }
                }
                case ABORT, RESET_LANE -> carriers.remove(c, aborted());
                default -> { }
            }
        }
    }

    /** A fresh cause per abort: a shared one would collect suppressed exceptions across sessions. */
    private static Throwable aborted() { return new java.io.IOException("pipe aborted"); }

    /** Told of every Locator joins may now name (true) or no longer name (false); the listener's routing. */
    private java.util.function.BiConsumer<byte[], Boolean> locatorListener;

    /** Installs the listener of Locator changes; on the loop or before the session runs. */
    public void locatorListener(java.util.function.BiConsumer<byte[], Boolean> l) { locatorListener = l; }

    // Only locally initiated joins have a receipt. A pipe handle keeps it past retirement.
    private final java.util.concurrent.ConcurrentMap<Long, CompletableFuture<Void>> confirmations =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** A publication that must remain independent of other completions in the same session. */
    public static void publishIndependently(Runnable callback) { Callbacks.EXECUTOR.execute(callback); }

    /** Delivers an asynchronous API result on this session's completion context. */
    public void publishCompletion(Runnable publication) { completions.execute(publication); }

    /** The process-wide lane entry still submits a lane to this session's listener, when it has one. */
    private volatile java.util.function.Consumer<CarrierSetup> processLaneAdmission;
    void processLaneAdmission(java.util.function.Consumer<CarrierSetup> admission) { processLaneAdmission = admission; }
    void admitProcessLane(CarrierSetup lane) {
        var admission = processLaneAdmission;
        if (admission != null) admission.accept(lane);
    }

    public CompletableFuture<Void> confirmation(long id) { return confirmations.get(id); }

    private java.util.function.BiConsumer<Long, io.zmux.internal.core.PipeReceipt> inboundAttachment;

    public void inboundAttachment(java.util.function.BiConsumer<Long, io.zmux.internal.core.PipeReceipt> listener) {
        inboundAttachment = listener;
    }

    private void inboundAttached(long pipe) {
        if (inboundAttachment != null) inboundAttachment.accept(pipe, core.receipt(pipe));
    }

    private java.util.function.LongConsumer pipeEnded;

    /** Told, on the loop, of every pipe that failed or closed: what the host above the core keeps per pipe goes. */
    public void pipeEnded(java.util.function.LongConsumer l) { pipeEnded = l; }

    /** Delivers a core event to the tracer and the event queue; on the loop (package-private for the tests of the tracer backlog). */
    void deliver(Event e) {
        if (e.kind() == Event.Kind.DEADLINE_STALLED) {
            hooks.warn("zmux protocol deadline made no progress: " + e.reason());
            return;
        }
        if (e.kind() == Event.Kind.PIPE_STATE && e.state() == io.zmux.internal.core.PipeInfo.Out.RETIRED) confirmations.remove(e.pipe());
        if (e.pipeTerminal() && pipeEnded != null) pipeEnded.accept(e.pipe());
        // From CLOSED on (the linger's retirements and carrier closes included) the tracer and the queue take nothing new.
        if (ended) return;
        trace(e);
        if (e.kind() == Event.Kind.CLOSED) {
            ended = true;
            events.freeze();
            return;
        }
        if (e.kind() == Event.Kind.RESUME_UNATTENDED) {
            hooks.warn("zmux session suspended with no session controller; it ends at its resume timeout unless the application adds a pipe");
        }
        if (eventSink != null) eventSink.accept(e);
        events.add(e);
    }

    /**
     * The next session event (a core Event or the RetiredPipes summary), or null with
     * waiter registered for the next one; on the loop.
     */
    public Object pollEvent(Waiter waiter) {
        return events.poll(waiter);
    }

    /**
     * The retirement summary: pipes retired since it was last read, of
     * those the ones whose failure or end was unread, and the last few retired IDs, oldest first.
     */
    public record RetiredPipes(long retired, long failed, long closed, List<Long> last) {}

    /** Queues an event of the API above the core (EventQueue#addApplication); on the loop. */
    public void addApplicationEvent(Object key, io.zmux.SessionEvent event) {
        if (ended) return;
        var sink = hooks.tracer();
        if (sink != null) {
            if (traceEstablished) traceEvent(sink, event);
            else {
                if (heldApplication == null) heldApplication = new ArrayList<>();
                heldApplication.add(event);
            }
        }
        events.addApplication(key, event);
    }

    private record ControlEvent(Event after, io.zmux.SessionEvent.ControlEvent event) {}
    private java.util.ArrayDeque<ControlEvent> controlEvents;

    /** Queues a controller event in the same order as the protocol events of the owner turn. */
    public void controlEvent(io.zmux.SessionEvent.ControlEvent event) {
        if (controlEvents == null) controlEvents = new java.util.ArrayDeque<>();
        controlEvents.addLast(new ControlEvent(core.outbox().lastEvent(), event));
        markDirty();
    }

    private void deliverControlEvents(Event after) {
        if (controlEvents == null) return;
        for (ControlEvent next; (next = controlEvents.peekFirst()) != null && next.after() == after; ) {
            controlEvents.removeFirst();
            addApplicationEvent(next.event().getClass(), next.event());
        }
    }

    /** Withdraws a waiter registered by {@link #pollEvent}; on the loop. */
    public void cancelEventWait(Waiter waiter) {
        events.cancel(waiter);
    }

    /** A failure inside the endpoint: the session closes with INTERNAL_ERROR. */
    void internalError(Throwable t) {
        if (hooks.logger() != null) hooks.log(io.zmux.LogSink.Level.ERROR, "zmux session failed", t);
        else Logs.log(io.zmux.LogSink.Level.WARNING, "zmux session failed", t);
        failInternal(t);
    }

    /**
     * Closes with INTERNAL_ERROR. The CONNECTION_CLOSE goes out as in any close: a write still
     * in flight on the carrier holds it back until it completes, so the session ends once it went
     * out, or after {@link #FAIL_WAIT} at the latest. A second failure meanwhile ends it at once.
     */
    void failInternal(Throwable t) {
        if (finished) return;
        if (failing) { finish(); return; }
        failing = true;
        try {
            if (core.state() != SessionState.CLOSED) core.forceClose(t);
            drive();
        } catch (RuntimeException | AssertionError | StackOverflowError e2) {
            finish();
        }
        if (!finished) schedule(failTimer, Time.add(now(), FAIL_WAIT));
    }

    /** As {@link #failInternal}, but the session ends now: its loop is gone, or it never started. */
    void failInternalNow(Throwable t) {
        failInternal(t);
        finish();
    }

    /** How long a session closing after a failure inside the endpoint waits for its CONNECTION_CLOSE to go out. */
    static final long FAIL_WAIT = 2 * Time.SECOND;

    /** A failure inside the endpoint closes the session: set once. */
    private boolean failing;

    private final TimerHeap.Timer failTimer = new TimerHeap.Timer() {
        @Override
        public void fire(long now) { finish(); }
    };

    /** Releases everything once the session is CLOSED. */
    private void finish() {
        if (finished) return;
        finished = true;
        LaneRoutes.remove(this);
        publishSnapshots();
        schedule(timer, io.zmux.internal.core.Time.NEVER);
        schedule(heldTimer, Time.NEVER);
        schedule(failTimer, Time.NEVER);
        if (domainTimers != null) {
            domainTimers.clear();
            rearmDomain();
        }
        loop.removeShutdownHook(shutdownHook);
        cancelActivations();
        carriers.closeAll();
        endHandshakes(CoreException.session(terminal()));
        pipeWaiters.clear();
        pickers.clear();
        callbacks.close();
        publishResources();
        SessionError e = terminal();
        CoreException ended = CoreException.session(e);
        mailbox.close(ended);
        lanes.sessionEnded(ended);
        while (live != null) { Operation<?> op = live; untrack(op); op.settle(ended); }
        events.end();
        controlEvents = null;
        confirmations.clear();
        // The whole end: once the closed carriers were released, bounded for a carrier that never reports it.
        // Carrier release is host I/O: bounded on host time, which runs on even when the session clock or the loop stops.
        io.zmux.internal.util.Futures.completeOnTimeout(carriers.released(), null,
                        Session.MAX_LINGER, java.util.concurrent.TimeUnit.NANOSECONDS)
                .whenComplete((v, x) -> completions.execute(() -> closed.complete(e)));
    }

    boolean finished() { return finished; }

}
