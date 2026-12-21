package io.zmux;

import io.zmux.adapter.ListenerAdapter;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Event;
import io.zmux.internal.loop.ListenerHub;
import io.zmux.internal.loop.SessionBootstrap;
import io.zmux.internal.loop.SessionPlan;
import io.zmux.internal.loop.CarrierSetup;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.loop.SessionHost;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.util.Atomics;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.StandardSocketOptions;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import javax.net.ssl.SSLEngine;

/**
 * Accepts sessions, and the pipes that join them, on a TCP or TLS port. A new carrier is classified by its first record: it starts a session, which
 * {@link #accept()} offers once established (at most {@code backlog} wait, later ones are
 * refused), or it joins the session its Hello names. The listener's sessions share one
 * memory budget. A listener without a socket ({@link Zmux#listener(ListenerConfig)}) runs nothing of its own
 * until its first carrier; one with a socket runs its acceptor from creation. Either must be
 * {@link #close() closed}, which stops its tasks and ends its sessions.
 *
 * <p>If either peer can initiate a join, create the dialing session through
 * {@link #open} or {@link #start} on a listener as well. The listener publishes its locator
 * before the session's first transport parameters and retains incoming join and lane
 * routing. Its accept queue contains only sessions started by incoming bootstraps.
 * Closing the listener removes that routing. Sessions already handed to the application
 * retain their attached carriers.
 */
public final class ZmuxListener implements AutoCloseable {
    private static final long LISTENER_CLOSED_CODE = 0;
    private volatile ServerSocketChannel server;
    private final CarrierCredential outboundCredential;
    private final ZmuxConfig cfg;
    private final Supplier<SSLEngine> tls;
    private final boolean tlsSecure;
    private volatile InetSocketAddress localAddress;
    private final int backlog;
    private final BiConsumer<ZmuxSession, ZmuxPipe> onPipeAttached;
    /**
     * Established sessions not yet accepted. The loop offers without locks: a count reserves
     * a backlog slot, a permit per queued session wakes one acceptor.
     */
    private final ConcurrentLinkedQueue<Waiting> ready = new ConcurrentLinkedQueue<>();
    private final Object acceptLock = new Object();
    final AtomicInteger queued = new AtomicInteger();
    private final Semaphore available = new Semaphore(0);
    private final io.zmux.internal.memory.MemoryBudget.Listener budget;
    final ListenerHub hub;
    private final Admission admission;
    /** The limits in effect; written only under {@link #limitsLock}, which orders each write with the hub's copy. */
    private volatile ListenerLimits limits;
    private final Object limitsLock = new Object();
    private volatile Thread acceptor;
    /** Accept is closed: by {@link #shutdown} or {@link #close}. */
    private volatile boolean closed;
    /** Closed: the listener takes no carrier at all. */
    private final AtomicBoolean stopped = new AtomicBoolean();
    /** The running shutdown's bound, run at most once whichever caller's future triggers it; null: none started. */
    private final java.util.concurrent.atomic.AtomicReference<Shutdown> shutdownBound = new java.util.concurrent.atomic.AtomicReference<>();
    private final CompletableFuture<Void> terminated = new CompletableFuture<>();

    private ZmuxListener(ListenerConfig o) {
        outboundCredential = o.outboundCredential();
        this.cfg = o.session();
        // The whole configuration is checked here, never first on a carrier: what does not depend on the carrier.
        cfg.coreSettings(CoreConfig.Role.RESPONDER, CoreConfig.Role.RESPONDER);
        TlsOptions t = o.tls();
        if (t != null) io.zmux.internal.platform.Alpn.require();
        String[] protos = ZmuxConfig.serverAlpn(cfg.runtime().protocols()).toArray(new String[0]);
        this.tls = t == null ? null : () -> t.serverEngine(protos);
        tlsSecure = t != null && t.secure();
        this.backlog = o.backlog();
        this.onPipeAttached = o.onPipeAttached();
        MemoryBudget configured = o.memoryBudget();
        MemoryBudget memory = configured != null ? configured : MemoryBudget.create(ZmuxConfig.DEFAULT_MEMORY_BUDGET);
        limits = o.limits().withDefaultPrefixes();
        this.budget = memory.ledger.register(limits.sessionReceiveGrowthLimit());
        this.hub = new ListenerHub(new ListenerHub.Owner() {
            private final SessionPlan own = new Plan(cfg, cfg.driverHooks);

            @Override
            public io.zmux.internal.loop.DriverHooks hooks() { return cfg.driverHooks; }

            @Override
            public void log(LogSink.Level level, String message, Throwable error) {
                if (o.logger() != null) io.zmux.internal.loop.DriverHooks.log(o.logger(), level, message, error);
                else cfg.driverHooks.log(level, message, error);
            }

            @Override public SessionPlan plan() { return own; }

            @Override
            public SessionPlan offer(OfferRequest request) throws SessionPlan.Invalid {
                return o.offerConfig() == null ? own : selected(o.offerConfig().apply(request), own);
            }

            @Override
            public SessionPlan session(SessionRequest request, SessionPlan base) throws Exception {
                return o.sessionConfig() == null ? base : selected(o.sessionConfig().select(request), base);
            }

            @Override public boolean admitsSession() { return !closed; }

            @Override
            public void started(SessionRuntime d, String alpn, SessionBootstrap boot) {
                offerWhenEstablished(d, new ZmuxSession(d, d.core(), alpn), boot);
            }

            @Override
            public void abandoned(CarrierIdentity identity, Throwable cause) {
                if (o.onAbandon() == null) return;
                try { o.onAbandon().accept(identity, cause); }
                catch (RuntimeException | Error failed) { log(LogSink.Level.WARNING, "the listener's onAbandon failed", failed); }
            }
        }, budget, o.instanceId(), limits);
        Admission adm = o.admission();
        admission = adm;
        // A refused Establish stalls at most this long, with or without an admission.
        long stallMax, stallMin;
        if (adm != null) {
            stallMax = ZmuxConfig.nanos(adm.stallMax());
            stallMin = ZmuxConfig.nanos(adm.stallMin());
        } else {
            stallMax = Admission.draw(30_000_000_000L, 120_000_000_000L);
            stallMin = Admission.draw(stallMax / 4, stallMax * 3 / 4);
        }
        hub.rejectStallMax(stallMax);
        if (adm != null) {
            long peekTimeout = adm.peekTimeout().map(ZmuxConfig::nanos).orElse(io.zmux.internal.core.Time.NEVER);
            hub.admission(adm.decider(), adm.peek(), adm.maxPeek(), adm.maxMessage(), peekTimeout, adm.isFallbackOnPeekTimeout(), adm.refusal(), stallMin, stallMax, o.fallback());
        }
        hub.inbound(o.inboundTransform());
        hub.rejection(o.rejection(), o.onReject());
    }

    /** A configuration of this listener's accepted sessions. */
    private record Plan(ZmuxConfig config, io.zmux.internal.loop.DriverHooks hooks) implements SessionPlan {
        @Override public CoreConfig settings() { return config.coreSettings(CoreConfig.Role.RESPONDER, CoreConfig.Role.RESPONDER); }
        @Override public CoreConfig funded(CoreConfig settings) { return config.withBudget(settings, CoreConfig.Role.RESPONDER); }
    }

    /** What the host selected, held to what stays the listener's; base for null. */
    private SessionPlan selected(ZmuxConfig choice, SessionPlan base) throws SessionPlan.Invalid {
        if (choice == null || choice == base.config()) return base;
        try {
            ListenerConfig.checkInbound(choice);
            if (choice.runtime().clockDomain != null && choice.runtime().clockDomain != cfg.runtime().clockDomain()) {
                throw new IllegalArgumentException("clockDomain differs from the listener's");
            }
            var plan = new Plan(choice, choice.driverHooks.withClock(cfg.runtime().clockDomain()));
            plan.settings();
            return plan;
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            throw new SessionPlan.Invalid("invalid session configuration: " + invalid.getMessage(), invalid);
        }
    }

    /** A listener without a socket ({@link Zmux#listener}). */
    static ZmuxListener unbound(ListenerConfig cfg) {
        return new ZmuxListener(cfg);
    }

    /** The listener's side of its {@link #adapter()} view. */
    private final AdapterPorts.Listener port = new AdapterPorts.Listener() {
        @Override public long stallNanos(InetSocketAddress source) { return hub.stallDuration(source); }
        @Override public io.zmux.adapter.JoinLookup knownJoin(java.nio.ByteBuffer prefix) { return hub.knownJoin(prefix); }
        @Override public CarrierSetup reserve(InetSocketAddress source) { return hub.reserve(source); }
        @Override public void outerComplete(CarrierSetup setup) { hub.outerComplete(setup); }
        @Override public void handshakeFailed(CarrierSetup setup) { hub.handshakeFailed(setup); }
        @Override public AdapterPorts.Carrier transfer(CarrierSetup setup, PipeIo io, JoinHint hint, boolean admitted, Object value, ListenerHub.Entry entry) {
            return ZmuxListener.this.transfer(setup, io, hint, admitted, value, entry);
        }
        @Override public AdapterPorts.Carrier refused(PipeIo io) { return ZmuxListener.refused(io, admission); }
        @Override public void countSetupFailure() { hub.counts().setupFailed(); }
        @Override public Duration firstRecordTimeout() { return limits.firstRecordTimeout(); }
        @Override public io.zmux.internal.spi.CarrierBudget carrierBudget() { return budget::acquireCarrier; }
        @Override public long memoryUsed() { return budget.used(); }
    };

    private final ListenerAdapter adapterView = AdapterPorts.listener(port);

    /**
     * The operations only a carrier adapter or a host's own accept loop needs: arrival slots,
     * handing carriers over, join lookups, setup-failure counting and the listener's own bounds.
     */
    public ListenerAdapter adapter() {
        return adapterView;
    }

    /** Takes ownership on entry and waits for classification and handoff or the fallback result. */
    public void handlePipe(PipeIo io, JoinHint hint) throws IOException {
        if (SessionHost.onHostThread()) {
            refused(Objects.requireNonNull(io), admission);
            throw new IllegalStateException("handlePipe on an owner loop");
        }
        adapter().handle(io, hint).awaitSetup();
    }

    private static AdapterPorts.Carrier refused(PipeIo io, Admission admission) {
        var c = new AdapterPorts.Carrier(new CarrierSetup());
        c.decide(admission == null ? AdmissionVerdict.ACCEPT : AdmissionVerdict.CLOSE, null);
        c.taken(false);
        c.setup.receive(io);
        c.setup.discard(null, false);
        return c;
    }

    /** Transfers a carrier whose slot is held. */
    private AdapterPorts.Carrier transfer(CarrierSetup setup, PipeIo io, JoinHint hint, boolean admitted, Object value, ListenerHub.Entry entry) {
        Objects.requireNonNull(io); Objects.requireNonNull(hint);
        CompletableFuture<ListenerHub.Decided> code = new CompletableFuture<>();
        if (!setup.arrive()) { // the slot's setup was withdrawn
            hub.admissionAborted(admitted);
            return refused(io, admission);
        }
        setup.receive(io);
        var h = new AdapterPorts.Carrier(setup);
        // The value is recorded before the verdict is reported (the hub completes code off the loop).
        code.thenAccept(d -> h.decide(switch (d.code()) {
            case ListenerHub.Admit.TAKEOVER -> AdmissionVerdict.TAKEOVER;
            case ListenerHub.Admit.FALLBACK -> AdmissionVerdict.FALLBACK;
            case ListenerHub.Admit.STALL -> AdmissionVerdict.STALL;
            case ListenerHub.Admit.CLOSE -> AdmissionVerdict.CLOSE;
            default -> AdmissionVerdict.ACCEPT;
        }, d.value(), d.takeover()));
        try {
            var loop = io.carrierConn() instanceof SessionRuntime parent ? parent.loop() : cfg.nextLoop();
            io.zmux.internal.loop.Transport carrier = hub.external(loop, io, hint, admitted, value, entry, code, h.setup);
            if (carrier == null) { h.taken(false); return h; }
            carrier.whenTaken().whenComplete((t, e) -> h.taken(Boolean.TRUE.equals(t)));
            return h;
        } catch (RuntimeException error) {
            hub.counts().refused();
            code.complete(new ListenerHub.Decided(ListenerHub.Admit.CLOSE, null));
            h.taken(false);
            setup.discard(error, true);
            return h;
        }
    }

    /**
     * The admission of this listener's carriers ({@link ListenerConfig#admission()}), read-only;
     * null: every carrier is accepted. Adapters that write a response before the listener's
     * first byte (an HTTP carrier's header) ask it whether a verdict is to wait for.
     */
    public Admission admission() { return admission; }

    /** The configuration of this listener's sessions ({@link ListenerConfig#session()}), which its dialers also use. */
    public ZmuxConfig config() { return cfg; }

    /**
     * The limits in effect: {@link ListenerConfig#limits()} until {@link #setLimits} replaces them,
     * an unset source prefix read back as its default length.
     */
    public ListenerLimits limits() { return limits; }

    /**
     * Replaces the listener's limits ({@link ListenerLimits}, valid by construction); new
     * carriers and the next decisions on held ones use them at once. Lowered pending bounds
     * refuse or displace new carriers until the count is below them, but close no carrier
     * already held. A lowered {@link ListenerLimits#maxSuspended()} closes the
     * longest-suspended sessions beyond it with ZMUX_RESUME_TIMEOUT: their close is queued on
     * each one's loop before this returns; a changed {@link ListenerLimits#firstRecordTimeout()} applies to carriers that
     * arrive after the call. A changed {@link ListenerLimits#sessionReceiveGrowthLimit()} applies to the
     * next receive-window reservations of all sessions. Changed source prefixes count new carriers at once; a carrier already
     * held keeps the source it was counted under until it leaves. Any thread.
     */
    public void setLimits(ListenerLimits l) {
        java.util.Objects.requireNonNull(l, "limits");
        synchronized (limitsLock) {
            budget.growth(l.sessionReceiveGrowthLimit());
            limits = l.withDefaultPrefixes();
            hub.limits(limits);
        }
    }

    /** Binds admitted joins during outgoing setup to the session handle returned to its caller. */
    final class OutgoingSession {
        final CompletableFuture<ZmuxSession> handle = new CompletableFuture<>();

        Runnable register(SessionRuntime runtime) {
            Runnable unregister = hub.register(runtime);
            if (onPipeAttached != null) {
                runtime.inboundAttachment((id, receipt) -> handle.thenAccept(session ->
                        attached(session, new ZmuxPipe(session, id, null, receipt))));
            }
            return unregister;
        }

        CoreConfig prepare(CoreConfig.Role role) throws IOException {
            if (closed) throw new ListenerClosedException();
            try { return hub.prepare(cfg.toCore(role, role)); }
            catch (IllegalStateException ended) { throw new ListenerClosedException(); }
        }
    }

    /** Credential inherited by an opener acting for this listener. */
    public CarrierCredential outboundCredential() { return outboundCredential; }

    /** Opens and registers one outgoing session. */
    public ZmuxSession open(CarrierOpener opener, Role role) throws IOException {
        Zmux.checkBlocking();
        Objects.requireNonNull(role);
        if (closed) throw new ListenerClosedException();
        if (role == Role.SERVER) throw new IllegalArgumentException("responder carriers go through handle");
        cfg.runtime().checkOpen();
        var lifetime = new Cancellation();
        try (var setup = new Cancellation()) {
            var request = new OpenRequest(setup, 0, CarrierOpener.Stage.BOOTSTRAP, Directions.BOTH,
                    java.util.List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())),
                    outboundCredential, cfg.handshakeBound(), lifetime, Attempt.Cause.BOOTSTRAP);
            var opened = opener.open(request);
            if (opened.failure() != null || opened.carriers().size() != 1) {
                for (var pipe : opened.carriers()) io.zmux.internal.loop.Bootstrap.discard(pipe, opened.failure());
                if (opened.failure() != null) throw Errors.failure(opened.failure());
                throw new IOException("bootstrap requires one carrier");
            }
            var session = start(io.zmux.internal.util.Seq.first(opened.carriers()), role);
            session.closed().whenComplete((end, failure) -> lifetime.cancel());
            return session;
        } catch (IOException | RuntimeException failure) {
            lifetime.cancel();
            throw failure;
        }
    }

    /**
     * Starts a session on an external carrier, with joins routed by this listener: as
     * {@link Role#CLIENT}, or {@link Role#AUTO} (designate its bootstrap dialer before
     * duplicate resolution). Responder carriers go through the {@link #adapter()}.
     */
    public ZmuxSession start(PipeIo io, Role role) throws IOException {
        CoreConfig.Role selected;
        try {
            if (role == Role.SERVER) throw new IllegalArgumentException("responder carriers go through handle");
            selected = Zmux.core(role);
        } catch (RuntimeException failure) {
            Bootstrap.discard(io, failure);
            throw failure;
        }
        return Zmux.external(Objects.requireNonNull(io), cfg, selected, new OutgoingSession());
    }

    /** Binds and starts serving TCP, or TLS when configured. */
    public ZmuxListener serve(InetSocketAddress address) throws IOException {
        Zmux.checkBlocking();
        return serve(open(address));
    }

    /** Takes ownership of a bound listening socket. */
    public ZmuxListener serve(ServerSocketChannel source) throws IOException {
        return serveOwned(Objects.requireNonNull(source));
    }

    private ZmuxListener serveOwned(ServerSocketChannel source) throws IOException {
        synchronized (acceptLock) {
            if (source == server) throw new IllegalStateException("already serving");
            try {
                if (closed) throw new ListenerClosedException();
                if (server != null) throw new IllegalStateException("already serving");
                if (!source.isBlocking() || !(source.getLocalAddress() instanceof InetSocketAddress local)) {
                    throw new IllegalArgumentException("expected a bound blocking TCP socket");
                }
                localAddress = local;
                server = source;
                acceptor = ZmuxThreads.start("zmux-acceptor", this::acceptLoop);
                return this;
            } catch (IOException | RuntimeException failure) {
                source.close();
                throw failure;
            }
        }
    }

    private static ServerSocketChannel open(InetSocketAddress address) throws IOException {
        var target = new SocketTarget(address, Long.MAX_VALUE);
        var local = target.resolve()[0];
        target.remaining("bind");
        ServerSocketChannel s = null;
        try {
            s = ServerSocketChannel.open();
            s.bind(local);
        } catch (IOException e) {
            if (s != null) {
                try { s.close(); } catch (IOException close) { e.addSuppressed(close); }
            }
            throw new CarrierFailedException("bind failed for " + address, e);
        }
        return s;
    }

    /**
     * Whether the listener is closed ({@link #close}, or the end of a {@link #shutdown}): it
     * takes no carrier at all, so an adapter that creates carrier state per request (the HTTP
     * exchange carrier) refuses new carriers.
     */
    public boolean isClosed() { return stopped.get(); }

    /** The bound address. */
    public InetSocketAddress localAddress() {
        if (localAddress == null) throw new IllegalStateException("external listener has no socket address");
        return localAddress;
    }

    /** First and largest pause after a failed accept (descriptor exhaustion and the like). */
    private static final long ACCEPT_BACKOFF_MIN = TimeUnit.MILLISECONDS.toNanos(5);
    /** Hands s to the accept queue once established; until then boot decides what becomes of it. */
    private void offerWhenEstablished(SessionRuntime d, ZmuxSession s, SessionBootstrap boot) {
        if (onPipeAttached != null) d.inboundAttachment((id, receipt) ->
                attached(s, new ZmuxPipe(s, id, null, receipt)));
        d.awaitingAccept(boot);
        d.eventSink(e -> {
            if (e.kind() != Event.Kind.ESTABLISHED) return;
            d.eventSink(null);
            boot.established(this::reserve, () -> {
                enqueue(new Waiting(s, boot));
                if (onPipeAttached != null) attached(s, s.pipe(0));
            });
        });
    }

    private void attached(ZmuxSession session, ZmuxPipe pipe) {
        SessionRuntime.publishIndependently(() -> {
            try {
                onPipeAttached.accept(session, pipe);
            } catch (RuntimeException | Error failure) {
                session.driver.hooks().log(LogSink.Level.WARNING, "pipe attachment callback failed", failure);
            }
        });
    }

    private static final long ACCEPT_BACKOFF_MAX = TimeUnit.SECONDS.toNanos(1);

    private void acceptLoop() {
        long backoff = 0;
        while (!stopped.get()) {
            SocketChannel ch;
            InetSocketAddress peer;
            try {
                ch = server.accept();
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                peer = ch.getRemoteAddress() instanceof InetSocketAddress a ? a : null;
                backoff = 0;
            } catch (IOException e) {
                if (stopped.get()) return;
                // A persistent failure (EMFILE, ENOBUFS) must not spin: back off exponentially.
                backoff = backoff == 0 ? ACCEPT_BACKOFF_MIN : Math.min(backoff * 2, ACCEPT_BACKOFF_MAX);
                LockSupport.parkNanos(backoff);
                continue;
            }
            var loop = cfg.nextLoop();
            if (tls == null) hub.socket(loop, ch, peer);
            else hub.tls(loop, ch, tls, tlsSecure, peer);
        }
    }

    /** A published session that no accept took yet. */
    private record Waiting(ZmuxSession session, SessionBootstrap boot) {
        /** Nobody will take it. */
        void abandon(String shutdown) {
            if (shutdown == null) session.abort(LISTENER_CLOSED_CODE, "listener closed");
            boot.abandon(shutdown == null ? new ListenerClosedException() : new IOException(shutdown));
        }
    }

    /** Takes a place in the accept queue unless the listener is closed or the backlog is full; never locks. */
    private boolean reserve() {
        if (closed) return false;
        for (int n = queued.get();; n = queued.get()) {
            if (n >= backlog) return false;
            if (queued.compareAndSet(n, n + 1)) return true;
        }
    }

    /** Queues a session in the place reserved for it. */
    private void enqueue(Waiting session) {
        ready.add(session);
        if (closed && ready.remove(session)) abandon(session);
        else available.release();
    }

    private void abandon(Waiting waiting) {
        queued.decrementAndGet();
        waiting.abandon(hub.shutdownReason());
    }

    /** The listener's outcome counts; any thread, no lock. */
    public java.util.List<Admission.VariantStat> variantStats() {
        return hub.counts().variantStats();
    }

    /** The listener's counts; any thread. */
    public ListenerStats stats() {
        var c = hub.counts();
        return new ListenerStats(c.sessions(), c.joins(), c.setupFailures(), c.rejectedCount(), c.refusedCount(), c.timedOutCount(),
                c.admission(), hub.peakPending());
    }

    /** Refuses subsequent new sessions with the supplied protocol reason. Existing sessions can still join carriers. */
    public void drain(String reason) { hub.drain(Objects.requireNonNull(reason)); }

    /** Accepts new sessions again unless shutdown has begun. */
    public void undrain() { hub.undrain(); }

    /** Waits for the next established session; {@link ListenerClosedException} once the listener closes. */
    public ZmuxSession accept() throws IOException {
        return take(false, 0);
    }

    /**
     * {@link #accept()} on a virtual thread; cancelling the future, or completing it from outside
     * ({@link ZmuxFuture#orTimeout}), interrupts the wait.
     */
    public ZmuxFuture<ZmuxSession> acceptAsync() {
        return ZmuxFuture.onThread("zmux-accept", this::accept);
    }

    /**
     * Waits at most timeout for the next established session: {@link SocketTimeoutException}
     * after it, {@link ListenerClosedException} once the listener closes.
     */
    public ZmuxSession accept(Duration timeout) throws IOException {
        return take(true, ZmuxConfig.nanos(Objects.requireNonNull(timeout, "timeout")));
    }

    private ZmuxSession take(boolean timed, long nanos) throws IOException {
        if (io.zmux.internal.loop.SessionHost.onHostThread()) throw new IllegalStateException("accept on a zmux event-loop thread");
        if (closed) throw new ListenerClosedException();
        try {
            if (!timed) available.acquire();
            else if (!available.tryAcquire(Math.max(0, nanos), TimeUnit.NANOSECONDS)) throw new SocketTimeoutException("no session within the accept timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted");
        }
        Waiting s;
        synchronized (acceptLock) {
            s = closed ? null : ready.poll();
            if (s != null) {
                // The session goes to the caller of accept.
                //noinspection resource
                s.session().driver.awaitingAccept(null);
            }
        }
        if (s == null) { available.release(); throw new ListenerClosedException(); } // close drained it: wake the next taker.
        queued.decrementAndGet();
        if (closed) available.release(); // The permit may have been close's wake-up: pass it on.
        return s.session();
    }

    /**
     * Shuts the listener down gracefully: {@link #accept()} fails from now on, the sessions not
     * yet accepted are refused, and no new session is taken (a new session's first record or
     * split bootstrap is refused); every session the listener accepted or dialed is shut down
     * ({@link ZmuxSession#shutdown(long, String)}) with code and reason, and until they have all
     * ended the listener still takes their joins and resumptions, which pass the source slot, the
     * TLS handshake and the admission as before. Then the listener {@link #close closes}. Returns
     * when it is closed.
     *
     * @param code an application error code, from 0 to 2<sup>62</sup> - 1
     * @param reason the reason; beyond 1024 bytes of UTF-8 it is cut at a character boundary
     */
    public void shutdown(long code, String reason) throws IOException {
        Zmux.checkBlocking();
        await(shutdownAsync(code, reason), null);
    }

    /**
     * {@link #shutdown(long, String)} bounded by timeout: once it expires, the sessions still
     * running are closed at once with code and reason ({@link ZmuxSession#close(long, String)})
     * and the listener closes. The caller receives a SocketTimeoutException.
     */
    public void shutdown(long code, String reason, Duration timeout) throws IOException {
        Zmux.checkBlocking();
        Objects.requireNonNull(timeout, "timeout");
        await(shutdownAsync(code, reason), timeout);
    }

    /**
     * {@link #shutdown(long, String)} without blocking: completes once the listener closed.
     * Completing the future from outside (cancel, {@link ZmuxFuture#orTimeout},
     * {@link ZmuxFuture#completeOnTimeout}) is the shutdown's bound: the sessions still running
     * are closed at once with code and reason, and the listener closes.
     * A call while a shutdown runs joins it: the first call's code and reason apply, and the bound of
     * any caller's future (or timeout) closes the listener.
     */
    public ZmuxFuture<Void> shutdownAsync(long code, String reason) {
        ZmuxSession.checkCode(code);
        byte[] r = ZmuxSession.reasonBytes(reason);
        Shutdown proposed = new Shutdown(boundOf(code, r), new CompletableFuture<>());
        Shutdown running = Atomics.setIfNull(shutdownBound, proposed);
        if (running != null) return running.observe();
        if (stopped.get()) {
            terminated.whenComplete((ignored, failure) -> proposed.result.completeExceptionally(new DrainIncompleteException()));
        } else {
            hub.beginShutdown(reason);
            closeAccept();
            var registered = hub.registered();
            var accepted = registered.stream().filter(d -> !d.awaitingAccept()).collect(io.zmux.internal.util.Lists.toList());
            terminated.whenComplete((ignored, failure) -> {
                Throwable first = null;
                for (SessionRuntime session : accepted) {
                    try {
                        ZmuxSession.verifyDrain(session);
                    } catch (java.util.concurrent.CompletionException error) {
                        if (first == null) first = error.getCause();
                    }
                }
                if (first == null) proposed.result.complete(null);
                else proposed.result.completeExceptionally(first);
            });
            for (SessionRuntime d : registered) d.post(() -> d.shutdownFromListener(code, r, reason));
            hub.onDrained(this::close);
        }
        return proposed.observe();
    }

    private record Shutdown(Runnable bound, CompletableFuture<Void> result) {
        ZmuxFuture<Void> observe() { return ZmuxFuture.of(result, bound); }
    }

    /**
     * The bound of a shutdown, run at most once: the sessions close at once, the listener with them.
     * Not on the thread that completed the future (the JDK's delay thread for orTimeout): close() blocks.
     */
    private Runnable boundOf(long code, byte[] r) {
        AtomicBoolean once = new AtomicBoolean();
        return () -> {
            if (once.compareAndSet(false, true)) ZmuxThreads.start("zmux-shutdown", () -> {
                for (SessionRuntime d : hub.registered()) d.post(() -> d.core().closeBounded(code, r, io.zmux.internal.core.Session.closeLimit,
                        d.now()));
                close();
            });
        };
    }

    private void await(ZmuxFuture<Void> f, Duration timeout) throws IOException {
        try {
            if (timeout == null) f.get();
            else f.get(Math.max(1, io.zmux.internal.core.Time.nanos(timeout)), TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            f.cancel(false);
            // The bound's close runs on its own thread: returns when the listener is closed, as documented.
            boolean interrupted = false;
            long end = System.nanoTime() + io.zmux.internal.core.Session.closeLimit + TimeUnit.SECONDS.toNanos(5);
            while (!terminated.isDone() && System.nanoTime() - end < 0) {
                try {
                    terminated.get(Math.max(1, end - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (InterruptedException i) {
                    interrupted = true;
                } catch (Exception ignored) {
                    break;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
            throw new SocketTimeoutException("listener shutdown timed out");
        } catch (InterruptedException e) {
            f.cancel(false);
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted");
        } catch (java.util.concurrent.ExecutionException e) {
            throw Errors.failure(e.getCause());
        }
    }

    /** Serializes the last transfer to an acceptor with shutdown. Callbacks run outside the lock. */
    void closeAccept() {
        synchronized (acceptLock) { closed = true; }
        for (Waiting waiting; (waiting = ready.poll()) != null; ) abandon(waiting);
        available.release(); // Wakes one waiting acceptor; each passes the wake-up on.
    }

    /**
     * Closes the listener at once: it takes no carrier any more (joins and resumptions
     * included), cancels the admission decisions under way, and aborts the sessions not yet
     * accepted; accepted sessions stay, but their pipes can no longer join.
     */
    @Override
    public void close() {
        if (!stopped.compareAndSet(false, true)) return;
        try {
            closeAccept();
            hub.close();
            budget.close();
            if (server != null) {
                try { server.close(); } catch (IOException ignored) { /* The listener is closed all the same. */ }
            }
            if (acceptor != null) acceptor.interrupt(); // Ends a backoff pause at once.
            try {
                if (acceptor != null && acceptor != Thread.currentThread()) acceptor.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        } finally {
            terminated.complete(null);
        }
    }
}
