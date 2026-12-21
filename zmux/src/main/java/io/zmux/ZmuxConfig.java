package io.zmux;

import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Time;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * Session configuration, immutable; {@link #defaults()} or {@link #builder()}. The builder has
 * immutable groups for timers, windows, multipath and scheduling. Not
 * calling a method keeps the setting's default; a value outside its range is rejected with
 * {@link IllegalArgumentException} when it is set, and a combination that cannot work (such as
 * multipath without a secret source) when the configuration is built or, for what depends on the
 * first pipe, when the session starts, before any byte is written. No value is ever raised,
 * lowered or dropped instead. A duration beyond the clock's range never fires.
 *
 * <p>An accessor that returns an empty {@link Optional}, {@link OptionalInt} or
 * {@link OptionalLong} means the option's one setting that is not a value, as its documentation
 * names it: off or none ({@link Timeouts#handshakeTimeout()}, {@link MultipathConfig#resumeTimeout()}), automatic ({@link Windows#maxStreamReceiveWindow()},
 * {@link Windows#maxConnectionReceiveWindow()},
 * {@link Scheduling#probation()}) or staged ({@link #maxIncomingUniStreams()}). No option has two such settings.
 */
public final class ZmuxConfig {
    /** The default ALPN identifier, as of QMux draft-02. */
    public static final String DEFAULT_ALPN = "qmux-02";
    /** The default handshake timeout. */
    public static final Duration DEFAULT_HANDSHAKE_TIMEOUT = Duration.ofNanos(CoreConfig.DEFAULT_HANDSHAKE_TIMEOUT);
    /** The default idle timeout. */
    public static final Duration DEFAULT_MAX_IDLE_TIMEOUT = Duration.ofMillis(CoreConfig.DEFAULT_IDLE_TIMEOUT_MILLIS);
    /** The default initial stream and connection receive windows. */
    public static final long DEFAULT_INITIAL_STREAM_RECEIVE_WINDOW = CoreConfig.DEFAULT_STREAM_WINDOW,
            DEFAULT_INITIAL_CONNECTION_RECEIVE_WINDOW = CoreConfig.DEFAULT_CONNECTION_WINDOW;
    /** The default send buffer. */
    public static final long DEFAULT_SEND_BUFFER = CoreConfig.DEFAULT_SEND_BUFFER;
    /** The default memory budget of a session without a listener. */
    public static final long DEFAULT_MEMORY_BUDGET = CoreConfig.DEFAULT_MEMORY_BUDGET;
    /** The default join timeout. */
    public static final Duration DEFAULT_JOIN_TIMEOUT = Duration.ofNanos(CoreConfig.DEFAULT_JOIN_TIMEOUT);
    /** The default bound of a {@link BeforeActive} call. */
    public static final Duration DEFAULT_BEFORE_ACTIVE_TIMEOUT = Duration.ofSeconds(10);
    /** The longest join deadline: no {@link Timeouts.Builder#joinTimeout join timeout} is longer. */
    public static final Duration MAX_JOIN_TIMEOUT = Duration.ofNanos(CoreConfig.MAX_JOIN_TIMEOUT);

    /** The default number of lanes accepted on each inbound pipe ({@link MultipathConfig.Builder#maxLanes}). */
    public static final long DEFAULT_MAX_LANES = 258;
    /** The default size of a Hello's first batch. */
    public static final int DEFAULT_JOIN_EARLY_HELLO = 8 << 10;
    /** The default {@link DatagramConfig.Builder#streamReceiveBytes}: 512 KiB per stream and direction. */
    public static final long DEFAULT_DATAGRAM_STREAM_BYTES = CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES;
    /** The default {@link DatagramConfig.Builder#sendBytes}: 1 MiB per session. */
    public static final long DEFAULT_DATAGRAM_SEND_BYTES = CoreConfig.DEFAULT_DATAGRAM_SEND_BYTES;
    /** The default {@link DatagramConfig.Builder#streamQueue}: 32 datagrams per stream and direction. */
    public static final int DEFAULT_DATAGRAM_STREAM_QUEUE = CoreConfig.DEFAULT_STREAM_DATAGRAMS;

    private static final java.security.SecureRandom RANDOM = new java.security.SecureRandom();
    private static final ZmuxConfig DEFAULTS = builder().build();

    private final Timeouts timeouts;
    public Timeouts timeouts() { return timeouts; }

    private final Windows windows;
    public Windows windows() { return windows; }

    private final RuntimeConfig runtime;
    public RuntimeConfig runtime() { return runtime; }

    private final Hooks hooks;
    public Hooks hooks() { return hooks; }

    private final SecurityConfig security;
    public SecurityConfig security() { return security; }

    private final MultipathConfig multipath;
    public MultipathConfig multipath() { return multipath; }

    private final Scheduling scheduling;
    public Scheduling scheduling() { return scheduling; }

    private final ShapingConfig shaping;
    public ShapingConfig shaping() { return shaping; }

    private final DatagramConfig datagram;
    public DatagramConfig datagram() { return datagram; }

    final java.util.function.Supplier<MemoryBudget> memoryBudget;
    final long maxIncomingStreams, maxIncomingUniStreams;
    final boolean datagrams;
    final io.zmux.internal.loop.DriverHooks driverHooks;

    private ZmuxConfig(Builder b) {
        memoryBudget = b.memoryBudget;
        maxIncomingStreams = b.maxIncomingStreams;
        maxIncomingUniStreams = b.maxIncomingUniStreams;
        datagrams = b.datagrams;
        timeouts = b.timeouts;
        windows = b.windows;
        runtime = b.runtime;
        hooks = b.hooks;
        security = b.security;
        multipath = b.multipath;
        scheduling = b.scheduling;
        shaping = b.shaping;
        datagram = b.datagram;
        Tracer tracer = hooks.tracer;
        driverHooks = new io.zmux.internal.loop.DriverHooks(tracer == null ? null : new io.zmux.internal.loop.DriverHooks.TraceSink() {
            @Override public SessionEvent view(io.zmux.internal.core.Event e) { return Events.traceEvent(e); }
            @Override public void established(SessionId session) { tracer.established(session); }
            @Override public void event(SessionId session, SessionEvent event) {
                if (event instanceof SessionEvent.PipeHold change) tracer.onPipeHold(session, change);
                else tracer.event(session, event);
            }
            @Override public void dropped(SessionId session, long count) { tracer.dropped(session, count); }
            @Override public void closed(SessionId session, io.zmux.internal.core.SessionError error) { tracer.closed(session, Errors.session(error)); }
        }, hooks.allowWindowGrowth,
                datagram.sendLimiter, datagram.receiveLimiter, Scheduling.picker(scheduling.scheduler), scheduling.scheduler, joinPolicy(), shaping.handshakeShaper, hooks.logger,
                runtime.clockDomain(), runtime.accounting);
    }

    private io.zmux.internal.loop.DriverHooks.JoinPolicy joinPolicy() {
        RecordPolicy policy = security.recordPolicy;
        AllowRecordMode allow = security.allowRecordMode;
        SessionPolicy initial = multipath.policy;
        BeforeActive before = hooks.beforeActive;
        long beforeBound = hooks.beforeActiveTimeout == null ? Time.NEVER : nanos(hooks.beforeActiveTimeout);
        InboundJoinHook inbound = hooks.inboundJoin;
        return new io.zmux.internal.loop.DriverHooks.JoinPolicy() {
            @Override public SessionPolicy initialPolicy() { return initial; }
            @Override public BeforeActive beforeActive() { return before; }
            @Override public long beforeActiveNanos() { return beforeBound; }
            @Override public InboundJoinHook inboundJoin() { return inbound; }
            @Override public Throwable publicError(io.zmux.internal.core.CoreException terminal) { return Errors.io(terminal); }

            private RecordPolicyInput carrier(io.zmux.internal.loop.Transport c) {
                return new RecordPolicyInput(c.exporterPresent(), c.bindable(), Optional.ofNullable(c.info().carrier().label()), false);
            }

            @Override public boolean allow(io.zmux.internal.loop.Transport c, RecordMode mode, Object peer) {
                return allow == null ? mode == RecordMode.SEALED : allow.allow(carrier(c), mode, peer);
            }

            @Override public RecordMode choose(io.zmux.internal.loop.Transport c) {
                return policy == null ? RecordMode.SEALED : policy.choose(carrier(c));
            }
        };
    }

    /** Shared standalone budget, or null for a private 1 GiB per session. */
    public MemoryBudget memoryBudget() { return memoryBudget == null ? null : memoryBudget.get(); }
    /** Configured peer bidirectional stream concurrency; 0: none. */
    public long maxIncomingStreams() { return maxIncomingStreams; }
    /** Configured initial unidirectional stream concurrency (0: none); empty: staged credit. */
    public OptionalLong maxIncomingUniStreams() { return maxIncomingUniStreams < 0 ? OptionalLong.empty() : OptionalLong.of(maxIncomingUniStreams); }

    /** The configured budget supplier, else the shaper's for the direction {@code role} sends. */
    private java.util.function.Supplier<io.zmux.shaping.ShapingBudget> budgetSource(CoreConfig.Role role) {
        if (shaping.budget != null || shaping.shaper == null) return shaping.budget;
        return shaping.shaper.budget(switch (role) {
            case INITIATOR -> Role.CLIENT;
            case RESPONDER -> Role.SERVER;
            case AUTO -> Role.AUTO;
        });
    }

    /** Resolves the direction budget. An absent supplier selects Lightweight. */
    static io.zmux.shaping.ShapingBudget askBudget(java.util.function.Supplier<io.zmux.shaping.ShapingBudget> s) {
        if (s == null) return io.zmux.shaping.ShapingBudget.LIGHTWEIGHT;
        return java.util.Objects.requireNonNull(s.get(), "shapingBudget");
    }
    /** Whether datagrams and datagram flows are on ({@link Builder#enableDatagrams}). */
    public boolean enableDatagrams() { return datagrams; }

    /** Whether sessions offer multipath: more than one steady attachment, or resume. */
    public boolean isMultipath() { return multipath.policy.limits().steadyAttachments() > 1 || multipath.resumeTimeout != null; }

    public static ZmuxConfig defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** A loop of the configured group for a new session; the group's owner closes it. */
    io.zmux.internal.loop.EventLoop nextLoop() {
        return runtime.eventLoops.next();
    }

    /**
     * TLS ALPN identifiers for a raw QUIC client or server. An empty identifier uses
     * {@link #DEFAULT_ALPN}. The configured identifier precedes its draft-01 alias, if any.
     */
    public static List<String> nextProtos(String identifier) {
        return List.copyOf(withAliases(List.of(identifier.isEmpty() ? DEFAULT_ALPN : identifier)));
    }

    /** The draft-01 alias of a configured ALPN identifier (qmux-02 has qmux-01, and each other identifier ending in -02 its -01 form), or null. */
    private static String alias(String id) {
        if (id.equals("qmux-02")) return "qmux-01";
        if (id.startsWith("qmux-02.")) return "qmux-01." + id.substring("qmux-02.".length());
        if (id.endsWith("-02")) return id.substring(0, id.length() - 3) + "-01";
        return null;
    }

    /** The ALPN list a client offers: the configured identifiers, then their draft-01 aliases. */
    public static List<String> withAliases(List<String> ids) {
        java.util.ArrayList<String> out = new java.util.ArrayList<>(ids);
        for (String id : ids) {
            String alias = alias(id);
            if (alias != null && !out.contains(alias)) out.add(alias);
        }
        return out;
    }

    /**
     * The ALPN list a server hands to its TLS stack: each configured identifier immediately followed by its
     * draft-01 alias, so that the stack's selection by the server's own order is {@link #selectAlpn}.
     */
    public static List<String> serverAlpn(List<String> configured) {
        java.util.ArrayList<String> out = new java.util.ArrayList<>();
        for (String id : configured) {
            if (!out.contains(id)) out.add(id);
            String alias = alias(id);
            if (alias != null && !out.contains(alias)) out.add(alias);
        }
        return out;
    }

    /**
     * Server-side ALPN selection: the first configured identifier, in the server's order, that the client offered
     * as it is or as its alias (the identifier itself when both were offered); null: none.
     */
    public static String selectAlpn(List<String> configured, List<String> offered) {
        for (String form : serverAlpn(configured)) if (offered.contains(form)) return form;
        return null;
    }

    static long nanos(Duration d) { return Time.nanos(d); }

    /** The handshake timeout as a bound; one beyond the clock's range for no timeout. */
    Duration handshakeBound() {
        return timeouts.handshakeTimeout().orElse(java.time.temporal.ChronoUnit.FOREVER.getDuration());
    }

    /** The handshake timeout in nanoseconds; {@link Time#NEVER} for no timeout. */
    long handshakeNanos() {
        return timeouts.handshakeTimeout().map(ZmuxConfig::nanos).orElse(Time.NEVER);
    }

    /** The join timeout in nanoseconds. */
    long joinNanos() { return nanos(timeouts.joinTimeout); }

    /** Whole milliseconds of d, saturating. */
    private static long millis(Duration d) {
        try {
            return d.toMillis();
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    /** Advertised deadline in milliseconds, rounded up and bounded by the wire varint range. */
    private static long wireMillis(Duration d) {
        long m = millis(d);
        if (m >= VarInt.MAX) return VarInt.MAX;
        return d.equals(Duration.ofMillis(m)) ? m : m + 1;
    }

    /**
     * Checks a session that has no listener: it cannot accept joins, so neither more than one
     * pipe nor a rejoin works on it, unless it is the client, which joins its own.
     */
    void checkWithoutListener(CoreConfig.Role role) {
        if (role == CoreConfig.Role.INITIATOR) return;
        if (multipath.policy.limits().steadyAttachments() > 1) throw new IllegalArgumentException("multipath.steadyAttachments=" + multipath.steadyAttachments() + " requires a listener. Use 1 for a standalone server or peer.");
        if (multipath.resumeTimeout != null) throw new IllegalArgumentException("multipath.resumeTimeout=" + multipath.resumeTimeout + " requires a listener. Leave it unset on a standalone server or peer.");
    }

    io.zmux.internal.memory.SharedMemory standaloneBudget() {
        return (memoryBudget != null ? memoryBudget.get() : MemoryBudget.create(DEFAULT_MEMORY_BUDGET)).ledger;
    }

    // Only immutable protocol settings are shared. Per-session state is created below.
    private volatile CoreConfig.Settings protocolSettings;

    /** The core configuration for a session in the given transport role, with the budget drawn for it. */
    CoreConfig toCore(CoreConfig.Role role, CoreConfig.Role transportRole) {
        return withBudget(coreSettings(role, transportRole, standaloneBudget()), role);
    }

    /** Draws the session's shaping budget: once for each session, never to read or validate a configuration. */
    CoreConfig withBudget(CoreConfig settings, CoreConfig.Role role) {
        var source = budgetSource(role);
        return source == null ? settings : settings.toBuilder().shapingBudget(askBudget(source)).build();
    }

    /** {@link #toCore} without a shaping budget, which it does not draw; the parameters' random fields are fresh. */
    CoreConfig coreSettings(CoreConfig.Role role, CoreConfig.Role transportRole) {
        return coreSettings(role, transportRole, null);
    }

    private CoreConfig coreSettings(CoreConfig.Role role, CoreConfig.Role transportRole,
                                    io.zmux.internal.memory.SharedMemory budget) {
        CoreConfig.Builder c = CoreConfig.builder().budget(budget);
        c.role(role);
        c.transportRole(transportRole);
        c.handshakeTimeout(handshakeNanos());
        c.joinTimeout(joinNanos());
        CoreConfig.Epochs ed = CoreConfig.Epochs.DEFAULT;
        long period = security.epochPolicy.period == null ? Time.NEVER : nanos(security.epochPolicy.period);
        long joins = security.epochPolicy.joins < 0 ? Long.MAX_VALUE : security.epochPolicy.joins;
        c.epochs(new CoreConfig.Epochs(period, joins, security.epochPolicy.afterFirstPipe, security.epochPolicy.afterResume, ed.locatorPrefix()));
        c.keepAlive(scheduling.liveness.keepAlivePeriod().map(ZmuxConfig::nanos).orElse(CoreConfig.OFF));
        TransportParams p = c.local();
        p.maxIdleTimeoutMillis = timeouts.maxIdleTimeout == null ? 0L : wireMillis(timeouts.maxIdleTimeout);
        c.localIdleTimeout(timeouts.maxIdleTimeout == null ? 0L : nanos(timeouts.maxIdleTimeout));
        p.initialMaxData = windows.initialConnectionReceiveWindow;
        p.maxStreamDataBidiLocal = windows.initialStreamReceiveWindow;
        p.maxStreamDataBidiRemote = windows.initialStreamReceiveWindow;
        p.maxStreamDataUni = windows.initialStreamReceiveWindow;
        // At most the initial stream windows.
        p.maxPreambleSize = Math.min(p.maxPreambleSize, windows.initialStreamReceiveWindow);
        p.maxStreamsBidi = maxIncomingStreams;
        if (maxIncomingUniStreams >= 0) {
            c.stagedUni(false);
            p.maxStreamsUni = maxIncomingUniStreams;
        }
        c.streamWindowCap(windows.maxStreamReceiveWindow);
        c.connWindowCap(windows.maxConnectionReceiveWindow);
        c.windowPredicate(driverHooks.allowWindowGrowth() != null);
        c.datagramReceiveLimited(driverHooks.datagramReceive() != null);
        c.peerQuality(scheduling.peerQuality);
        if (scheduling.rttEvidenceValidity != null) c.rttEvidenceValidity(nanos(scheduling.rttEvidenceValidity));
        if (scheduling.minRttEvidenceValidity != null) c.minRttEvidenceValidity(nanos(scheduling.minRttEvidenceValidity));
        if (scheduling.queueDelayWindow != null) c.queueDelayWindow(nanos(scheduling.queueDelayWindow));
        if (scheduling.peerQualityMaxAge != null) c.peerQualityMaxAge(nanos(scheduling.peerQualityMaxAge));
        c.datagramWindow(datagram.dedupWindow).datagramDefaults(datagram.defaults);
        c.datagramCopyPolicy(datagram.copyPolicy);
        c.sendBuffer(windows.sendBuffer);
        // The per-stream packet budget also bounds a packet stream's capsules, with or without datagrams.
        c.datagramStreamQueue(datagram.streamQueue < 0 ? Integer.MAX_VALUE : datagram.streamQueue); // no bound: never reached
        c.datagramStreamBytes(datagram.streamReceiveBytes);
        c.datagramSendQueue(datagram.sendQueue);
        c.datagramSendBytes(datagram.sendBytes);
        if (datagrams) {
            c.datagrams(true);
            p.present |= TransportParams.DATAGRAM;
            p.maxDatagramFrameSize = TransportParams.DEFAULT_DATAGRAM_FRAME_CAP;
            c.datagramReceiveQueue(datagram.receiveQueue);
            c.datagramReceiveBytes(datagram.receiveBytes);
            c.datagramQueueDelay(datagram.queueDelay);
        }
        p.maxLanes = multipath.maxLanes;
        System.arraycopy(randomBytes(16), 0, p.laneKey, 0, 16);
        if (role == CoreConfig.Role.AUTO) {
            p.present |= TransportParams.ROLE;
            p.role = TransportParams.ROLE_AUTO;
            p.roleNonce = RANDOM.nextLong();
        }
        long g = Math.floorMod(RANDOM.nextLong(), 1L << 20);
        p.greaseId = 31 * g + 27;
        p.greaseValue = randomBytes(RANDOM.nextInt(17));
        c.shapingLimits(shaping.limits);
        c.shaper(shaping.shaper);
        c.sessionPolicy(multipath.policy.core());
        c.policy(Scheduling.policy(scheduling.scheduler));
        c.spreadChunk(scheduling.spreadChunk); c.overflowDelay(nanos(scheduling.overflowDelay));
        c.standbyProbe(scheduling.liveness.standbyProbe().map(ZmuxConfig::nanos).orElse(0L));
        c.probeInterval(scheduling.liveness.probeInterval().map(ZmuxConfig::nanos).orElse(0L)); c.probeJitter(scheduling.liveness.probeJitter());
        c.redundancy(scheduling.redundancy); c.latencyBudget(nanos(windows.latencyBudget));
        c.suspectFloor(nanos(scheduling.liveness.suspectFloor()));
        c.deadTimeout(scheduling.liveness.deadTimeoutNanos());
        if (scheduling.probation != null) c.probation(nanos(scheduling.probation));
        if (isMultipath()) {
            c.resume(multipath.resumeTimeout == null ? 0 : nanos(multipath.resumeTimeout));
            p.present |= TransportParams.MULTIPATH;
            if (multipath.pipeAuth != null && multipath.pipeAuth.useExporter()) p.secretFlags |= TransportParams.SECRET_EXPORTER;
            if (multipath.pipeAuth != null && multipath.pipeAuth.deferredPsk()) {
                p.secretFlags |= TransportParams.SECRET_PSK;
                c.deferredPsk(true);
            }
            if (multipath.pipeAuth != null && multipath.pipeAuth.psk() != null) {
                p.secretFlags |= TransportParams.SECRET_PSK;
                c.psk(multipath.pipeAuth.psk());
            }
            if (multipath.pipeAuth != null && multipath.pipeAuth.endToEnd()) c.declaredEndToEnd(true);
            p.present |= TransportParams.SESSION_CRYPTO;
            p.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
            c.joinEarlyHello(multipath.joinEarlyHello);
            System.arraycopy(randomBytes(16), 0, p.sessionNonce, 0, 16);
            if (multipath.resumeTimeout != null) {
                p.present |= TransportParams.RESUME;
                p.resumeGraceMillis = wireMillis(multipath.resumeTimeout);
            }
        }
        var shared = protocolSettings;
        var built = c.build(shared);
        if (shared == null) protocolSettings = built.settings();
        return built;
    }

    private static byte[] randomBytes(int n) {
        byte[] b = new byte[n];
        RANDOM.nextBytes(b);
        return b;
    }

    /** Builds a {@link ZmuxConfig}; each method checks its value. */
    public static final class Builder {
        private java.util.function.Supplier<MemoryBudget> memoryBudget;
        private long maxIncomingStreams = CoreConfig.DEFAULT_BIDI_STREAMS;
        private long maxIncomingUniStreams = -1;

        private boolean datagrams;

        private Timeouts timeouts = Timeouts.builder().build();
        public Timeouts timeouts() { return timeouts; }
        public Builder timeouts(Timeouts value) { timeouts = Objects.requireNonNull(value); return this; }

        private Windows windows = Windows.builder().build();
        public Windows windows() { return windows; }
        public Builder windows(Windows value) { windows = Objects.requireNonNull(value); return this; }

        private RuntimeConfig runtime = RuntimeConfig.builder().build();
        public RuntimeConfig runtime() { return runtime; }
        public Builder runtime(RuntimeConfig value) { runtime = Objects.requireNonNull(value); return this; }

        private Hooks hooks = Hooks.builder().build();
        public Hooks hooks() { return hooks; }
        public Builder hooks(Hooks value) { hooks = Objects.requireNonNull(value); return this; }

        private SecurityConfig security = SecurityConfig.builder().build();
        public SecurityConfig security() { return security; }
        public Builder security(SecurityConfig value) { security = Objects.requireNonNull(value); return this; }

        private MultipathConfig multipath = MultipathConfig.builder().build();
        public MultipathConfig multipath() { return multipath; }
        public Builder multipath(MultipathConfig value) { multipath = Objects.requireNonNull(value); return this; }

        private Scheduling scheduling = Scheduling.builder().build();
        public Scheduling scheduling() { return scheduling; }
        public Builder scheduling(Scheduling value) { scheduling = Objects.requireNonNull(value); return this; }

        private ShapingConfig shaping = ShapingConfig.builder().build();
        public ShapingConfig shaping() { return shaping; }
        public Builder shaping(ShapingConfig value) { shaping = Objects.requireNonNull(value); return this; }

        private DatagramConfig datagram = DatagramConfig.builder().build();
        public DatagramConfig datagram() { return datagram; }
        public Builder datagram(DatagramConfig value) { datagram = Objects.requireNonNull(value); return this; }

        private Builder() {}

        /** Share this budget across standalone sessions. A listener supplies its own budget. */
        public Builder memoryBudget(MemoryBudget budget) {
            memoryBudget = budget.sharedSource();
            return this;
        }

        /**
         * Target peer bidirectional stream concurrency, default 256: 0 (none) up to
         * {@link Zmux#MAX_STREAM_CREDIT}. The endpoint advertises what its memory budget can back.
         */
        public Builder maxIncomingStreams(long n) {
            if (n < 0 || n > Zmux.MAX_STREAM_CREDIT)
                throw invalid("maxIncomingStreams", n, "0.." + Zmux.MAX_STREAM_CREDIT);
            maxIncomingStreams = n; return this;
        }

        /**
         * Target initial peer unidirectional stream concurrency, 0 for none, at most
         * {@link Zmux#MAX_STREAM_CREDIT}. The endpoint advertises what its memory budget can back.
         * By default the target is 16 until the application first accepts a unidirectional
         * stream, then 256.
         */
        public Builder maxIncomingUniStreams(long n) {
            if (n < 0 || n > Zmux.MAX_STREAM_CREDIT)
                throw invalid("maxIncomingUniStreams", n, "0.." + Zmux.MAX_STREAM_CREDIT);
            maxIncomingUniStreams = n; return this;
        }

        /** Datagrams and datagram flows on or off (default off). */
        public Builder enableDatagrams(boolean on) { datagrams = on; return this; }

        /**
         * The configuration. Multipath and resume secret sources are checked when the session starts,
         * when a secure first carrier can supply them.
         */
        public ZmuxConfig build() {
            return new ZmuxConfig(this);
        }

    }

    /** Only pass public quantities, never identity or credential material. */
    static IllegalArgumentException invalid(String path, Object value, String range) {
        return new IllegalArgumentException(path + "=" + value + " is invalid. Set " + path + " to " + range + ".");
    }

    static int positive(int n, String what) {
        if (n < 1) throw invalid(what, n, "at least 1");
        return n;
    }

    static Duration positive(Duration d, String what) {
        if (Objects.requireNonNull(d, what).isNegative() || d.isZero()) throw invalid(what, d, "a positive duration");
        return d;
    }

    static Duration nonNegative(Duration d, String what) {
        if (Objects.requireNonNull(d, what).isNegative()) throw invalid(what, d, "a nonnegative duration");
        return d;
    }

}
