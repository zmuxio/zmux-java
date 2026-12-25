package io.zmux;

import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Configuration of a {@link ZmuxListener}, immutable; {@link #defaults()}, {@link #of(ZmuxConfig)}
 * or {@link #builder()}.
 *
 * <p>Use {@link Builder#offerConfig} to select the first advertised transport parameters
 * and {@link Builder#sessionConfig} to configure a newly admitted session. The offer hook
 * runs before classification, including for joins, so keep it light and free of side
 * effects. The session hook can raise the advertised stream limits and connection window
 * and choose unadvertised settings. The listener supplies the clock and the arrival's
 * handshake, first-record and pending-join timeouts. Use {@link Builder#onAbandon}
 * to release application state for a new session that never reaches {@link ZmuxListener#accept()}.
 */
public final class ListenerConfig {
    /** The longest instance ID. */
    public static final int MAX_INSTANCE_ID = 8;

    private static final ListenerConfig DEFAULTS = builder().build();

    private final ZmuxConfig session;
    private final TlsOptions tls;
    private final int backlog;
    private final ListenerLimits limits;
    private final CarrierCredential outboundCredential;
    public CarrierCredential outboundCredential() { return outboundCredential; }
    private final byte[] instanceId;
    private final java.util.function.Supplier<MemoryBudget> memoryBudget;
    private final Admission admission;
    private final Admission.Fallback fallback;
    private final InboundTransform inboundTransform;
    private final Consumer<RejectInfo> onReject;
    private final RejectInfo.Action rejection;
    private final Function<OfferRequest, ZmuxConfig> offerConfig;
    private final SessionSelector sessionConfig;
    private final BiConsumer<CarrierIdentity, Throwable> onAbandon;
    private final LogSink logger;
    private final BiConsumer<ZmuxSession, ZmuxPipe> onPipeAttached;

    private ListenerConfig(Builder b) {
        session = b.session; checkInbound(session); tls = b.tls; backlog = b.backlog;
        limits = b.limits;
        outboundCredential = b.outboundCredential;
        instanceId = b.instanceId.clone(); memoryBudget = b.memoryBudget;
        admission = b.admission; fallback = b.fallback;
        inboundTransform = b.inboundTransform; onReject = b.onReject; rejection = b.rejection;
        offerConfig = b.offerConfig; sessionConfig = b.sessionConfig; onAbandon = b.onAbandon; logger = b.logger; onPipeAttached = b.onPipeAttached;
    }

    /** A configuration of accepted sessions leaves the handshake timeout to the listener. */
    static void checkInbound(ZmuxConfig session) {
        if (session.memoryBudget != null) {
            throw new IllegalArgumentException("listener.session.memoryBudget is set. Leave it unset and configure listener.memoryBudget instead.");
        }
        if (session.timeouts().handshakeTimeoutSet) {
            throw new IllegalArgumentException("listener.session.timeouts.handshakeTimeout is set. Leave it unset and use listener.limits.handshakeTimeout.");
        }
    }

    public static ListenerConfig defaults() { return DEFAULTS; }

    /** The defaults with this session configuration. */
    public static ListenerConfig of(ZmuxConfig session) { return builder().session(session).build(); }

    public static Builder builder() { return new Builder(); }

    /** A builder starting from this configuration. */
    public Builder toBuilder() {
        Builder b = new Builder();
        b.session = session; b.tls = tls; b.backlog = backlog;
        b.limits = limits;
        b.outboundCredential = outboundCredential;
        b.instanceId = instanceId.clone(); b.memoryBudget = memoryBudget;
        b.admission = admission; b.fallback = fallback;
        b.inboundTransform = inboundTransform; b.onReject = onReject; b.rejection = rejection;
        b.offerConfig = offerConfig; b.sessionConfig = sessionConfig; b.onAbandon = onAbandon; b.logger = logger; b.onPipeAttached = onPipeAttached;
        return b;
    }

    /** The configuration of accepted and dialled sessions. */
    public ZmuxConfig session() { return session; }
    /** Server TLS of accepted socket carriers; null accepts plain TCP. */
    public TlsOptions tls() { return tls; }
    /** Established sessions waiting for {@link ZmuxListener#accept()}; default 1024. */
    public int backlog() { return backlog; }
    /** Runs off the session loop for each successfully admitted attachment. */
    public BiConsumer<ZmuxSession, ZmuxPipe> onPipeAttached() { return onPipeAttached; }
    /** Shared budget or null for a private 1 GiB per listener. */
    public MemoryBudget memoryBudget() { return memoryBudget == null ? null : memoryBudget.get(); }
    /** The leading bytes of every 16-byte session locator; random bytes fill the rest. */
    public byte[] instanceId() { return instanceId.clone(); }
    /**
     * The bounds of this configuration that {@link ZmuxListener#setLimits} changes later: the
     * listener's initial {@link ZmuxListener#limits()}.
     */
    public ListenerLimits limits() { return limits; }
    /**
     * The admission of every new carrier: the listener's socket and TLS carriers and those
     * given to {@link io.zmux.adapter.ListenerAdapter#handle}; null: none.
     */
    public Admission admission() { return admission; }
    /**
     * The carrier handler for every {@link AdmissionVerdict#TAKEOVER} and for
     * {@link AdmissionVerdict#FALLBACK} on a byte stream or upgraded transport,
     * including a WebSocket after upgrade. An HTTP request's fallback is its adapter's
     * HTTP handler. A decision that selects a missing handler stalls the carrier.
     */
    public Admission.Fallback fallback() { return fallback; }

    /** The transform of every carrier after its admission; null: none. */
    public InboundTransform inboundTransform() { return inboundTransform; }
    /** Observes local rejection diagnostics. */
    public Consumer<RejectInfo> onReject() { return onReject; }

    /** The silent refusal policy for an unauthenticated Establish or Join. */
    public RejectInfo.Action rejection() { return rejection; }

    /**
     * Selects the configuration whose transport parameters the listener sends before it knows whether the carrier
     * starts a session or joins one; null: {@link #session()}.
     */
    public Function<OfferRequest, ZmuxConfig> offerConfig() { return offerConfig; }

    /** Selects each new session's configuration; null: the offered one, else {@link #session()}. */
    public SessionSelector sessionConfig() { return sessionConfig; }

    /** Releases what the host keeps for a new session that {@link ZmuxListener#accept()} never returns; null: nothing. */
    public BiConsumer<CarrierIdentity, Throwable> onAbandon() { return onAbandon; }

    /** The listener's own logger; null: the logger of {@link #session()}. */
    public LogSink logger() { return logger; }

    /** Selects the configuration of one new session ({@link Builder#sessionConfig}). */
    @FunctionalInterface
    public interface SessionSelector {
        /**
         * The configuration of the session that request's carrier starts; null keeps the offered one, else
         * {@link ListenerConfig#session()}.
         *
         * @throws io.zmux.seal.RefusalException refuses the session with an application close, whether or not the
         *         session parameters were sent before
         * @throws Exception refuses the session; an unchecked one is a failure of the callback. The peer is told only
         *         behind parameters sent before
         */
        ZmuxConfig select(SessionRequest request) throws Exception;
    }

    /** Builds a {@link ListenerConfig}; every setter validates its value. */
    public static final class Builder {
        private ZmuxConfig session = ZmuxConfig.defaults();
        private TlsOptions tls;
        private int backlog = 1024;
        private BiConsumer<ZmuxSession, ZmuxPipe> onPipeAttached;

        /** Reports admitted bootstrap and Join attachments. */
        public Builder onPipeAttached(BiConsumer<ZmuxSession, ZmuxPipe> callback) {
            onPipeAttached = callback;
            return this;
        }
        private ListenerLimits limits = ListenerLimits.defaults();
        private CarrierCredential outboundCredential = CarrierCredential.NONE;

        public Builder outboundCredential(CarrierCredential credential) {
            outboundCredential = Objects.requireNonNull(credential);
            return this;
        }
        private byte[] instanceId = new byte[0];
        private java.util.function.Supplier<MemoryBudget> memoryBudget;
        private Admission admission;
        private Admission.Fallback fallback;
        private InboundTransform inboundTransform;
        private Consumer<RejectInfo> onReject;
        private RejectInfo.Action rejection = RejectInfo.Action.CLOSE;
        private Function<OfferRequest, ZmuxConfig> offerConfig;
        private SessionSelector sessionConfig;
        private BiConsumer<CarrierIdentity, Throwable> onAbandon;
        private LogSink logger;

        private Builder() {}

        /**
         * Selects the configuration whose transport parameters go out before the listener knows what the carrier is:
         * on a carrier of both directions before its first record, and in message 2 of a secure carrier with a
         * pre-shared key. Null (the default), or a null result, is {@link ListenerConfig#session()}.
         *
         * <p>It runs once for each such carrier, whether that becomes a session or a join, on the listener's event
         * loop and outside every lock, and delays what the peer waits for: it must be light, must not block and must
         * have no side effects. It runs even while draining. The result must leave
         * {@link io.zmux.Timeouts#handshakeTimeout()} unset, and the clock unset or the listener's; the memory budget stays
         * the listener's. An invalid result or an exception closes the carrier without a byte, counted in
         * {@link ListenerStats#rejected()}.
         *
         * <p>The server name of the request's {@link CarrierIdentity#info()} is empty over QUIC, HTTP/3 and WebTransport
         * unless the server learns it ({@link Admission.CarrierInfo#serverName()}).
         */
        public Builder offerConfig(Function<OfferRequest, ZmuxConfig> selector) { offerConfig = selector; return this; }

        /**
         * Selects each new session's configuration, for example {@link PipeAuth.Builder#exporter(boolean)} where the process
         * terminates TLS, a peer's own pre-shared key, or shaping limits. Null (the default), or a null result, keeps
         * the offered configuration, else {@link ListenerConfig#session()}.
         *
         * <p>It runs once for each new session the listener takes, when a secure carrier's client was committed or a first record
         * shows one, never for a drain refusal or join, on the listener's event loop and outside every lock: it must not block. The
         * result is held to what {@link #offerConfig} says of its own. It must also agree with the parameters already
         * offered ({@link SessionRequest#offered()}): only more streams or a larger connection window may be asked
         * for, every other advertised parameter stays, and settings that are not advertised are free. To give
         * some clients more, offer little and raise it here. A session whose configuration is refused, invalid or
         * in conflict closes after the parameters that went out, or without a byte when none did.
         *
         * <p>The server name of the request's {@link CarrierIdentity#info()} is empty over QUIC, HTTP/3 and WebTransport
         * unless the server learns it ({@link Admission.CarrierInfo#serverName()}).
         */
        public Builder sessionConfig(SessionSelector selector) { sessionConfig = selector; return this; }

        /**
         * Runs once for each new session that {@link ZmuxListener#accept()} never returns: refused or failed while it
         * was set up, or still waiting when the listener closes. It releases what the host registered for the session
         * in its gate's commit, in {@link #sessionConfig} or before its first pipe became active. It gets the carrier
         * and the cause, never runs for a join, runs outside every lock and must return promptly; an exception is
         * logged.
         */
        public Builder onAbandon(BiConsumer<CarrierIdentity, Throwable> callback) { onAbandon = callback; return this; }

        /**
         * The logger of the listener's own warnings, failures of its host callbacks ({@link #onReject()},
         * {@link #sessionConfig()}) among them. It is called outside every lock and must not block. Null
         * (the default): the logger of {@link #session()}. Sessions log to their own configuration's.
         */
        public Builder logger(LogSink l) { logger = l; return this; }

        /** The transform of every carrier after its admission ({@link InboundTransform}); null (the default): none. */
        public Builder inboundTransform(InboundTransform t) { inboundTransform = t; return this; }

        /**
         * Observes local first-message rejections. The callback runs outside every zmux lock
         * and must return promptly. {@link #rejection} selects the same outcome for all reasons.
         */
        public Builder onReject(Consumer<RejectInfo> observer) { onReject = observer; return this; }

        /**
         * Selects the entry's silent close or stall for Establish and Join refusals.
         * CLOSE is the default. A stall uses the stage's handshake deadline and the
         * listener's existing stall bounds and source limits.
         */
        public Builder rejection(RejectInfo.Action action) {
            rejection = Objects.requireNonNull(action);
            return this;
        }

        /** The admission of every new carrier; null (the default): none. */
        public Builder admission(Admission a) { admission = a; return this; }

        /** Sets the listener's carrier handler. A decision selecting this handler stalls if it is null. */
        public Builder fallback(Admission.Fallback f) { fallback = f; return this; }

        public Builder session(ZmuxConfig cfg) { session = Objects.requireNonNull(cfg); return this; }

        /** Server TLS for socket carriers; null (the default) accepts plain TCP. */
        public Builder tls(TlsOptions options) {
            if (options != null && options.serverName() != null) throw new IllegalArgumentException("listener.tls.serverName is set. Leave the server name unset for server TLS.");
            tls = options; return this;
        }

        public Builder backlog(int n) {
            if (n < 1) throw ZmuxConfig.invalid("listener.backlog", n, "at least 1");
            backlog = n; return this;
        }

        /** Use this budget for all sessions and carriers of the listener. */
        public Builder memoryBudget(MemoryBudget budget) {
            memoryBudget = budget.sharedSource();
            return this;
        }

        /** At most {@link #MAX_INSTANCE_ID} bytes. */
        public Builder instanceId(byte[] id) {
            byte[] v = id == null ? new byte[0] : id.clone();
            if (v.length > MAX_INSTANCE_ID) throw ZmuxConfig.invalid("listener.instanceId.length", v.length, "0.." + MAX_INSTANCE_ID + " bytes");
            instanceId = v; return this;
        }

        /** All the bounds {@link ListenerLimits} holds at once, replacing those set before. */
        public Builder limits(ListenerLimits l) { limits = Objects.requireNonNull(l); return this; }

        public ListenerConfig build() { return new ListenerConfig(this); }
    }
}
