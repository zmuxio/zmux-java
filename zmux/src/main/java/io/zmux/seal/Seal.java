package io.zmux.seal;

import static io.zmux.seal.SecureCarrierException.Kind.INVALID_CONFIG;

import io.zmux.InboundTransform;
import io.zmux.RecordPolicyInput;
import io.zmux.ZmuxFuture;
import io.zmux.RecordMode;
import io.zmux.CarrierRejectedException;
import io.zmux.carrier.Framing;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.join.RecordProtection;
import io.zmux.internal.join.Sealer;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.core.CarrierAdmission;
import io.zmux.internal.core.HandshakePayer;
import io.zmux.internal.core.HandshakePlans;
import io.zmux.internal.core.HandshakeReceipts;
import io.zmux.internal.join.Dispatch;
import io.zmux.internal.join.Kdf;
import io.zmux.internal.join.Mode;
import io.zmux.internal.spi.SetupControl;
import io.zmux.internal.join.Tlv;
import io.zmux.internal.loop.PipeIoAccess;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.ClockDomain;
import io.zmux.internal.core.Time;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Runs Establish on carriers. On the server, install {@link #server(ServerConfig)} as
 * the listener's inbound transform. On the client, pass the result of
 * {@link #establish(PipeIo, ClientConfig)} to {@link io.zmux.Zmux#start}.
 *
 * <pre>{@code
 * // Server. Keep nodeKey open while the listener uses it.
 * var server = ServerConfig.builder(gate).staticKey(nodeKey).build();
 * var listenerConfig = ListenerConfig.builder()
 *         .session(config)
 *         .inboundTransform(Seal.server(server))
 *         .build();
 *
 * // Client. Obtain the pinned key ID and ticket credentials from your deployment.
 * var client = ClientConfig.builder()
 *         .anchor(new PinAnchor(nodeKeyId))
 *         .psk(handle, psk)
 *         .build();
 * var protectedPipe = Seal.establish(carrier, client).get();
 * var peer = Seal.peerOf(protectedPipe).orElseThrow();
 * try (var session = Zmux.start(protectedPipe, Role.CLIENT, config)) {
 *     // Open and accept streams.
 * }
 * }</pre>
 *
 * <p>A gate can select a static key per handle through its {@link Resolution}. A
 * pre-shared-key-only server can omit the default static key. The client and server
 * configurations each bound the peer's application data during the handshake.
 */
public final class Seal {
    /** Enough for a first record's classification; the listener itself bounds what follows. */
    private static final long MAX_RECORD = 1 << 20;

    private Seal() {}

    /** The key of clients without their own, generated once per process; a failed generation is tried again later. */
    private static volatile StaticKey processKey;
    private static final Object PROCESS_KEY_LOCK = new Object();

    private static StaticKey processKey() throws SecureCarrierException {
        StaticKey k = processKey;
        if (k != null) return k;
        synchronized (PROCESS_KEY_LOCK) {
            if (processKey == null) processKey = StaticKey.generate();
            return processKey;
        }
    }

    /**
     * Runs the client's handshake on carrier and completes with the pipe input for a session. On a failure,
     * and when the stage is cancelled, the carrier is closed; nothing is retried, a different choice being a
     * new carrier. The stage fails with a {@link SecureCarrierException} of the protocol's class, a {@link
     * CredentialsFailedException} when the {@link Anchor} passes no credential of the server, a {@link
     * NoReplyException} when the carrier ends or the timeout passes before the server's reply, a
     * {@link java.net.SocketTimeoutException} when it passes later, or with the carrier's own failure.
     * Cancelling the future, or completing it from outside ({@link ZmuxFuture#orTimeout}), stops the
     * handshake and closes the carrier.
     * A server that stalls a refused carrier leaves the client waiting until this timeout, so without a
     * handshake timeout the client waits until the server ends the stall.
     */
    public static ZmuxFuture<PipeIo> establish(PipeIo carrier, ClientConfig cfg) {
        return establish(carrier, cfg, ClockDomain.system());
    }

    static ZmuxFuture<PipeIo> establish(PipeIo carrier, ClientConfig cfg, ClockDomain clock) {
        Objects.requireNonNull(carrier, "carrier");
        Objects.requireNonNull(cfg, "cfg");
        CompletableFuture<PipeIo> f = new CompletableFuture<>();
        java.util.concurrent.atomic.AtomicBoolean replied = new java.util.concurrent.atomic.AtomicBoolean();
        Thread t = ZmuxThreads.unstarted("zmux-seal-establish", () -> {
            try {
                PipeIo r = client(carrier, cfg, replied);
                // A handshake that lost the race to the timeout or a cancel still owns the carrier: closing r's
                // reader also closes what the handshake holds of it and gives its receive credit back.
                if (!f.complete(r)) Bootstrap.discard(r, new java.util.concurrent.CancellationException());
            } catch (Throwable e) {
                Bootstrap.discard(carrier, e);
                f.completeExceptionally(e);
            }
        });
        cfg.handshakeTimeout().ifPresent(limit -> {
            // Standalone client Establish precedes any session configuration.
            var cancel = clock.schedule(Time.add(clock.now(), Time.nanos(limit)), () -> {
                var timeout = new java.net.SocketTimeoutException("handshake timeout " + limit);
                f.completeExceptionally(replied.get() ? timeout : new NoReplyException(timeout));
            });
            f.whenComplete((r, e) -> cancel.run());
        });
        f.whenComplete((r, e) -> {
            if (e != null) t.interrupt(); // The handshake wakes and closes the carrier.
        });
        t.start();
        return io.zmux.internal.spi.Spi.future(f, () -> f.completeExceptionally(new java.util.concurrent.CancellationException("establish cancelled")));
    }

    /**
     * The server's side of Establish as a listener's {@link InboundTransform}. A carrier whose first byte is
     * 02 is a Join and a lane is its session's: both pass on untouched. Anything else that is no Establish, and
     * every failed authentication, is a {@link CarrierRejectedException} and goes to {@link io.zmux.ListenerConfig#onReject()}.
     * Its reason is local, finer than the protocol's classes: {@code profile_disabled}
     * (not among the accepted Profiles), {@code unknown_handle}, {@code auth},
     * {@code binding_unavailable} (Bound on a carrier without a Binding), {@code record_mode} (a mode not
     * allowed), {@code gate_error} (a {@link Gate} call or the listener's offerConfig failed, its exception the cause, or the Handle has no static key), or another class of
     * the protocol, whose failure is the cause. The response and the way of refusing are the same for every
     * reason.
     */
    public static InboundTransform server(ServerConfig cfg) {
        Objects.requireNonNull(cfg, "cfg");
        return (carrier, ctx) -> {
            CompletableFuture<PipeIo> f = new CompletableFuture<>();
            Thread t = ZmuxThreads.start("zmux-seal-server", () -> {
                try {
                    PipeIo established = server(carrier, cfg, ctx, f::isCancelled);
                    if (!f.complete(established)) Bootstrap.discard(established, new java.util.concurrent.CancellationException());
                } catch (Throwable e) {
                    f.completeExceptionally(e); // The listener closes it, or sends it to OnReject.
                }
            });
            f.whenComplete((r, e) -> {
                if (f.isCancelled()) t.interrupt();
            });
            return f;
        };
    }

    /** The peer of a pipe input {@link #establish} returned; empty for any other. */
    public static Optional<Peer> peerOf(PipeIo io) {
        return PipeIoAccess.get().carrierPeer(Objects.requireNonNull(io, "io")) instanceof Peer p ? Optional.of(p) : Optional.empty();
    }

    private static io.zmux.internal.join.Framing framing(PipeIo p) {
        return p.framing() == Framing.MESSAGES ? io.zmux.internal.join.Framing.MESSAGE : io.zmux.internal.join.Framing.STREAM;
    }

    /** The carrier's Binding, from its exporter, null when it has none that holds. */
    private static byte[] binding(PipeIo p) throws SecureCarrierException {
        var exporter = p.capabilities().exporter();
        if (!p.isCarrierSecure() || exporter == null) return null;
        byte[] v = exporter.export(Kdf.EXPORTER_SEAL_BOUND, null, Kdf.BINDING_LEN);
        if (v == null) return null;
        // A split carrier's exporter gives the uplink's value followed by the downlink's when they differ.
        if (v.length == 2 * Kdf.BINDING_LEN) {
            return Kdf.binding(java.util.Arrays.copyOf(v, Kdf.BINDING_LEN), java.util.Arrays.copyOfRange(v, Kdf.BINDING_LEN, v.length));
        }
        return Kdf.binding(v, v);
    }

    /**
     * The plan of a message under the limits, after its wait: the padding field that takes the message from its length to the
     * planned one, wire and noise being what it is without padding.
     */
    private static int shape(HandshakeShaper s, HandshakePayer payer, PipeIo p, String message, int wire, int noise) throws InterruptedIOException {
        return shape(s, payer, p, message, wire, noise, nanos -> waitForShape(ClockDomain.system(), nanos));
    }

    @FunctionalInterface
    interface ShapeWait {
        void delay(long nanos) throws InterruptedIOException;
    }

    static int shape(HandshakeShaper s, HandshakePayer payer, PipeIo p, String message, int wire, int noise, ShapeWait clock)
            throws InterruptedIOException {
        if (s == null) return Tlv.paddingField(HandshakePlans.NO_ITEM);
        var plan = HandshakePlans.ask(s, new HandshakeShaper.View(p.carrier(), Profile.HANDSHAKE_ESTABLISH, message), () -> { });
        plan = HandshakePlans.limited(plan == null ? HandshakeShaper.UnitPlan.NONE : plan, payer.limits(), payer.budget());
        long wait = HandshakePlans.delayNanos(plan);
        if (wait > 0) clock.delay(wait);
        int room = Math.min(Sealer.MAX_MESSAGE - noise, HandshakePlans.structuralRoom(wire));
        // The optional bytes are cut to what the plan's charge admits after the messages before this one.
        room = (int) Math.min(room, payer.allowance(plan.charge()));
        // The planned length counts what the carrier adds to the write.
        int allowed = HandshakePlans.fill(plan, Math.addExact(wire, p.capabilities().writeOverhead()), room);
        int item = HandshakePlans.fit(allowed);
        payer.pay(plan.charge(), item == HandshakePlans.NO_ITEM ? 0 : HandshakePlans.itemSize(item), allowed, wait);
        return Tlv.paddingField(item);
    }

    /** Writes a message whose padding is paid for. */
    private static void write(HandshakeIo io, byte[] message, HandshakePayer payer) throws IOException {
        long dispatched = System.nanoTime();
        io.write(message);
        payer.written(dispatched, message.length);
    }

    /** The carrier of a handshake that completed, with what the messages of this end paid after those of the layers below. */
    private static PipeIo paid(PipeIo pipe, HandshakePayer payer) {
        return pipe.withCapabilities(caps -> caps.handshakeCost(HandshakeReceipts.join(pipe.capabilities().handshakeCost(), payer.receipts())));
    }

    private static void waitForShape(ClockDomain clock, long nanos) throws InterruptedIOException {
        var ready = new java.util.concurrent.CountDownLatch(1);
        var cancel = clock.schedule(Time.add(clock.now(), nanos), ready::countDown);
        try {
            ready.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException();
        } finally {
            cancel.run();
        }
    }

    /** What a framed unit of n Noise bytes takes on the carrier. */
    private static int unit(PipeIo p, int n) { return io.zmux.internal.join.Frames.unitLength(framing(p), n); }

    /** The client's static key, borrowed: the config or the process owns it. */
    private static StaticKey clientKey(ClientConfig c) throws SecureCarrierException {
        return orProcessKey(c.staticKey());
    }

    /** The given borrowed key, or the process key when there is none. */
    private static StaticKey orProcessKey(StaticKey key) throws SecureCarrierException {
        return key != null ? key : processKey();
    }

    private static PipeIo client(PipeIo p, ClientConfig c, java.util.concurrent.atomic.AtomicBoolean replied) throws IOException {
        if (p.reader() == null || p.writer() == null) throw new SecureCarrierException(INVALID_CONFIG, "an Establish needs both halves");
        if (c.anchor() == null && !c.isAllowPskOnly()) throw new SecureCarrierException(INVALID_CONFIG, "no Anchor");
        if (c.isRequirePqAuth() && c.anchor() == null) throw new SecureCarrierException(INVALID_CONFIG, "requirePqAuth without an Anchor");
        PinAnchor.checkPqAuth(c.anchor(), c.isRequirePqAuth());
        Profile profile = Profiles.client(c);
        if (c.isAllowPskOnly() && !profile.isPskBased()) throw new SecureCarrierException(INVALID_CONFIG, "allowPskOnly without a pre-shared key");
        Mode mode = Mode.of(c.mode());
        byte[] binding = null;
        if (mode == Mode.BOUND && (binding = binding(p)) == null) {
            throw new SecureCarrierException(INVALID_CONFIG, "Bound on a carrier without a Secure declaration or an exporter");
        }
        var hs = EstablishClient.create(profile, mode, framing(p), c.handle(), c.psk(), binding, clientKey(c)).maxAppData(ClientConfig.appDataLimit(c.maxAppDataBound()));
        // Message 1 carries application data only under a pre-shared key.
        EstablishPayload first = new EstablishPayload(null, profile.isPskBased() ? appData(c.appData(), 1, new AppDataSource.Known(profile, null, null)) : null, null, 0);
        int noise = Handshake.minLength(profile, 0) + first.length();
        var payer = new HandshakePayer(c.shapingBudget(), c.shapingLimits());
        int pad = shape(c.shaper(), payer, p, "hello", EstablishHello.headerLength(profile) + unit(p, noise), noise);
        byte[] hello = hs.writeHello(first.withPadding(pad, false));
        HandshakeIo io = new HandshakeIo(p);
        try {
            write(io, hello, payer);
            EstablishClient.Reply reply;
            try {
                reply = readUnit(io, b -> hs.readReply(b, 0, b.length));
            } catch (SecureCarrierException e) {
                throw e; // the reply came and failed: no NoReply
            } catch (IOException e) {
                if (e.getClass() == InterruptedIOException.class) throw e; // cancelled, or the timeout, which reports itself
                throw new NoReplyException(e);
            }
            replied.set(true);
            VerifyVerdict verdict = null;
            boolean pqAuth = false;
            // The server is judged before anything of this client is written.
            if (c.anchor() != null) {
                Verification.Judged j;
                try {
                    j = hs.verify(c.anchor(), c.localContext(), c.isRequirePqAuth());
                } catch (VerifyUnavailableException e) {
                    // The client judged the server and could not decide: its establishment fails as credentials failed.
                    throw new CredentialsFailedException(CredentialsFailedException.Detail.VERIFIER_UNAVAILABLE, "the verifier is unavailable", e);
                }
                verdict = j.verdict();
                pqAuth = j.pqAuthenticated();
            } else {
                hs.trustPskOnly(c.localContext());
            }
            // A proof's placeholder gives the message its length before the signature exists: shaping plans the whole plaintext.
            EstablishPayload last = new EstablishPayload(c.credential(), appData(c.appData(), 3, hs.known()), null, 0)
                    .withProof(c.signer() == null ? null : Proof.placeholder(c.signer()));
            noise = Handshake.minLength(profile, 2) + last.length();
            pad = shape(c.shaper(), payer, p, "finish", unit(p, noise), noise);
            write(io, hs.writeFinish(last.withPadding(pad, false), c.signer()), payer);
            Established done = hs.finish();
            Peer peer = new Peer(reply.peerStatic(), reply.credential(), verdict, null, profile, c.mode(), hs.peerAppData(), profile.pqConfidential(), pqAuth, null);
            return paid(wrap(io, done, peer), payer);
        } catch (Throwable e) {
            io.fail(); // what the handshake held of the carrier goes with it
            throw e;
        }
    }

    /**
     * The application data of message msg from src, null for none; peer is what is known of the peer then. A failure, or
     * an exception, ends the handshake; an interrupt (the timeout, a cancel) ends the wait.
     */
    private static byte[] appData(AppDataSource src, int msg, AppDataSource.Known peer) throws IOException {
        if (src == null) return null;
        try {
            Optional<byte[]> r = src.data(msg, peer).toCompletableFuture().get();
            return r.orElse(null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("application data of message " + msg);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new io.zmux.CallbackFailedException("application data of message " + msg, e.getCause());
        } catch (RuntimeException e) {
            throw new io.zmux.CallbackFailedException("application data of message " + msg, e);
        }
    }

    private interface UnitReader<T> {
        T read(byte[] b) throws SecureCarrierException;
    }

    /** Reads until reader takes a whole unit, and returns its result with the unit consumed. */
    private static <T> T readUnit(HandshakeIo io, UnitReader<T> reader) throws IOException {
        if (io.buf.length == 0 || io.messages()) io.fill();
        while (true) {
            try {
                T r = reader.read(io.buf);
                int used = switch (r) {
                    case EstablishClient.Reply x -> x.consumed();
                    case EstablishServer.Finish x -> x.consumed();
                    default -> throw new IllegalStateException();
                };
                io.consume(used);
                return r;
            } catch (SecureCarrierException e) {
                if (e.kind() != SecureCarrierException.Kind.INCOMPLETE || io.messages()) throw e;
                io.fill();
            }
        }
    }

    /** The carrier of a finished handshake, with the carrier first bytes before any later byte. */
    private static PipeIo wrap(HandshakeIo io, Established done, Peer peer) {
        PipeIo.Exporter exporter = (label, context, length) -> {
            try {
                return done.export(label, context, length);
            } catch (SecureCarrierException invalid) {
                return null;
            }
        };
        if (peer.mode() != RecordMode.SEALED) {
            return PipeIoAccess.get().withEstablished(io.rest(done.firstBytes()), peer.mode(), exporter, null, peer);
        }
        byte[] first = done.firstBytes();
        return PipeIoAccess.get().withEstablished(io.rest(null), peer.mode(), exporter, new RecordProtection() {
            @Override public int seal(ByteBuffer plain, ByteBuffer out) throws SecureCarrierException { return done.sealer().seal(plain, out); }
            @Override public int open(ByteBuffer ct, ByteBuffer out) throws SecureCarrierException { return done.opener().open(ct, out); }
            @Override public byte[] firstBytes() { return first; }
        }, peer);
    }

    /** The most a first-bytes item adds beside its value: its type and a length of up to four bytes. */
    private static final int FIRST_BYTES_ITEM = 1 + 4;

    private static String reason(SecureCarrierException e) { return e.kind().name().toLowerCase(Locale.ROOT); }

    private static PipeIo server(PipeIo p, ServerConfig c, InboundTransform.Context context,
                                 java.util.function.BooleanSupplier cancelled) throws Exception {
        SocketAddress src = context.hint().source();
        SetupControl setup = SetupControl.of(context);
        if (p.reader() == null || p.writer() == null) {
            throw new CarrierRejectedException(0, null, "invalid_config",
                    new SecureCarrierException(INVALID_CONFIG, "an Establish needs both halves"));
        }
        HandshakeIo io;
        try {
            io = new HandshakeIo(p);
        } catch (RuntimeException failed) {
            throw new CarrierRejectedException(0, null, "local_error", failed);
        }
        int wireProfile = 0;
        RecordMode mode = null;
        boolean authenticated = false, handedOver = false;
        byte[] psk = null; // the server's own copy of the Resolution's key, zeroed when the handshake ends
        try {
            var f = framing(p);
            // What the first bytes begin.
            loop:
            while (true) {
                if (io.buf.length == 0 || io.messages()) io.fill();
                Dispatch.Result d = Dispatch.classify(io.buf, 0, io.buf.length, f, MAX_RECORD);
                switch (d.kind()) {
                    case INCOMPLETE -> io.fill();
                    case JOIN -> { setup.existing(); return io.rest(null); }
                    case ESTABLISH -> { break loop; }
                    case RECORD -> {
                        // The one record that passes here is a lane's first.
                        ByteBuffer b = ByteBuffer.allocate(io.buf.length + 8);
                        if (io.messages()) VarInt.put(b, io.buf.length);
                        b.put(io.buf).flip();
                        switch (CarrierAdmission.classify(b, 0, b.limit(), MAX_RECORD).kind()) {
                            case MORE -> io.fill();
                            case LANE -> { setup.existing(); return io.rest(null); }
                            default -> throw new CarrierRejectedException(firstByte(io), null, "unknown_profile");
                        }
                    }
                    default -> throw new CarrierRejectedException(firstByte(io), null, "unknown_profile");
                }
            }
            setup.beginHandshake();
            EstablishHello h;
            while (true) {
                try {
                    h = EstablishHello.parseExact(io.buf, 0, io.buf.length, f);
                    break;
                } catch (SecureCarrierException e) {
                    if (e.kind() != SecureCarrierException.Kind.INCOMPLETE) throw new CarrierRejectedException(firstByte(io), null, reason(e), e);
                    if (io.messages()) throw new CarrierRejectedException(firstByte(io), null, "malformed");
                    io.fill();
                }
            }
            int profile = (int) h.profile().value();
            RecordMode receivedMode = Mode.record(h.mode());
            wireProfile = profile;
            mode = receivedMode;
            Refuser refuse = (why, cause) -> new CarrierRejectedException(profile, receivedMode, why, cause);
            boolean withPsk = h.profile().isPskBased();
            if (!c.acceptedProfiles().contains(h.profile())) throw refuse.of("profile_disabled", null);
            if (mode != RecordMode.SEALED && c.allowRecordMode() == null) throw refuse.of("record_mode", null);
            StaticKey key = c.staticKey();
            if (withPsk) {
                Resolution resolved;
                try {
                    resolved = c.gate().resolve(h.handle(), src);
                } catch (InterruptedException | InterruptedIOException cut) {
                    throw cutShort(refuse, cut);
                } catch (Exception failed) {
                    throw refuse.of("gate_error", failed);
                }
                if (resolved == null) throw refuse.of("unknown_handle", null);
                psk = resolved.psk();
                // The one check of a Resolution, before message 2; the KeyId is always derived from the chosen key.
                String invalid = invalid(resolved, psk);
                if (invalid != null) throw refuse.of("gate_error", new SecureCarrierException(SecureCarrierException.Kind.INVALID_CONFIG, invalid));
                key = Objects.requireNonNullElse(resolved.staticKey(), key);
            }
            // Only a Handle can lack a key: the configuration requires the default for the Profiles without one.
            if (key == null) throw refuse.of("gate_error", new SecureCarrierException(INVALID_CONFIG, "no static key for this Handle"));
            byte[] keyId = KeyId.staticKeyId(key.publicKey());
            // A carrier without the Bound contract has no Binding to check it with, whatever the client mixed.
            byte[] binding;
            try {
                binding = h.mode() == Mode.BOUND ? binding(p) : null;
            } catch (SecureCarrierException | RuntimeException e) {
                throw refuse.of("binding_unavailable", e);
            }
            if (h.mode() == Mode.BOUND && binding == null) throw refuse.of("binding_unavailable", null);
            io.consume(io.buf.length);
            EstablishServer hs;
            try {
                hs = EstablishServer.create(h, f, psk, binding, key).maxAppData(ClientConfig.appDataLimit(c.maxAppDataBound()));
                hs.readHello();
                io.checkClientWaited();
            } catch (SecureCarrierException e) {
                throw refuse.of(reason(e), e);
            }
            boolean anonymous = !withPsk;
            if (!c.handshakeLimits().tryAcquire(anonymous)) throw refuse.of("handshake_capacity", null);
            var payer = new HandshakePayer(c.shapingBudget(), c.shapingLimits());
            byte[] reply;
            boolean carriedFirstBytes;
            try {
                if (cancelled.getAsBoolean() || context.deadline().cancelled() || context.deadline().expired()) throw refuse.of("timeout", null);
                Credential cred;
                try {
                    cred = c.gate().credential(h.handle(), h.profile(), keyId, src);
                } catch (InterruptedException | InterruptedIOException cut) {
                    throw cutShort(refuse, cut);
                } catch (Exception failed) {
                    throw refuse.of("gate_error", failed);
                }
                byte[] data;
                try {
                    data = appData(c.appData(), 2, hs.known(c.localContext()));
                } catch (InterruptedIOException e) {
                    throw refuse.of("timeout", e);
                } catch (IOException failed) {
                    throw refuse.of("gate_error", failed);
                }
                // Profiles 1 and 3 carry the listener's first bytes in message 2; they follow at
                // completion only if they do not fit there.
                byte[] first = null;
                if (withPsk) {
                    var base = new EstablishPayload(cred, data, null, 0).withProof(c.signer() == null ? null : Proof.placeholder(c.signer()));
                    int floor = Sealer.MESSAGE_FLOOR;
                    int room = floor - (unit(p, floor) - floor) - Handshake.minLength(h.profile(), 1) - base.length() - FIRST_BYTES_ITEM;
                    try {
                        first = setup.offer(mode, new HelloInfo(h.handle(), h.profile(), mode, keyId), room);
                        if (first.length == 0) first = null;
                    } catch (java.util.concurrent.CancellationException cut) {
                        throw refuse.of("timeout", cut);
                    } catch (RuntimeException failed) {
                        throw refuse.of("gate_error", failed);
                    }
                }
                EstablishPayload second = new EstablishPayload(cred, data, first, 0).withProof(c.signer() == null ? null : Proof.placeholder(c.signer()));
                carriedFirstBytes = first != null;
                int noise = Handshake.minLength(h.profile(), 1) + second.length();
                int pad;
                try {
                    pad = shape(c.shaper(), payer, p, "reply", unit(p, noise), noise,
                            nanos -> waitForShape(context.deadline().clockDomain(), nanos));
                } catch (InterruptedIOException e) {
                    throw refuse.of("timeout", e);
                }
                // The client's e or ek is checked here: a low-order e or an ek coefficient out of range is refused.
                try {
                    reply = hs.writeReply(second.withPadding(pad, false), c.signer());
                } catch (SecureCarrierException e) {
                    throw refuse.of(reason(e), e);
                }
            } finally {
                c.handshakeLimits().release(anonymous);
            }
            if (cancelled.getAsBoolean() || context.deadline().cancelled() || context.deadline().expired()) throw refuse.of("timeout", null);
            try {
                io.checkClientWaited();
            } catch (SecureCarrierException e) {
                throw refuse.of(reason(e), e);
            }
            write(io, reply, payer);
            if (carriedFirstBytes) setup.delivered();
            EstablishServer.Finish finish;
            try {
                finish = readUnit(io, b -> hs.readFinish(b, 0, b.length));
            } catch (SecureCarrierException e) {
                throw refuse.of(reason(e), e);
            }
            VerifyVerdict verdict = null;
            boolean pqAuth = false;
            if (c.anchor() != null) {
                Verification.Judged j;
                try {
                    j = hs.verify(c.anchor(), finish, c.localContext(), c.isRequirePqAuth());
                } catch (CredentialsFailedException e) {
                    throw refuse.of("credentials_failed", e);
                } catch (VerifyUnavailableException e) {
                    throw refuse.of("verifier_unavailable", e);
                }
                verdict = j.verdict();
                pqAuth = j.pqAuthenticated();
            }
            authenticated = true;
            List<AppData> clientData = c.anchor() != null ? AppData.verified(finish.appData()) : finish.appData();
            Peer early = new Peer(finish.peerStatic(), finish.credential(), verdict, null, h.profile(), mode, clientData, h.profile().pqConfidential(), pqAuth, keyId);
            // No session keys are derived for a carrier already late.
            if (cancelled.getAsBoolean() || context.deadline().cancelled() || context.deadline().expired()) throw refuse.of("timeout", null);
            Established done;
            try {
                done = hs.finish();
            } catch (SecureCarrierException e) {
                throw refuse.of(reason(e), e);
            }
            // From here the listener owns the carrier's end, and tells the client of a refusal if it has the parameters.
            PipeIo inner = paid(wrap(io, done, early), payer);
            handedOver = setup.authenticated(inner);
            if (c.allowRecordMode() != null) {
                boolean exporter = p.capabilities().exporter() != null;
                if (!c.allowRecordMode().allow(new RecordPolicyInput(exporter, p.isCarrierSecure(), java.util.Optional.ofNullable(p.label()), true), mode, early)) throw refuse.of("record_mode", null);
            }
            // The commit is the last step that can fail: the deadline is judged with the entry into it.
            if (cancelled.getAsBoolean() || !setup.commit(Thread.currentThread()::interrupt)) throw refuse.of("timeout", null);
            Object value;
            try {
                value = c.gate().commit(new CommitRequest(h.handle(), early), src);
            } catch (Exception failed) {
                throw refuse.of("commit", failed);
            }
            // Accepted: no timeout, cancellation or later check refuses the carrier from here.
            Peer accepted = early.withValue(value);
            setup.committed(accepted);
            return PipeIoAccess.get().withCarrierPeer(inner, accepted);
        } catch (Throwable e) {
            if (!handedOver) io.fail(); // what the handshake held of the carrier goes with it
            if (!authenticated && e instanceof RuntimeException failed) {
                throw new CarrierRejectedException(wireProfile, mode, "local_error", failed);
            }
            throw e;
        } finally {
            if (psk != null) java.util.Arrays.fill(psk, (byte) 0);
        }
    }

    private interface Refuser {
        CarrierRejectedException of(String why, Throwable cause);
    }

    /**
     * Why a Resolution cannot serve the handshake, or null: a named static key that is closed. A Gate failure, never
     * the local configuration. The pre-shared key's length is the Resolution's own invariant.
     */
    private static String invalid(Resolution resolved, byte[] psk) {
        assert psk.length == Handshake.PSK_LEN : psk.length;
        String unusable = resolved.unusableKey();
        return unusable == null ? null : "Resolve's " + unusable;
    }

    /** A Gate call cut short by cancellation: the interrupt stays set and the handshake reports its timeout. */
    private static CarrierRejectedException cutShort(Refuser refuse, Exception cut) {
        if (cut instanceof InterruptedException) Thread.currentThread().interrupt();
        return refuse.of("timeout", cut);
    }

    private static int firstByte(HandshakeIo io) { return io.buf.length == 0 ? 0 : io.buf[0] & 0xff; }

}
