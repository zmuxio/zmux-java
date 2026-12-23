package io.zmux;

import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.loop.EventLoop;
import io.zmux.internal.loop.SessionHost;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.spi.Dial;
import io.zmux.internal.spi.Spi;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import javax.net.ssl.SSLEngine;

/**
 * Entry points: sessions over TCP, TLS or any pipe input. Establishment returns once the
 * peer's current transport parameters have been processed.
 */
public final class Zmux {
    private Zmux() {}

    /**
     * The largest stream count credit the encoding allows, 2<sup>60</sup> (RFC 9000):
     * the value that grants the peer as many streams as the protocol can count, in effect no
     * limit, for {@link ZmuxConfig.Builder#maxIncomingStreams(long)}, {@link ZmuxConfig.Builder#maxIncomingUniStreams}
     * and {@link ZmuxSession.Tuning#raiseIncomingStreams}. It is a value of their range, not an unlimited
     * setting; their none setting stays 0.
     */
    public static final long MAX_STREAM_CREDIT = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT;

    /** The record size limit before the peer's parameters arrive, 16382 bytes. */
    public static final int DEFAULT_MAX_RECORD_SIZE = io.zmux.internal.wire.TransportParams.DEFAULT_MAX_RECORD_SIZE;

    /** Calls {@code listener} with {@code ListenerConfig.defaults()}. */
    public static ZmuxListener listener() {
        return listener(ListenerConfig.defaults());
    }

    /** A listener without a socket: carriers arrive through its {@link ZmuxListener#adapter()}. */
    public static ZmuxListener listener(ListenerConfig cfg) {
        return ZmuxListener.unbound(java.util.Objects.requireNonNull(cfg, "cfg"));
    }

    /** Resolves two established sessions the application authenticated as connecting the same endpoints. */
    public static DuplicateResult resolveDuplicate(ZmuxSession a, ZmuxSession b, DuplicateOptions options) throws IOException {
        return Duplicates.resolve(a, b, options);
    }

    /** Calls {@code dial} with {@code DialOptions.DEFAULT}. */
    public static PipeIo dial(InetSocketAddress address) throws IOException {
        return dial(address, DialOptions.DEFAULT);
    }

    /**
     * Connects a TCP carrier. An address from {@link InetSocketAddress#createUnresolved} tries every address of
     * its host within the dial budget; a resolved one names a single address.
     */
    public static PipeIo dial(InetSocketAddress address, DialOptions options) throws IOException {
        checkBlocking();
        return await(dialAsync(address, options));
    }

    /** Calls {@code dialAsync} with {@code DialOptions.DEFAULT}. */
    public static ZmuxFuture<PipeIo> dialAsync(InetSocketAddress address) {
        return dialAsync(address, DialOptions.DEFAULT);
    }

    /** Resolves and connects off the caller thread. Cancelling discards any late connection. */
    public static ZmuxFuture<PipeIo> dialAsync(InetSocketAddress address, DialOptions options) {
        var target = new SocketTarget(address, options.config.handshakeNanos());
        return ZmuxFuture.onThread("zmux-dial", () -> {
            options.config.runtime().checkOpen();
            var channel = target.connect(options.socketSetup());
            try {
                present(channel, options.credential(), address);
                return Bootstrap.socketPipe(channel);
            } catch (IOException | RuntimeException failure) {
                channel.close();
                throw failure;
            }
        });
    }

    /** Borrows a raw carrier to present a prefix. The caller retains ownership on every outcome. */
    public static PipeIo presentPipe(PipeIo pipe, CarrierCredential credential) throws IOException {
        checkBlocking();
        if (pipe.writer() == null || pipe.framing() != io.zmux.carrier.Framing.BYTE_STREAM) {
            throw new IllegalArgumentException("a credential needs a byte-stream sending half");
        }
        var info = carrierInfo(pipe);
        if (info.earlyData()) throw new NotEstablishedException();
        byte[] prefix = credential.prefix(info);
        if (prefix != null && prefix.length != 0) {
            // The caller keeps the pipe, so the channel view over it stays open.
            //noinspection resource
            io.zmux.carrier.PipeChannel.of(pipe).write(java.nio.ByteBuffer.wrap(prefix));
        }
        return pipe;
    }

    private static Admission.CarrierInfo carrierInfo(PipeIo pipe) {
        var c = pipe.capabilities();
        return new Admission.CarrierInfo(null, null, c.applicationProtocol(), c.serverName(), c.exporter(),
                RequestHead.NONE, c.isTerminatedTls(), Admission.Stage.CARRIER, pipe.framing(), false, c.outerSecurity());
    }

    /** Transfers a bidirectional stream to a nested session carrier. */
    public static PipeIo streamPipe(ZmuxStream stream) {
        stream.claimIo();
        return new StreamPipe(stream).io();
    }

    /** Writes the credential prefix on a connected blocking socket without TLS; closes it on failure. */
    static void present(SocketChannel ch, CarrierCredential credential, InetSocketAddress address) throws IOException {
        Bootstrap.Presenter p = presenter(credential, address);
        if (p == null) return;
        try {
            byte[] b = p.prefix("", "", null, null);
            if (b == null) return;
            java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(b);
            while (buf.hasRemaining()) ch.write(buf);
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
    }

    /**
     * The presentation of credential on a carrier to address; null without a credential.
     */
    static Bootstrap.Presenter presenter(CarrierCredential credential, InetSocketAddress address) {
        if (credential == CarrierCredential.NONE) return null;
        return (alpn, serverName, exporter, tlsVersion) ->
                credential.prefix(new Admission.CarrierInfo(address, address, alpn, serverName, exporter, RequestHead.NONE, exporter != null, Admission.Stage.CARRIER, io.zmux.carrier.Framing.BYTE_STREAM, false, Admission.OuterSecurity.CLEAR)
                        .withOuterSecurity(Admission.OuterSecurity.tls(tlsVersion)));
    }

    static void checkBlocking() {
        if (SessionHost.onHostThread()) throw new IllegalStateException("blocking call on a zmux event-loop thread");
    }

    static <T> T await(ZmuxFuture<T> dial) throws IOException {
        try {
            return Spi.awaitDial(dial);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) throw failure;
            throw Errors.failure(e.getCause());
        }
    }

    /** Calls {@code dialTlsAsync} with {@code DialOptions.DEFAULT}. */
    public static ZmuxFuture<PipeIo> dialTlsAsync(InetSocketAddress address, TlsOptions tls) {
        return dialTlsAsync(address, tls, DialOptions.DEFAULT);
    }

    public static ZmuxFuture<PipeIo> dialTlsAsync(InetSocketAddress address, TlsOptions tls, DialOptions options) {
        var cfg = options.config;
        CompletableFuture<PipeIo> result = new CompletableFuture<>();
        var future = ZmuxFuture.of(result, () -> result.cancel(false));
        var target = new SocketTarget(address, cfg.handshakeNanos());
        Dial.start("zmux-dial-tls", result, () -> {
            var budget = cfg.standaloneBudget();
            SSLEngine engine = tls.clientEngine(address.getPort(), cfg.runtime().protocols());
            EventLoop loop = cfg.nextLoop();
            if (result.isDone()) return;
            SocketChannel ch = target.connect(options.socketSetup());
            try {
                Bootstrap.tlsPipe(loop, budget, cfg.runtime().clockDomain(), target.remaining("TLS"), ch, engine, tls.secure(),
                        presenter(options.credential(), address), result);
            } catch (IOException | RuntimeException failure) {
                ch.close();
                throw failure;
            }
        });
        return future;
    }

    /** Calls {@code dialTls} with {@code DialOptions.DEFAULT}. */
    public static PipeIo dialTls(InetSocketAddress address, TlsOptions tls) throws IOException {
        return dialTls(address, tls, DialOptions.DEFAULT);
    }

    public static PipeIo dialTls(InetSocketAddress address, TlsOptions tls, DialOptions options) throws IOException {
        checkBlocking();
        return await(dialTlsAsync(address, tls, options));
    }

    /** Calls {@code start} with {@code ZmuxConfig.defaults()}. */
    public static ZmuxSession start(PipeIo io, Role role) throws IOException {
        return start(io, role, ZmuxConfig.defaults());
    }

    /**
     * A session in the given role over any pipe input. A credential is presented where the
     * pipe was dialed, not here ({@link CarrierCredential}). The pipe input belongs to zmux from the
     * call on, whatever the outcome: zmux closes it on every failure, a configuration error
     * included, and the caller never does.
     *
     * <p>A {@link Role#SERVER} or {@link Role#AUTO} session opened here has no listener, so it
     * cannot accept joins: more than one steady attachment or a
     * {@link io.zmux.MultipathConfig.Builder#resumeTimeout(Duration)} on it is rejected with
     * {@link IllegalArgumentException} (use {@link io.zmux.adapter.ListenerAdapter#handle} instead).
     *
     * @throws IllegalArgumentException for a configuration that cannot work on this pipe input,
     *     before any byte is written; io is closed
     */
    public static ZmuxSession start(PipeIo io, Role role, ZmuxConfig cfg) throws IOException {
        CoreConfig.Role r;
        try {
            r = core(java.util.Objects.requireNonNull(role, "role"));
            cfg.checkWithoutListener(r);
        } catch (RuntimeException error) {
            Bootstrap.discard(io, error);
            throw error;
        }
        return external(io, cfg, r, null);
    }

    /** Calls {@code startEarly} with {@code ZmuxConfig.defaults()}. */
    public static ZmuxSession startEarly(PipeIo io) throws IOException {
        return startEarly(io, ZmuxConfig.defaults());
    }

    /**
     * Opens a client session on a resuming carrier and returns it before the peer's
     * current parameters arrive. The writer must implement
     * {@link io.zmux.carrier.PlainQmuxResumption} for this particular resumption.
     * Stream writes may be replayed. A rejected early flight is sent again after
     * the carrier restarts and the peer's current parameters arrive.
     *
     * @param io the resuming carrier, whose ownership passes to zmux
     * @param cfg the session configuration
     * @return the started session
     * @throws IOException if the carrier or the session could not be started
     */
    public static ZmuxSession startEarly(PipeIo io, ZmuxConfig cfg) throws IOException {
        var role = CoreConfig.Role.INITIATOR;
        try {
            if (!(io.writer() instanceof io.zmux.carrier.PlainQmuxResumption)) {
                throw new IllegalArgumentException("the bootstrap writer has no plain QMux resumption context");
            }
            cfg.checkWithoutListener(role);
        } catch (RuntimeException error) {
            Bootstrap.discard(io, error);
            throw error;
        }
        return started(startExternal(io, cfg, role, role));
    }

    static CoreConfig.Role core(Role role) {
        return switch (role) {
            case CLIENT -> CoreConfig.Role.INITIATOR;
            case SERVER -> CoreConfig.Role.RESPONDER;
            case AUTO -> CoreConfig.Role.AUTO;
        };
    }

    static ZmuxSession external(PipeIo io, ZmuxConfig cfg, CoreConfig.Role role, ZmuxListener.OutgoingSession outgoing)
            throws IOException {
        CoreConfig core;
        try {
            checkBlocking();
            core = outgoing == null ? cfg.toCore(role, role) : outgoing.prepare(role);
        } catch (IOException | RuntimeException error) {
            Bootstrap.discard(io, error);
            throw error;
        }
        return established(startExternal(io, cfg, core, cfg.driverHooks, outgoing), outgoing);
    }

    /** Starts a session over io without waiting for the peer's parameters. */
    static CompletableFuture<Bootstrap.Started> startExternal(PipeIo io, ZmuxConfig cfg, CoreConfig.Role role, CoreConfig.Role transport) {
        return startExternal(io, cfg, role, transport, cfg.driverHooks);
    }

    static CompletableFuture<Bootstrap.Started> startExternal(PipeIo io, ZmuxConfig cfg, CoreConfig.Role role,
                                                             CoreConfig.Role transport, io.zmux.internal.loop.DriverHooks hooks) {
        CoreConfig core;
        try {
            checkBlocking();
            core = cfg.toCore(role, transport);
        } catch (RuntimeException error) {
            Bootstrap.discard(io, error);
            throw error;
        }
        return startExternal(io, cfg, core, hooks, null);
    }

    private static CompletableFuture<Bootstrap.Started> startExternal(PipeIo io, ZmuxConfig cfg, CoreConfig core,
            io.zmux.internal.loop.DriverHooks hooks, ZmuxListener.OutgoingSession outgoing) {
        try {
            return Bootstrap.external(() -> io.carrierConn() instanceof SessionRuntime parent
                    ? parent.loop() : cfg.nextLoop(), core, io, hooks, outgoing == null ? null : outgoing::register);
        } catch (RuntimeException error) {
            Bootstrap.discard(io, error);
            throw error;
        }
    }

    static ZmuxSession started(CompletableFuture<Bootstrap.Started> f) throws IOException {
        try {
            Bootstrap.Started s = f.get();
            return new ZmuxSession(s.driver(), s.driver().core(), s.applicationProtocol());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (!f.cancel(false)) f.thenAccept(Bootstrap.Started::discard);
            throw new InterruptedIOException("interrupted");
        } catch (ExecutionException e) {
            throw Errors.failure(e.getCause());
        }
    }

    private static ZmuxSession established(CompletableFuture<Bootstrap.Started> f,
                                            ZmuxListener.OutgoingSession outgoing) throws IOException {
        ZmuxSession session = null;
        try {
            session = started(f);
            session.awaitEstablished(Long.MAX_VALUE);
            if (outgoing != null) outgoing.handle.complete(session);
            return session;
        } catch (IOException | RuntimeException failure) {
            if (outgoing != null) outgoing.handle.completeExceptionally(failure);
            if (session != null) session.close();
            throw failure;
        }
    }
}
