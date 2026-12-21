package io.zmux.internal.loop;

import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PlainQmuxResumption;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Session;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.join.Kdf;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.util.Futures;
import java.nio.channels.SocketChannel;
import java.util.concurrent.CompletableFuture;
import javax.net.ssl.SSLEngine;

/** Starts sessions on a loop over the built-in carriers or a pipe input. */
public final class Bootstrap {
    private Bootstrap() {}

    /** A started session: its driver and the negotiated application protocol ("" when none). */
    public record Started(SessionRuntime driver, String applicationProtocol) {
        public void discard() {
            driver.post(() -> driver.core().close(0, null));
        }

        void publish(CompletableFuture<Started> result) {
            if (!result.complete(this)) discard();
        }
    }

    /**
     * A client's credential presentation: the bytes its carrier starts with, before any
     * record, given the carrier's completed handshake (alpn and serverName "" and exporter
     * null without TLS). Called on the carrier's loop; an exception fails the session.
     */
    @FunctionalInterface
    public interface Presenter {
        byte[] prefix(String alpn, String serverName, io.zmux.carrier.PipeIo.Exporter exporter, String tlsVersion) throws java.io.IOException;
    }

    /** The prefix bytes of a carrier, computed on its loop. */
    @FunctionalInterface
    private interface Prefix {
        byte[] get() throws java.io.IOException;
    }

    /** Holds a carrier while its prefix is written, then starts the session. */
    private record Presenting(Runnable then, java.util.function.Consumer<Throwable> failed) implements Inbound {
        @Override public int bytes(Transport t, io.zmux.internal.buffer.ReadBuf buf, java.nio.ByteBuffer data, int pos, int lim) { return 0; }
        @Override public void ended(Transport t, boolean graceful, boolean partial) {}

        @Override public void written(Transport t, io.zmux.internal.core.Batch b, int confirmed, Throwable cause) {
            b.discard();
            if (cause != null) failed.accept(cause);
            else then.run();
        }
    }

    /**
     * On c's loop, before c is started: writes the prefix of presenter on the TLS carrier c
     * (its handshake completed), then runs then; fail gets the failure (c is still open).
     */
    static void present(TlsTransport c, Presenter presenter, Runnable then, java.util.function.Consumer<Throwable> fail) {
        present(c, () -> presenter.prefix(c.info().applicationProtocol(), c.serverName(), c::export, c.handshakeProtocol()), then, fail);
    }

    private static void present(Transport c, Prefix prefix, Runnable then, java.util.function.Consumer<Throwable> fail) {
        byte[] bytes;
        try {
            bytes = prefix.get();
        } catch (java.io.IOException | RuntimeException e) {
            fail.accept(e);
            return;
        }
        if (bytes == null || bytes.length == 0) {
            then.run();
            return;
        }
        if (c.info().carrier().framing() != io.zmux.internal.core.Framing.BYTES) {
            fail.accept(new IllegalArgumentException("a credential prefix needs a byte-stream carrier"));
            return;
        }
        c.rebind(new Presenting(then, fail));
        io.zmux.internal.core.Batch b = new io.zmux.internal.core.Batch();
        b.wrap(io.zmux.carrier.OutboundBatch.of(java.nio.ByteBuffer.wrap(bytes)));
        try {
            c.write(b);
        } catch (RuntimeException e) {
            b.discard();
            fail.accept(e);
        }
    }

    /** Starts a session on c, after writing prefix's bytes (prefix null: none). */
    private static CompletableFuture<Started> start(SessionHost loop, CoreConfig cfg, Transport c, String alpn,
                                                    DriverHooks hooks, java.util.function.Function<SessionRuntime, Runnable> registration,
                                                    Prefix prefix, PlainQmuxResumption early, CompletableFuture<Started> f) {
        java.util.function.Consumer<Throwable> fail = e -> {
            c.reject(e);
            Callbacks.EXECUTOR.execute(() -> f.completeExceptionally(e));
        };
        Runnable session = () -> {
            SessionRuntime driver = null;
            Runnable unregister = () -> {};
            try {
                if (!CarrierCapacity.reserve(c, cfg.budget(), false)) {
                    throw new IllegalStateException("carrier backing exceeds memory budget");
                }
                SessionRuntime d = new SessionRuntime(loop, new Session(cfg, hooks.clockDomain().now()), hooks);
                driver = d;
                if (early != null) {
                    byte[] block = early.rememberedParameters();
                    var remembered = TransportParams.decode(java.nio.ByteBuffer.wrap(block), 0, block.length);
                    if (!d.core().assumeRememberedPlain(remembered)) {
                        throw new IllegalArgumentException("invalid plain QMux resumption context");
                    }
                    ((ExternalTransport) c).deferBootstrapReader();
                }
                if (registration != null) unregister = registration.apply(d);
                var attachment = d.attachBootstrap(c);
                if (early != null) d.startEarlyHandshake((ExternalTransport) c, attachment, early);
                Callbacks.EXECUTOR.execute(() -> new Started(d, alpn).publish(f));
            } catch (io.zmux.internal.wire.WireException | java.io.IOException | RuntimeException e) {
                unregister.run();
                if (driver != null) driver.failInternalNow(e);
                c.reject(e);
                Callbacks.EXECUTOR.execute(() -> f.completeExceptionally(e));
            }
        };
        Runnable r = prefix == null ? session : () -> {
            // Only the loop may transfer the carrier from the pending prefix write to the session.
            class Presentation {
                boolean pending = true;

                void finish(Throwable error) {
                    if (!pending) return;
                    pending = false;
                    if (error != null) fail.accept(error);
                    else if (f.isCancelled()) c.reject(null);
                    else session.run();
                }
            }
            var presentation = new Presentation();
            f.whenComplete((value, error) -> {
                if (f.isCancelled()) loop.tryExecute(() -> presentation.finish(error));
            });
            present(c, prefix, () -> presentation.finish(null), presentation::finish);
        };
        if (loop.inLoop()) r.run();
        else if (!loop.tryExecute(r)) {
            c.reject(null); f.completeExceptionally(new IllegalStateException("event loop closed"));
        }
        return f;
    }

    /**
     * Closes a pipe input handed to zmux that never became a carrier: zmux owns it whatever the
     * outcome, so every failure before it is adopted closes both halves, each once.
     */
    public static CompletableFuture<Void> discard(PipeIo io, Throwable cause) {
        if (io == null) return CompletableFuture.completedFuture(null);
        try { if (io.reader() != null) io.reader().close(); }
        catch (RuntimeException error) { if (cause != null && cause != error) cause.addSuppressed(error); }
        finally {
            try {
                if (io.writer() != null) {
                    if (cause == null) io.writer().close(); else io.writer().abort(cause);
                }
            } catch (RuntimeException error) { if (cause != null && cause != error) cause.addSuppressed(error); }
        }
        return AdapterPorts.released(io);
    }

    /**
     * cfg checked against its first pipe c, before any byte is written, and reading the session
     * exporter late from c, the one source: when the peer's parameters arrive, through c, so
     * that whatever connection serves c by then is the one read. A secure first pipe is the
     * session secret's source and supersedes configured sources. Multipath or resume without a source, and
     * the exporter on a carrier without one, are configuration errors. On an error c is closed.
     */
    static CoreConfig withExporter(CoreConfig cfg, Transport c) {
        String error = exporterError(cfg, c);
        if (error != null) {
            c.reject(null);
            throw new IllegalArgumentException(error);
        }
        io.zmux.internal.join.Mode first = firstPipe(c);
        TransportParams l = cfg.local();
        if (first != null) return withSecureFirstPipe(cfg, first, () -> c);
        if ((l.secretFlags & TransportParams.SECRET_EXPORTER) == 0) return cfg;
        return cfg.toBuilder().exporter(() -> c.setup().host(() -> c.export(Kdf.EXPORTER_SESSION, null, 32))).build();
    }

    /**
     * cfg for a secure first pipe of mode, whose Establish is the session secret's source, on the
     * carrier that carrier gives once the session reads the exporter (it may not exist yet when
     * the parameters are fixed).
     */
    static CoreConfig withSecureFirstPipe(CoreConfig cfg, io.zmux.internal.join.Mode first, java.util.function.Supplier<Transport> carrier) {
        cfg.local().secretFlags = TransportParams.SECRET_EXPORTER;
        return cfg.toBuilder().secureFirstPipe(first).psk(null).deferredPsk(false).exporter(() -> {
            Transport c = carrier.get();
            return c == null ? null : c.setup().host(() -> c.export(Kdf.EXPORTER_SESSION, null, 32));
        }).build();
    }

    /** Why {@link PipeIo.Capabilities.Builder#exporter} refuses cfg on c, or null when it does not; touches neither. */
    static String exporterError(CoreConfig cfg, Transport c) {
        TransportParams l = cfg.local();
        if (firstPipe(c) != null) return null;
        if (l.has(TransportParams.MULTIPATH) && l.secretFlags == 0) {
            return "multipath or resume without a secret source: set PipeAuth with a pre-shared key"
                    + " (static or deferred) or the exporter, or use the secure carrier for the first pipe; endToEnd() alone is no source";
        }
        if ((l.secretFlags & TransportParams.SECRET_EXPORTER) != 0 && !c.exporterPresent()) return "PipeAuth.Builder.exporter() on a carrier without an exporter";
        return null;
    }

    private static io.zmux.internal.join.Mode firstPipe(Transport c) {
        io.zmux.RecordMode r = c.firstPipeMode();
        return r == null || r == io.zmux.RecordMode.UNMANAGED ? null : io.zmux.internal.join.Mode.of(r);
    }

    interface SocketInput {
        Transport claim(PipeIo pipe, SessionHost host);
    }

    /** Keeps the raw TCP transport available when the input has not been transformed. */
    public static PipeIo socketPipe(SocketChannel channel) {
        var raw = io.zmux.carrier.PipeChannel.pipe(channel, channel, io.zmux.carrier.Framing.BYTE_STREAM,
                io.zmux.Zmux.DEFAULT_MAX_RECORD_SIZE);
        class Reader implements io.zmux.carrier.PipeReader, SocketInput, AdapterPorts.ReleasingHalf {
            private final java.util.concurrent.atomic.AtomicBoolean taken = new java.util.concurrent.atomic.AtomicBoolean();
            private final PipeIo input = raw.withHalves(this, raw.writer()).withCarrier(io.zmux.CarrierKind.RAW);

            @Override public Transport claim(PipeIo pipe, SessionHost host) {
                return pipe == input && host instanceof EventLoop loop && taken.compareAndSet(false, true)
                        ? new SocketTransport(loop, channel) : null;
            }

            @Override public void start(Sink sink) {
                if (!taken.compareAndSet(false, true)) throw new IllegalStateException("reader already taken");
                raw.reader().start(sink);
            }

            @Override public void close() { raw.reader().close(); }
            @Override public java.util.concurrent.CompletionStage<Void> released() {
                return ((AdapterPorts.ReleasingHalf) raw.reader()).released();
            }
        }
        return new Reader().input;
    }

    public static void tlsPipe(EventLoop loop, io.zmux.internal.memory.SharedMemory budget, io.zmux.ClockDomain clock,
                               long timeout, SocketChannel ch, SSLEngine engine, boolean secure,
                               Presenter presenter, CompletableFuture<PipeIo> f) {
        Runnable cancel = TlsTransport.handshake(loop, ch, engine, clock, timeout, secure, budget, (c, err) -> {
            if (err != null) Callbacks.EXECUTOR.execute(() -> f.completeExceptionally(err));
            else if (f.isCancelled()) c.reject(null);
            else {
                Runnable deliver = () -> {
                    PipeIo io = c.asPipe();
                    Callbacks.EXECUTOR.execute(() -> { if (!f.complete(io)) c.reject(null); });
                };
                if (presenter == null) deliver.run();
                else {
                    // Handshake cancellation no longer owns the socket while the prefix is in flight.
                    f.whenComplete((pipe, failure) -> {
                        if (f.isCancelled()) loop.tryExecute(() -> c.reject(null));
                    });
                    present(c, presenter, deliver, failure -> {
                        c.reject(failure);
                        Callbacks.EXECUTOR.execute(() -> f.completeExceptionally(failure));
                    });
                }
            }
        });
        f.whenComplete((pipe, failure) -> { if (f.isCancelled()) cancel.run(); });
    }

    /** A session over a pipe input. */
    public static CompletableFuture<Started> external(java.util.function.Supplier<? extends SessionHost> loop, CoreConfig cfg,
                                                     PipeIo io, DriverHooks hooks) {
        return external(loop, cfg, io, hooks, null);
    }

    /**
     * A session over a pipe input: on the host of the input's own carrier when it offers one
     * ({@link NativePipe}), else on the one loop supplies.
     */
    public static CompletableFuture<Started> external(java.util.function.Supplier<? extends SessionHost> loop, CoreConfig cfg,
                                                     PipeIo io, DriverHooks hooks,
                                                     java.util.function.Function<SessionRuntime, Runnable> registration) {
        var early = io.writer() instanceof PlainQmuxResumption resumption ? resumption : null;
        var records = PipeIoAccess.get().records(io);
        if (early != null && (io.reader() == null || records != null)) {
            var invalid = new IllegalArgumentException("plain QMux resumption requires an untransformed bidirectional pipe");
            discard(io, invalid);
            return Futures.failed(invalid);
        }
        Transport carrier = early == null ? Transport.claim(io) : null;
        if (carrier == null) {
            var host = loop.get();
            if (early == null && io.reader() instanceof SocketInput socket) carrier = socket.claim(io, host);
            if (carrier == null) carrier = new ExternalTransport(host, io);
        }
        try {
            if (records != null) carrier = new SealedTransport(carrier, records, io.capabilities().exporter());
        } catch (IllegalArgumentException belowFloor) {
            carrier.reject(belowFloor); // The carrier owns io now: the caller must not close io again.
            return Futures.failed(belowFloor);
        }
        try {
            cfg = withExporter(cfg, carrier);
        } catch (IllegalArgumentException invalid) {
            // The carrier owns io now and was closed: the caller must not close io again.
            return Futures.failed(invalid);
        }
        return start(carrier.loop(), cfg, carrier, io.capabilities().applicationProtocol(), hooks, registration, null, early, new CompletableFuture<>());
    }
}
