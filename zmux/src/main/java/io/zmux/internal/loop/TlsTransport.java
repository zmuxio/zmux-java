package io.zmux.internal.loop;

import io.zmux.internal.memory.SharedMemory;
import io.zmux.ClockDomain;
import io.zmux.carrier.OutboundBatch;
import io.zmux.internal.core.CarrierInfo;
import io.zmux.internal.core.Framing;
import io.zmux.internal.platform.Alpn;
import io.zmux.internal.platform.Tls;
import io.zmux.internal.util.Futures;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BiConsumer;
import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;

/**
 * A TLS carrier: an {@link SSLEngine} over a non-blocking socket on the loop. The handshake
 * runs on the loop (delegated tasks on a pool, resumed on the loop); records are wrapped
 * from the batch's segments without flattening.
 */
final class TlsTransport extends NioTransport {
    /** Runs the engine's delegated tasks; the common pool is borrowed, never closed. */
    private static final java.util.concurrent.Executor DELEGATED_TASKS = ForkJoinPool.commonPool();

    /** A TLS carrier over a raw socket declares no low-water mark and reports no unsent count: the core limiter paces it. */
    private static final CarrierInfo INFO = new CarrierInfo(Framing.BYTES, true, false, false, false).withKind(io.zmux.CarrierKind.RAW);
    private static final ByteBuffer[] NONE = new ByteBuffer[0];

    private final SSLEngine engine;
    // TLS 1.2 allows 2 KiB of expansion over a 16 KiB fragment. TLS 1.3 has a smaller bound.
    private static final int WIRE_RECORD = 5 + (16 << 10) + (2 << 10);
    private static final int NET_IN = 2 * WIRE_RECORD;
    private static final int NET_OUT = 4 * WIRE_RECORD;
    static final int RECORD_WORKSPACE = NET_IN + NET_OUT;

    private final RecordWorkspace records;
    private ByteBuffer netIn;
    private ByteBuffer netOut;
    /** The write in flight: segments [srcFrom, srcEnd) of srcs still have bytes. */
    private ByteBuffer[] srcs = NONE;
    private int srcFrom, srcEnd;
    private BiConsumer<TlsTransport, Throwable> onHandshake;
    private boolean handshaking = true;
    private boolean tasksRunning;
    private TransportInfo info;
    private boolean shutAfterWrite;
    private boolean closeNotifyPending;
    private final java.util.concurrent.CompletableFuture<Void> released = new java.util.concurrent.CompletableFuture<>();
    @Override java.util.List<RecordWorkspace> tlsWorkspaces() { return java.util.List.of(records); }
    @Override public java.util.concurrent.CompletionStage<Void> whenClosed() { return Futures.minimal(released); }

    static TlsTransport create(EventLoop loop, SocketChannel channel, SSLEngine engine,
                               SharedMemory budget) {
        var records = new RecordWorkspace();
        if (budget != null) {
            Runnable release = records.acquire(budget);
            if (release == null) throw new SharedMemory.Unavailable();
            records.releaseOnClose(release);
        }
        try {
            // Socket reads land in direct memory without the JDK copying through a temporary buffer.
            return new TlsTransport(loop, channel, engine, records, ByteBuffer.allocateDirect(NET_IN),
                    ByteBuffer.allocateDirect(NET_OUT).flip());
        } catch (RuntimeException | Error failed) {
            records.closed.complete(null);
            throw failed;
        }
    }

    /** The ledger key and release signal survive selector and provider handoffs. */
    static final class RecordWorkspace {
        private final java.util.concurrent.CompletableFuture<Void> closed = new java.util.concurrent.CompletableFuture<>();

        SharedMemory.Carrier acquire(SharedMemory budget) { return budget.acquireCarrier(this, RECORD_WORKSPACE, 0); }

        void releaseOnClose(Runnable lease) { closed.whenComplete((v, error) -> lease.run()); }
    }

    private TlsTransport(EventLoop loop, SocketChannel ch, SSLEngine engine, RecordWorkspace records,
                         ByteBuffer netIn, ByteBuffer netOut) {
        super(loop, ch);
        this.engine = engine;
        this.records = records;
        this.netIn = netIn;
        this.netOut = netOut;
        this.reader = new ChannelReader(loop.pool);
    }

    /** Runs the handshake of engine over ch on loop; done receives the carrier or the failure, on the loop. */
    static Runnable handshake(EventLoop loop, SocketChannel ch, SSLEngine engine, ClockDomain clock, long timeout, boolean secure,
                              SharedMemory budget, BiConsumer<TlsTransport, Throwable> done) {
         TlsTransport transport;
        try {
            transport = create(loop, ch, engine, budget);
        } catch (SharedMemory.Unavailable exhausted) {
            try { ch.close(); }
            catch (IOException failed) { exhausted.addSuppressed(failed); }
            if (!loop.tryExecute(() -> done.accept(null, exhausted))) done.accept(null, exhausted);
            return () -> {};
        }
        return transport.handshake(clock, timeout, secure, done);
    }

    Runnable handshake(ClockDomain clock, long timeout, boolean secure, BiConsumer<TlsTransport, Throwable> done) {
        declaredSecure = secure;
        onHandshake = done;
        if (!nio.tryExecute(() -> {
            try {
                nio.onShutdown(handshakeShutdown);
                handshakeTimer.arm(nio, clock, io.zmux.internal.core.Time.add(clock.now(), timeout));
                ch.configureBlocking(false);
                key = nio.register(ch, true, this);
                engine.beginHandshake();
                step();
            } catch (IOException | RuntimeException e) {
                handshakeFailed(e);
            }
        })) {
            CarrierSetup.connectionLost(this, null); done.accept(null, new IOException("event loop closed"));
        }
        return () -> nio.tryExecute(() -> {
            if (handshaking && !closed) handshakeFailed(new java.io.InterruptedIOException("TLS handshake cancelled"));
        });
    }

    private final Runnable handshakeShutdown = () -> {
        if (handshaking && !closed) handshakeFailed(new IOException("event loop closed"));
    };

    @Override
    public boolean resumesAfterPeekTimeout() { return true; }

    @Override public Object carrierIdentity() { return ch; }

    @Override
    public TransportInfo info() {
        if (info == null) info = new TransportInfo(INFO, applicationProtocol(), null, 0, 0);
        return info;
    }

    /** The negotiated application protocol, or "" when none. */
    String applicationProtocol() {
        return Alpn.negotiated(engine);
    }

    SSLEngine engine() {
        return engine;
    }

    /**
     * The server name (SNI) of the handshake: on a server, the host name the client requested;
     * on a client, the one it sent. "" when none.
     */
    String serverName() {
        java.util.List<javax.net.ssl.SNIServerName> names;
        if (engine.getUseClientMode()) names = engine.getSSLParameters().getServerNames();
        else if (engine.getSession() instanceof ExtendedSSLSession session) names = session.getRequestedServerNames();
        else names = null;
        if (names != null) for (var name : names) if (name instanceof javax.net.ssl.SNIHostName host) return host.getAsciiName();
        return "";
    }

    @Override
    public boolean exporterPresent() { return Tls.exporter(); }

    @Override
    public boolean isSecure() {
        // The host's word for the path; the version is judged here.
        if (!declaredSecure || handshaking) return false;
        // SSLEngine does not expose TLS 1.2 resumption, which cannot satisfy Bound.
        return "TLSv1.3".equals(engine.getSession().getProtocol());
    }

    String handshakeProtocol() {
        assert !handshaking : "TLS protocol requires a completed handshake";
        return engine.getSession().getProtocol();
    }

    @Override
    public javax.net.ssl.SSLSession tlsSession() {
        return handshaking ? null : engine.getSession();
    }

    /** Whether the host declared the Bound contract for this connection. */
    private boolean declaredSecure;

    @Override
    public byte[] export(String label, byte[] context, int length) {
        return Tls.export(engine, label, context, length);
    }

    @Override
    protected boolean accepting() {
        return started() && !inEnded && !closed && !paused;
    }

    @Override
    protected void begin() {
        try {
            if (key != null) key.interestOps(inEnded || paused ? 0 : SelectionKey.OP_READ);
            else key = nio.register(ch, !inEnded && !paused, this);
        } catch (IOException | java.nio.channels.CancelledKeyException e) {
            failed(e);
            return;
        }
        if (!redeliverBuffered()) return;
        processInput();
    }

    @Override
    Transport movePhysical(CarrierSetup.Bound.Permit permit, SessionHost host) {
        java.util.Objects.requireNonNull(permit);
        if (closed || handshaking) {
            CarrierSetup.connectionLost(this, null);
            return null;
        }
        if (!(host instanceof EventLoop to)) return bridge(host);
        closed = true;
        TlsTransport n = new TlsTransport(to, ch, engine, records, netIn, netOut);
        netIn = netOut = null;
        n.key = handOver(key, nio, to, n);
        n.handshaking = false;
        moveInputTo(n);
        released.complete(null); // This view returned its selector and input to the new owner.
        return n;
    }

    // ---- handshake ----

    private void step() throws IOException {
        while (handshaking) {
            SSLEngineResult.HandshakeStatus hs = engine.getHandshakeStatus();
            switch (hs) {
                case NEED_WRAP -> {
                    if (!flushNet()) return;
                    wrapInto(NONE, 0, 0);
                }
                case NEED_UNWRAP -> {
                    if (!flushNet()) return;
                    if (!unwrapOnce()) return;
                }
                case NEED_TASK -> {
                    // Readiness keeps calling step() while the tasks run; they report back on their own.
                    if (tasksRunning) return;
                    tasksRunning = true;
                    Runnable task = engine.getDelegatedTask();
                    DELEGATED_TASKS.execute(() -> {
                        RuntimeException failure = null;
                        try {
                            for (Runnable t = task; t != null; t = engine.getDelegatedTask()) t.run();
                        } catch (RuntimeException e) { failure = e; }
                        RuntimeException taskFailure = failure;
                        loop.tryExecute(() -> {
                            tasksRunning = false;
                            // The handshake may have timed out, been cancelled or failed meanwhile.
                            if (closed || !handshaking) return;
                            if (taskFailure != null) { handshakeFailed(taskFailure); return; }
                            try {
                                step();
                            } catch (IOException | RuntimeException e) {
                                handshakeFailed(e);
                            }
                        });
                    });
                    return;
                }
                case FINISHED, NOT_HANDSHAKING -> {
                    if (!flushNet()) return;
                    handshaking = false;
                    loop.removeShutdownHook(handshakeShutdown);
                    handshakeTimer.cancelTimer();
                    BiConsumer<TlsTransport, Throwable> d = onHandshake;
                    onHandshake = null;
                    d.accept(this, null);
                    return;
                }
                // NEED_UNWRAP_AGAIN, of DTLS only: a TLS engine never reports it.
                default -> throw new SSLException("unexpected TLS handshake status " + hs);
            }
        }
    }

    private final SessionHost.DomainTimer handshakeTimer = new SessionHost.DomainTimer() {
        @Override
        public void fire(long now) {
            if (handshaking) handshakeFailed(new java.net.SocketTimeoutException("TLS handshake timed out"));
        }
    };

    private void handshakeFailed(Throwable e) {
        handshaking = false;
        loop.removeShutdownHook(handshakeShutdown);
        handshakeTimer.cancelTimer();
        BiConsumer<TlsTransport, Throwable> d = onHandshake;
        onHandshake = null;
        CarrierSetup.connectionLost(this, e);
        if (d != null) d.accept(null, e);
    }

    /** One unwrap for the handshake; false when more network bytes are needed. */
    private boolean unwrapOnce() throws IOException {
        netIn.flip();
        ByteBuffer dst = reader.room();
        SSLEngineResult r = engine.unwrap(netIn, dst);
        netIn.compact();
        reader.lim = dst.position();
        return switch (r.getStatus()) {
            case BUFFER_UNDERFLOW -> {
                if (!netIn.hasRemaining()) throw new SSLException("TLS record exceeds the input workspace");
                int n = ch.read(netIn);
                if (n < 0) throw new IOException("connection closed during the TLS handshake");
                yield n > 0;
            }
            case CLOSED -> throw new IOException("TLS closed during the handshake");
            default -> true;
        };
    }

    // ---- I/O ----

    @Override
    public void ready(SelectionKey k) {
        try {
            if (handshaking) {
                if (k.isValid() && k.isWritable() && flushNet() && (k.interestOps() & SelectionKey.OP_WRITE) != 0) {
                    k.interestOps(k.interestOps() & ~SelectionKey.OP_WRITE);
                }
                if (k.isValid() && k.isReadable()) {
                    if (ch.read(netIn) < 0) throw new IOException("connection closed during the TLS handshake");
                }
                step();
                return;
            }
            if (k.isValid() && k.isWritable()) continueWrite();
            if (k.isValid() && k.isReadable()) readSome();
        } catch (IOException | RuntimeException e) {
            if (handshaking) handshakeFailed(e);
            else failed(e);
        }
    }

    @Override
    public void failed(Throwable t) {
        if (handshaking) {
            handshakeFailed(t);
            return;
        }
        if (closed || !started()) return;
        // A failure of the endpoint, not of the carrier: a session closes with INTERNAL_ERROR.
        if (internalFailure(t)) return;
        discardInputOnFailure();
        if (writing()) {
            clearSrcs();
            writeDone(confirmed, t);
        }
    }

    /** {@link SocketTransport#readPending}: reads and unwraps until the socket is empty, bounded by its receive buffer. */
    @Override
    public void readPending(boolean late) {
        if (inEnded || closed || paused || !started() || !(readCapped || late)) return;
        readCapped = false;
        try {
            if (receiveBuffer == 0) receiveBuffer = Math.max(1, ch.getOption(java.net.StandardSocketOptions.SO_RCVBUF));
            long bound = receiveBuffer;
            for (long taken = 0; taken < bound && !inEnded && !closed && !paused; ) {
                if (!netIn.hasRemaining()) return;
                int n = ch.read(netIn);
                if (n < 0) {
                    processInput();
                    if (!closed) endInput(false);
                    return;
                }
                if (n == 0) return;
                taken += n;
                processInput();
            }
        } catch (IOException e) {
            failed(e);
        }
    }

    /** The last readiness ended its reads before the socket ran empty: it may hold more. */
    private boolean readCapped;
    /** The socket's receive buffer size, read once; 0 until then. */
    private long receiveBuffer;

    private void readSome() throws IOException {
        readCapped = false;
        for (int i = 0; i < 4 && !inEnded && !closed && !paused; i++) {
            if (!netIn.hasRemaining()) throw new SSLException("TLS record exceeds the input workspace");
            int n = ch.read(netIn);
            readCapped = n > 0;
            if (n < 0) {
                processInput();
                if (!closed) endInput(false);
                return;
            }
            if (n == 0) break;
            processInput();
        }
        if (!inEnded && !reader.hasPartial()) reader.release();
    }

    @Override
    boolean resumeBufferedInput() {
        if (!feed() || paused || inEnded) return false;
        // Unwrap any buffered ciphertext before reporting a pending end.
        processInput();
        return true;
    }

    @Override
    boolean hasBufferedInput() {
        return super.hasBufferedInput() || (netIn != null && netIn.position() > 0);
    }

    @Override
    public void redeliver() {
        if (started() && !inEnded && !closed) feed();
    }

    /** Unwraps what netIn holds and feeds complete records to the core. */
    private void processInput() {
        if (!started() || inEnded || closed) return;
        try {
            while (!paused) {
                netIn.flip();
                if (!netIn.hasRemaining()) {
                    netIn.compact();
                    break;
                }
                int minimum = engine.getSession().getApplicationBufferSize();
                ByteBuffer dst = inputRoom(false, minimum);
                if (dst.remaining() < minimum) {
                    netIn.compact();
                    if (!feed()) return;
                    dst = inputRoom(false, minimum);
                    netIn.flip();
                }
                SSLEngineResult r = engine.unwrap(netIn, dst);
                netIn.compact();
                reader.lim = dst.position();
                if (r.getStatus() == SSLEngineResult.Status.CLOSED) {
                    netIn.clear(); // Nothing after close_notify is read.
                    if (!feed()) return;
                    endInput(true);
                    return;
                }
                if (r.getStatus() != SSLEngineResult.Status.OK || r.bytesConsumed() == 0) break;
            }
        } catch (SSLException e) {
            // The records unwrapped before the bad one still reach the core (a CONNECTION_CLOSE among
            // them decides how the session ends); the ciphertext after it is worthless.
            netIn.clear();
            if (!feed()) return;
            endInput(false);
            return;
        }
        feed();
    }

    /** Delivers the plaintext read so far; false when the carrier left its owner. */
    private boolean feed() {
        return !closed && (inEnded || redeliver(reader));
    }

    private int confirmed, wrapped;

    @Override
    protected void send(OutboundBatch b) {
        confirmed = wrapped = 0;
        if (key == null || closed) {
            writeDone(new IOException("carrier closed"));
            return;
        }
        srcs = b.segments(srcs == NONE ? null : srcs);
        srcFrom = 0;
        srcEnd = b.segmentCount();
        continueWrite();
    }

    private void continueWrite() {
        try {
            while (true) {
                if (!flushNet()) {
                    writeProgress(confirmed);
                    return;
                }
                confirmed = wrapped;
                while (srcFrom < srcEnd && !srcs[srcFrom].hasRemaining()) srcFrom++;
                if (srcFrom == srcEnd && !closeNotifyPending) break;
                if (closeNotifyPending && srcFrom == srcEnd) {
                    wrapInto(NONE, 0, 0);
                    if (engine.isOutboundDone()) {
                        closeNotifyPending = false;
                        if (!flushNet()) return;
                        shutSocket();
                        outputShutDone(); // close_notify went to the socket, then FIN
                    }
                    continue;
                }
                wrapInto(srcs, srcFrom, srcEnd - srcFrom);
            }
        } catch (IOException e) {
            clearSrcs();
            if (writing()) writeDone(confirmed, e);
            return;
        }
        if (writing()) {
            clearSrcs();
            writeDone(null);
            if (shutAfterWrite) shutdownOutput();
        }
    }

    private void clearSrcs() {
        java.util.Arrays.fill(srcs, 0, srcEnd, null);
        srcFrom = srcEnd = 0;
    }

    /** Wraps in[off, off + len) into netOut (which flushNet emptied). */
    private void wrapInto(ByteBuffer[] in, int off, int len) throws SSLException {
        netOut.compact();
        SSLEngineResult r;
        try {
            r = engine.wrap(in, off, len, netOut);
        } finally {
            netOut.flip();
        }
        if (writing()) wrapped += r.bytesConsumed();
        // A closed engine takes nothing more: fail the write instead of wrapping again.
        if (r.bytesConsumed() == 0 && r.bytesProduced() == 0 && len > 0) {
            throw new SSLException("TLS output closed (" + r.getStatus() + ")");
        }
    }

    /** Writes netOut; false (and OP_WRITE) when the socket did not take all of it. */
    private boolean flushNet() throws IOException {
        if (!netOut.hasRemaining()) return true;
        ch.write(netOut);
        if (netOut.hasRemaining()) {
            if ((key.interestOps() & SelectionKey.OP_WRITE) == 0) {
                key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                writableChanged(false);
            }
            return false;
        }
        if ((key.interestOps() & SelectionKey.OP_WRITE) != 0) {
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
            writableChanged(true);
        }
        return true;
    }

    @Override
    public void shutdownOutput() {
        if (outputShut || closed) return;
        if (writing()) {
            shutAfterWrite = true;
            return;
        }
        outputShut = true;
        engine.closeOutbound();
        closeNotifyPending = true;
        continueWrite();
    }

    private void shutSocket() {
        try {
            ch.shutdownOutput();
        } catch (IOException ignored) {
            // The read side reports it.
        }
    }

    @Override
    void closePhysical(CarrierSetup.Bound.Permit permit, Throwable cause) {
        java.util.Objects.requireNonNull(permit);
        if (closed) return;
        closed = true;
        if (key != null) key.cancel();
        try {
            ch.close();
        } catch (IOException ignored) {
            // Closing anyway.
        }
        reader.release();
        clearSrcs();
        try {
            writeDone(confirmed, cause != null ? cause : new IOException("carrier closed"));
        } finally {
            netIn = netOut = null;
            records.closed.complete(null);
            released.complete(null);
            setup().transportClosed(this);
        }
    }
}
