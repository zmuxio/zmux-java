package io.zmux.helper;

import io.zmux.Chunk;
import io.zmux.DatagramSendOptions;
import io.zmux.DatagramDroppedException;
import io.zmux.internal.loop.PacketQueue;
import io.zmux.internal.core.Session.DatagramMode;
import io.zmux.DatagramTooLargeException;
import io.zmux.NotNegotiatedException;
import io.zmux.PacketErrorException;
import io.zmux.Preamble;
import io.zmux.StreamClosedException;
import io.zmux.StreamDatagram;
import io.zmux.ZmuxFuture;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.spi.Spi;
import io.zmux.internal.util.Futures;
import io.zmux.internal.core.Time;
import io.zmux.internal.wire.Capsule;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.VarInt;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A packet stream: a bidirectional stream that carries packets, each
 * a context ID and a payload, sent either as a datagram of the stream's flow or as a DATAGRAM
 * capsule in the stream's bytes. Both endpoints agree by their own convention (for example the
 * stream's preamble) that the stream is one; nothing on the wire announces it.
 *
 * <p>Packets are not ordered relative to each other: capsules arrive in order and reliably,
 * datagrams may be lost or overtake them. A packet is never fragmented. Received capsules of
 * other types are skipped. A capsule above {@link Options#maxPacket()} (plus its context ID), or
 * the stream ending inside a capsule, fails the stream: it is stopped and reset with
 * {@link #PACKET_ERROR} and {@link #receivePacket()} throws {@link PacketErrorException}.
 *
 * <p>The wrapped stream belongs to the packet stream: do not read, write or close it directly.
 * Received packets are read by background virtual threads, started at the first receive, into a
 * small queue; a slow receiver back-pressures the sender's capsules through flow control, and
 * datagrams then wait in, or are dropped from, the session's queues. {@link #close()} or
 * {@link #abort(long)} a packet stream to end those threads.
 *
 * <p>Thread-safe: sends and receives may run concurrently. Every capsule, from {@link #sendPacket} and
 * {@link #trySendPacket} alike, enters the stream's one capsule queue in the session core and is
 * committed whole, in queue order.
 *
 * <p>Use a context ID to distinguish application packet types. A sender can select reliable
 * capsules or prefer datagrams with fallback. Keep borrowed packet data unchanged until
 * asynchronous send completion. A splice can relay packets in either form using the
 * outbound peer's flow and datagram limits.
 */
public final class PacketStream implements AutoCloseable {
    /** ZMUX_PACKET_ERROR: the bytes of a packet stream were malformed. */
    public static final long PACKET_ERROR = TransportError.PACKET_ERROR;
    /** The default {@link Options#maxPacket()}: 65535 payload bytes. */
    public static final int DEFAULT_MAX_PACKET = Capsule.DEFAULT_MAX_DATAGRAM_PAYLOAD;

    /** How a packet is sent. */
    public enum SendPolicy {
        /**
         * As a datagram while the stream's datagrams are negotiated, evaluated at each send. A
         * packet becomes a capsule only when the stream has no datagrams or the packet exceeds
         * the peer's negotiated structural limit. One that exceeds only the current path or
         * record limit (a TLS record, for example) fails with {@link DatagramTooLargeException}
         * and counts in {@link Stats#droppedTooLarge()}; a datagram the limiter refuses, or one
         * that expires, is dropped, never sent as a capsule instead.
         */
        PREFER_DATAGRAM,
        /** Always as a capsule: ordered and reliable. */
        STREAM_ONLY,
        /** Always as a datagram: a packet that does not fit fails with {@link DatagramTooLargeException}. */
        DATAGRAM_ONLY
    }

    /** The form {@link #trySendPacket} gave a packet. */
    public enum PacketForm {
        /** Admitted as a datagram. */
        DATAGRAM,
        /** Committed whole to the stream's send buffer as a capsule. */
        CAPSULE,
        /**
         * Queued as a capsule in the stream's capsule queue, to be committed in order; a later
         * drop (queue overflow, deadline, flow closed) is counted in {@link #stats()}, never reported.
         */
        CAPSULE_QUEUED
    }

    /**
     * Packet stream policy.
     *
     * @param policy how packets are sent
     * @param maxPacket the largest payload (context ID excluded) sent or accepted in a capsule;
     *     a larger received capsule is a packet error
     */
    public record Options(SendPolicy policy, int maxPacket) {
        public Options {
            Objects.requireNonNull(policy);
            if (maxPacket < 0 || maxPacket > Integer.MAX_VALUE - Capsule.MAX_DATAGRAM_HEADER) throw new IllegalArgumentException("maxPacket out of range");
        }

        /** {@link SendPolicy#PREFER_DATAGRAM} and {@link #DEFAULT_MAX_PACKET}. */
        public static Options defaults() { return new Options(SendPolicy.PREFER_DATAGRAM, DEFAULT_MAX_PACKET); }
    }

    /**
     * Counters of one packet stream. The send-side counters are the session core's, per stream.
     *
     * @param sentAsDatagrams packets admitted as datagrams
     * @param sentAsCapsules packets committed to the stream as capsules, counted once at commit
     * @param droppedTooLarge packets of any policy that did not fit
     * @param droppedLimited datagrams the session's datagram limiter refused
     * @param receivedAsDatagrams packets received as datagrams
     * @param receivedAsCapsules packets received as capsules
     * @param capsulesSkipped received capsules of other types
     * @param dropped every packet dropped locally before it was sent, whatever the cause
     * @param queuedCapsules capsules that waited in the capsule queue rather than being committed at once
     * @param droppedOverflow packets of either form dropped, oldest first, to make room in the stream's budget
     * @param droppedDeadline packets of either form dropped at their deadline
     * @param droppedClosed queued capsules dropped as the stream or session ended (flow_closed)
     * @param pendingCapsuleBytes gauge: payload of queued capsules and of committed capsules not yet written
     */
    public record Stats(long sentAsDatagrams, long sentAsCapsules, long droppedTooLarge, long droppedLimited,
                        long receivedAsDatagrams, long receivedAsCapsules, long capsulesSkipped, long dropped,
                        long queuedCapsules, long droppedOverflow, long droppedDeadline, long droppedClosed,
                        long pendingCapsuleBytes) {
    }

    private static final int QUEUE = 64;
    private static final int READ = 64 << 10;
    private static final Object END = new Object();

    private final PacketQueue pending = new PacketQueue();
    private final ZmuxStream stream;
    private final SendPolicy policy;
    private final int maxPacket;
    private final AtomicLong receivedDatagrams = new AtomicLong(), receivedCapsules = new AtomicLong(), skipped = new AtomicLong();

    // Receiving: guarded by lock.
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition readable = lock.newCondition(), writable = lock.newCondition();
    private final ArrayDeque<StreamDatagram> queue = new ArrayDeque<>();
    private final ArrayDeque<CompletableFuture<StreamDatagram>> receivers = new ArrayDeque<>();
    /** {@link #END}, or the IOException the capsules ended with; null while they run. */
    private Object terminal;
    /** The datagram reader has taken every datagram that arrived before the capsules ended (or stopped for good); the end is reported only after it. */
    private boolean datagramsDone;
    private boolean closed, started;
    /** {@link #finishAsync} was called: no packet is sent after it. */
    private boolean finishing;
    private Thread capsuleReader, datagramReader;

    private PacketStream(ZmuxStream stream, Options options) {
        this.stream = Objects.requireNonNull(stream);
        this.policy = options.policy();
        this.maxPacket = options.maxPacket();
    }

    /** Wraps an open bidirectional stream, opened or accepted, with {@link Options#defaults()}. */
    public static PacketStream wrap(ZmuxStream stream) { return wrap(stream, Options.defaults()); }

    /** Wraps an open bidirectional stream, opened or accepted. */
    public static PacketStream wrap(ZmuxStream stream, Options options) { return new PacketStream(stream, Objects.requireNonNull(options)); }

    /** Opens a packet stream with an empty preamble and the default packet policy. */
    public static PacketStream open(ZmuxSession session) throws IOException {
        return open(session, Preamble.EMPTY, Options.defaults());
    }

    /**
     * Opens a stream of session with preamble as a packet stream, and opens it at the peer at
     * once ({@link ZmuxStream#flush()}): its first packet may be a datagram, which needs the
     * stream to exist there.
     */
    public static PacketStream open(ZmuxSession session, Preamble preamble, Options options) throws IOException {
        Objects.requireNonNull(options);
        ZmuxStream stream = session.openBi(preamble);
        try {
            stream.flush();
        } catch (IOException | RuntimeException error) {
            stream.close();
            throw error;
        }
        return new PacketStream(stream, options);
    }

    // ---- sending ----

    /**
     * Sends the payload's remaining bytes as one packet with context, by the send policy, and
     * consumes them. A capsule enters the stream's capsule queue, shared with {@link #trySendPacket},
     * and the call waits until the capsule is committed whole to the stream (bounded by the
     * stream's write timeout); a datagram never waits. A local drop throws
     * {@link DatagramDroppedException}. A timeout or interruption before the commit removes the
     * capsule: it is never sent, so the caller may retry it without a duplicate, and the stream
     * stays usable. Once committed the packet is sent as stream bytes.
     *
     * @throws IllegalArgumentException a payload above {@link Options#maxPacket()} or a context above 2<sup>62</sup>-1
     * @throws DatagramTooLargeException the packet does not fit as a datagram (see {@link SendPolicy})
     * @throws NotNegotiatedException {@link SendPolicy#DATAGRAM_ONLY} without datagrams
     */
    public void sendPacket(long context, ByteBuffer payload, DatagramSendOptions options) throws IOException {
        sendUntil(context, payload, options, Spi.sendDeadline(stream));
    }

    /** Sends a packet with inherited options. */
    public void sendPacket(long context, ByteBuffer payload) throws IOException {
        sendPacket(context, payload, DatagramSendOptions.INHERIT);
    }

    /** The stream write timeout and the operation bound both apply. */
    public void sendPacket(long context, ByteBuffer payload, DatagramSendOptions options, Duration timeout) throws IOException {
        sendUntil(context, payload, options, Math.min(Spi.sendDeadline(stream), Time.deadline(timeout)));
    }

    private void sendUntil(long context, ByteBuffer payload, DatagramSendOptions options, long deadline) throws IOException {
        checkSend(context, payload);
        Spi.checkBlocking(stream);
        await(Spi.sendPacket(stream, maxPacket, context, payload, options, datagramMode()), deadline);
        payload.position(payload.limit());
    }

    /** {@link #trySendPacket(long, ByteBuffer, DatagramSendOptions)} with inherited options. */
    public PacketForm trySendPacket(long context, ByteBuffer payload) throws IOException {
        return trySendPacket(context, payload, DatagramSendOptions.INHERIT);
    }

    /**
     * Sends the payload's remaining bytes as one packet without waiting for stream window, a
     * deadline or other writers, and consumes them. A capsule that cannot be committed now is
     * queued behind the stream's earlier packets: when the stream's budget
     * ({@link io.zmux.DatagramConfig#streamReceiveBytes()} and {@link io.zmux.DatagramConfig#streamQueue()},
     * shared with its queued datagrams) is full, the oldest queued packets are dropped first,
     * never the bytes already handed to the stream. Never throws {@link InterruptedIOException}.
     *
     * @return the form the packet took
     * @throws DatagramDroppedException a synchronous local drop (limiter, deadline)
     * @throws DatagramTooLargeException the packet does not fit as a datagram (see {@link SendPolicy})
     */
    public PacketForm trySendPacket(long context, ByteBuffer payload, DatagramSendOptions options) throws IOException {
        checkSend(context, payload);
        var entry = Spi.access().trySendPacket(stream, pending, maxPacket, context, payload, options, datagramMode());
        payload.position(payload.limit());
        if (entry != null) return entry.committed() ? PacketForm.CAPSULE : PacketForm.CAPSULE_QUEUED;
        return PacketForm.DATAGRAM;
    }

    /** Submits a packet with inherited options. */
    public ZmuxFuture<Void> sendPacketAsync(long context, ByteBuffer payload) {
        return sendPacketAsync(context, payload, DatagramSendOptions.INHERIT);
    }

    /**
     * Asynchronously submits a packet with local-hop datagram options; it completes as
     * {@link #sendPacket(long, ByteBuffer, DatagramSendOptions)} returns. Cancelling it before the
     * capsule is committed removes the capsule, which is then never sent. Keep the payload unchanged until completion.
     */
    public ZmuxFuture<Void> sendPacketAsync(long context, ByteBuffer payload, DatagramSendOptions options) {
        try {
            checkSend(context, payload);
        } catch (IOException | RuntimeException error) {
            return Spi.future(Futures.failed(error), null);
        }
        var sent = Spi.sendPacket(stream, maxPacket, context, payload, options, datagramMode());
        return Spi.future(sent.thenApply(ignored -> {
            payload.position(payload.limit());
            return null;
        }), () -> sent.cancel(true));
    }

    private DatagramMode datagramMode() {
        return switch (policy) {
            case DATAGRAM_ONLY -> DatagramMode.DATAGRAM_ONLY;
            case PREFER_DATAGRAM -> DatagramMode.DATAGRAM_OR_CAPSULE;
            case STREAM_ONLY -> DatagramMode.CAPSULE_ONLY;
        };
    }

    private void checkSend(long context, ByteBuffer payload) throws IOException {
        Objects.requireNonNull(payload);
        if (context < 0 || context > VarInt.MAX) throw new IllegalArgumentException("context out of range");
        if (payload.remaining() > maxPacket) throw new IllegalArgumentException("packet above maxPacket (" + maxPacket + ")");
        lock.lock();
        try {
            if (closed) throw new StreamClosedException(-1, "packet stream closed");
            if (finishing) throw new StreamClosedException(-1, "packet stream finished");
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits for a submission until deadline (System.nanoTime based); on interruption or timeout
     * withdraws it when it was not committed yet, else takes the outcome it already has.
     */
    private static Object await(ZmuxFuture<Object> sent, long deadline) throws IOException {
        try {
            if (deadline == Long.MAX_VALUE) return sent.get();
            return sent.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (sent.cancel(true)) throw new InterruptedIOException("interrupted before the packet was committed");
            return join(sent);
        } catch (TimeoutException late) {
            if (sent.cancel(true)) throw new SocketTimeoutException("packet send timed out before it was committed");
            return join(sent);
        } catch (ExecutionException failed) {
            throw rethrow(failed.getCause());
        }
    }

    /** The outcome, waiting uninterruptibly: it was decided already or is decided without waiting for the stream. */
    private static Object join(ZmuxFuture<Object> sent) throws IOException {
        try {
            return sent.join();
        } catch (CompletionException failed) {
            throw rethrow(failed.getCause());
        }
    }

    private static IOException rethrow(Throwable cause) {
        if (cause instanceof IOException io) return io;
        if (cause instanceof RuntimeException runtime) throw runtime;
        if (cause instanceof Error error) throw error;
        return new IOException(cause);
    }

    // ---- receiving ----

    /** Waits for the next packet; null once the peer finished the stream at a capsule boundary. */
    public StreamDatagram receivePacket() throws IOException { return receivePacket(Long.MAX_VALUE); }

    /** Waits at most timeout for the next packet; {@link SocketTimeoutException} after it, the stream staying usable. */
    public StreamDatagram receivePacket(Duration timeout) throws IOException {
        return receivePacket(Time.nanos(timeout));
    }

    /** Waits at most nanos; Long.MAX_VALUE: no bound. */
    private StreamDatagram receivePacket(long nanos) throws IOException {
        lock.lock();
        try {
            start();
            while (true) {
                if (closed) throw new StreamClosedException(-1, "packet stream closed");
                StreamDatagram next = queue.poll();
                if (next != null) { writable.signal(); return next; }
                Object end = terminal;
                if (end == END && datagramsDone) return null;
                if (end != null && end != END) throw (IOException) end;
                if (nanos == Long.MAX_VALUE) readable.await();
                else if (nanos <= 0) throw new SocketTimeoutException("packet receive timed out");
                else nanos = readable.awaitNanos(nanos);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted while receiving a packet");
        } finally {
            lock.unlock();
        }
    }

    /** {@link #receivePacket()} without blocking; cancelling the future leaves the stream usable. */
    public ZmuxFuture<StreamDatagram> receivePacketAsync() {
        var waiter = new CompletableFuture<StreamDatagram>();
        lock.lock();
        try {
            start();
            StreamDatagram next = closed ? null : queue.poll();
            if (closed) waiter.completeExceptionally(new StreamClosedException(-1, "packet stream closed"));
            else if (next != null) { writable.signal(); waiter.complete(next); }
            else if (terminal == END) { if (datagramsDone) waiter.complete(null); else receivers.add(waiter); }
            else if (terminal != null) waiter.completeExceptionally((IOException) terminal);
            else receivers.add(waiter);
        } finally {
            lock.unlock();
        }
        return Spi.future(waiter, () -> {
            lock.lock();
            try { receivers.removeIf(w -> w == waiter); } finally { lock.unlock(); }
        });
    }

    /** Starts the readers; holds lock. */
    private void start() {
        if (started || closed) return;
        started = true;
        capsuleReader = ZmuxThreads.start("zmux-packets", this::readCapsules);
        datagramReader = ZmuxThreads.start("zmux-packet-datagrams", this::readDatagrams);
    }

    /** Queues a packet, waiting for room; false once the packet stream is closed. */
    private boolean deliver(StreamDatagram packet) throws InterruptedException {
        CompletableFuture<StreamDatagram> waiter;
        lock.lock();
        try {
            while (true) {
                if (closed) return false;
                waiter = receivers.poll();
                if (waiter != null) break;
                if (queue.size() < QUEUE) { queue.add(packet); readable.signal(); return true; }
                writable.await();
            }
        } finally {
            lock.unlock();
        }
        waiter.complete(packet);
        return true;
    }

    /** Ends the capsules with outcome ({@link #END} or an IOException) and stops the datagram reader. */
    private void end(Object outcome) {
        var waiting = new ArrayDeque<CompletableFuture<StreamDatagram>>();
        Thread datagrams;
        lock.lock();
        try {
            if (terminal != null || closed) return;
            terminal = outcome;
            readable.signalAll();
            // At the end, the datagram reader still hands over the datagrams that arrived before it and then reports it.
            if (outcome != END && queue.isEmpty()) { waiting.addAll(receivers); receivers.clear(); }
            datagrams = datagramReader;
        } finally {
            lock.unlock();
        }
        if (datagrams != null) datagrams.interrupt();
        for (var w : waiting) {
            w.completeExceptionally((IOException) outcome); // waiting is only filled for a failure
        }
    }

    private void readDatagrams() {
        StreamDatagram held = null;
        try {
            while (true) {
                held = stream.receiveDatagram();
                receivedDatagrams.incrementAndGet();
                StreamDatagram d = held;
                if (!deliver(d)) return;
                held = null;
            }
        } catch (IOException | InterruptedException error) {
            // The capsules decide how the packet stream ends.
        }
        // An interrupt that stopped the reader is held off while the arrived datagrams drain, and restored after.
        boolean interrupted = Thread.interrupted();
        try {
            if (held != null) offer(held);
            boolean ended;
            lock.lock();
            try { ended = terminal == END && !closed; } finally { lock.unlock(); }
            // The stream ended at a capsule boundary: datagrams that arrived before the end are still packets.
            if (ended) {
                while (true) {
                    StreamDatagram d;
                    try { d = stream.receiveDatagram(Duration.ZERO); } catch (IOException none) { break; }
                    receivedDatagrams.incrementAndGet();
                    offer(d);
                }
            }
        } finally {
            datagramsDone();
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /** Queues a packet past the queue bound (the session's own queue bounds how many there are) or gives it to a waiting receiver. */
    private void offer(StreamDatagram packet) {
        CompletableFuture<StreamDatagram> waiter;
        lock.lock();
        try {
            if (closed) return;
            waiter = receivers.poll();
            if (waiter == null) { queue.add(packet); readable.signal(); return; }
        } finally {
            lock.unlock();
        }
        waiter.complete(packet);
    }

    /** The datagram reader is finished: a pending end is reported now. */
    private void datagramsDone() {
        var waiting = new ArrayDeque<CompletableFuture<StreamDatagram>>();
        lock.lock();
        try {
            datagramsDone = true;
            readable.signalAll();
            if (terminal == END && queue.isEmpty()) { waiting.addAll(receivers); receivers.clear(); }
        } finally {
            lock.unlock();
        }
        for (var w : waiting) w.complete(null);
    }

    private void readCapsules() {
        var cursor = new Capsule.Cursor(maxPacket, Math.min(maxPacket + 8, Capsule.MAX_OPAQUE_VALUE), false);
        byte[] payload = null;
        try {
            while (true) {
                Chunk chunk = stream.readChunk(READ);
                if (chunk == null) {
                    if (!cursor.atBoundary()) { malformed("stream ended inside a capsule"); return; }
                    end(END);
                    return;
                }
                var owned = io.zmux.internal.loop.ChunkAccess.take(chunk);
                try {
                    ByteBuffer bytes = owned.data();
                    while (bytes.hasRemaining()) {
                        if (!cursor.headerReady()) {
                            if (!cursor.readHeader(bytes)) { malformed("invalid capsule header or length"); return; }
                            if (!cursor.headerReady()) continue;
                            if (cursor.type() == Capsule.DATAGRAM) payload = new byte[cursor.remaining()];
                            else skipped.incrementAndGet();
                        }
                        int n = Math.min(cursor.remaining(), bytes.remaining());
                        if (payload != null) bytes.get(payload, payload.length - cursor.remaining(), n);
                        else bytes.position(bytes.position() + n);
                        cursor.readValue(n);
                        if (cursor.remaining() == 0) {
                            long context = cursor.context();
                            cursor.clear();
                            if (payload != null && !packet(context, payload)) return;
                            payload = null;
                        }
                    }
                } finally {
                    owned.buf().unref();
                }
            }
        } catch (InterruptedException interrupted) {
            // Closed.
        } catch (IOException error) {
            end(error);
        }
    }

    private boolean packet(long context, byte[] payload) throws InterruptedException {
        receivedCapsules.incrementAndGet();
        return deliver(new StreamDatagram(context, payload));
    }

    private void malformed(String why) {
        stream.stop(PACKET_ERROR);
        stream.reset(PACKET_ERROR);
        long id;
        try { id = stream.pinId(); } catch (IOException e) { id = -1; }
        end(new PacketErrorException(id, why));
    }

    // ---- both ----

    /** This packet stream's counters. */
    public Stats stats() {
        var c = Spi.packetCounters(stream);
        long dropped = c.droppedTooLarge() + c.droppedLimited() + c.droppedOverflow() + c.droppedDeadline()
                + c.droppedClosed() + c.droppedOther();
        return new Stats(c.sentDatagrams(), c.sentCapsules(), c.droppedTooLarge(), c.droppedLimited(),
                receivedDatagrams.get(), receivedCapsules.get(), skipped.get(), dropped, c.queuedCapsules(),
                c.droppedOverflow(), c.droppedDeadline(), c.droppedClosed(), c.pendingCapsuleBytes());
    }

    /**
     * Half-close: finishes the sending part (FIN) after the capsules already sent or queued, and
     * completes once the FIN is written. Packets can still be received until the peer finishes;
     * {@link #close()} then releases the stream.
     */
    public ZmuxFuture<Void> finishAsync() {
        lock.lock();
        try { finishing = true; } finally { lock.unlock(); }
        var finished = Spi.finishPackets(stream).thenCompose(ignored -> stream.finishAsync());
        return Spi.future(finished, null);
    }

    /**
     * Graceful: finishes the stream after the capsules already sent or queued and releases it;
     * returns without waiting. Received packets not yet taken are discarded and a receiving part
     * not read to its end is stopped with code 0. Idempotent.
     */
    @Override public void close() {
        if (!shut()) return;
        Spi.finishPackets(stream)
                .thenCompose(ignored -> stream.finishAsync())
                .whenComplete((v, e) -> stream.close());
    }

    /** At once: resets the sending part and stops the receiving part with code, discarding what is unsent. Idempotent. */
    public void abort(long code) {
        shut();
        stream.reset(code);
        stream.stop(code);
        stream.close();
    }

    /** Marks the packet stream closed and ends its readers; false when it already was. */
    private boolean shut() {
        Thread capsules, datagrams;
        ArrayDeque<CompletableFuture<StreamDatagram>> waiting;
        lock.lock();
        try {
            if (closed) return false;
            closed = true;
            queue.clear();
            waiting = new ArrayDeque<>(receivers); receivers.clear();
            readable.signalAll(); writable.signalAll();
            capsules = capsuleReader; datagrams = datagramReader;
        } finally {
            lock.unlock();
        }
        if (capsules != null) capsules.interrupt();
        if (datagrams != null) datagrams.interrupt();
        for (var w : waiting) w.completeExceptionally(new StreamClosedException(-1, "packet stream closed"));
        return true;
    }
}
