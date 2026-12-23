package io.zmux.helper;

import io.zmux.Chunk;
import io.zmux.CompletionThreadBlockedException;
import io.zmux.DatagramSendOptions;
import io.zmux.DatagramDroppedException;
import io.zmux.internal.loop.ChunkAccess;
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
import io.zmux.internal.spi.Spi;
import io.zmux.internal.util.Futures;
import io.zmux.internal.core.StreamRecv;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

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
 * Receiving starts no thread. From the first receive on, the packet stream keeps at most one asynchronous read and
 * one asynchronous datagram receive outstanding on the stream, and reads no further ahead than what
 * those took: a slow receiver back-pressures the sender's capsules through flow control, and
 * datagrams then wait in, or are dropped from, the session's queues. {@link #close()} or
 * {@link #abort(long)} a packet stream to cancel both and release what they took.
 *
 * <p>Waiting receives, blocking and asynchronous alike, are served in order. A packet reaches a waiting receive through
 * the session's completion context: a dependent stage that blocks there holds up later packets, and
 * a blocking receive there that would have to wait throws {@link io.zmux.CompletionThreadBlockedException}
 * (see {@link ZmuxFuture}).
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

    private static final int READ = 64 << 10;
    /** One in this many asynchronous receives that find a packet completes on the completion context: a callback loop's stack stays bounded. */
    private static final int INLINE = 64;
    private static final Object END = new Object();

    /** A waiting receive. Its outcome is decided when it leaves {@link #receivers}, under the lock, and published after it. */
    private final class Receiver {
        final boolean blocking;
        final ZmuxFuture<StreamDatagram> future = Spi.access().promise(this::withdraw);

        Receiver(boolean blocking) { this.blocking = blocking; }

        private boolean withdraw() {
            lock.lock();
            try { return receivers.remove(this); } finally { lock.unlock(); }
        }

        void deliver(StreamDatagram packet) {
            if (!Spi.access().publish(future, packet) && packet != null) putBack(packet);
        }

        void fail(Throwable failure) { Spi.access().publishFailure(future, failure); }
    }

    /** An operation of the stream this packet stream has outstanding, at most one of its kind; guarded by lock. */
    private static final class Outstanding {
        boolean active;
        /** Set while the operation can be cancelled. */
        ZmuxFuture<?> future;
    }

    private final PacketQueue pending = new PacketQueue();
    private final ZmuxStream stream;
    private final SendPolicy policy;
    private final int maxPacket;

    // Guarded by lock, under which no future is completed and nothing of the stream is called.
    private final ReentrantLock lock = new ReentrantLock();
    private final ArrayDeque<Receiver> receivers = new ArrayDeque<>();
    /** Datagrams taken from the session and not delivered: one at most, until the capsules end. A packet put back is here too. */
    private final ArrayDeque<StreamDatagram> datagrams = new ArrayDeque<>();
    private final Outstanding chunkRead = new Outstanding(), datagramReceive = new Outstanding();
    private final Capsule.Cursor cursor;
    /** The bytes read and not parsed yet. */
    private StreamRecv.Chunk chunk;
    /** The payload of the capsule being parsed; null between capsules and for one that is skipped. */
    private byte[] payload;
    /** Why the capsules are malformed, until the stream was reset for it. */
    private String malformed;
    /** {@link #END}, or the Throwable the capsules ended with; null while they run. */
    private Object terminal;
    /** No further datagram is awaited: the session ended, or the capsules did and what had arrived by then is being taken. */
    private boolean datagramsEnded, lastDatagrams;
    /** The last packet came as a capsule: a datagram goes first next, so that neither form holds up the other. */
    private boolean capsuleLast;
    /** A thread runs {@link #pump}; it sees every change made under the lock meanwhile. */
    private boolean pumping;
    private int inline;
    private long receivedDatagrams, receivedCapsules, skipped;
    private boolean closed;
    /** {@link #finishAsync} was called: no packet is sent after it. */
    private boolean finishing;

    private PacketStream(ZmuxStream stream, Options options) {
        this.stream = Objects.requireNonNull(stream);
        this.policy = options.policy();
        this.maxPacket = options.maxPacket();
        this.cursor = new Capsule.Cursor(maxPacket, Math.min(maxPacket + 8, Capsule.MAX_OPAQUE_VALUE), false);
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
        await(Spi.sendPacket(stream, maxPacket, context, payload, options, datagramMode()), deadline, "before the packet was committed");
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
     * Waits for an operation until deadline (System.nanoTime based); on interruption or timeout
     * withdraws it when it was not decided yet, else takes the outcome it already has.
     */
    private static <T> T await(ZmuxFuture<T> operation, long deadline, String when) throws IOException {
        try {
            if (deadline == Long.MAX_VALUE) return operation.get();
            return operation.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (operation.cancel(true)) throw new InterruptedIOException("interrupted " + when);
            return join(operation);
        } catch (TimeoutException late) {
            if (operation.cancel(true)) throw new SocketTimeoutException("timed out " + when);
            return join(operation);
        } catch (ExecutionException failed) {
            throw rethrow(failed.getCause());
        }
    }

    /** The outcome, waiting uninterruptibly: it was decided already or is decided without waiting for the stream. */
    private static <T> T join(ZmuxFuture<T> operation) throws IOException {
        try {
            return operation.join();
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
    public StreamDatagram receivePacket() throws IOException { return receiveUntil(Long.MAX_VALUE); }

    /** Waits at most timeout for the next packet; {@link SocketTimeoutException} after it, the stream staying usable. */
    public StreamDatagram receivePacket(Duration timeout) throws IOException {
        return receiveUntil(Time.deadline(timeout));
    }

    private StreamDatagram receiveUntil(long deadline) throws IOException {
        Spi.checkBlocking(stream);
        var receiver = new Receiver(true);
        receive(receiver);
        var packet = receiver.future;
        if (!packet.isDone() && Spi.access().onCompletionContext(stream)
                && (deadline == Long.MAX_VALUE || deadline - System.nanoTime() > 0) && packet.cancel(true)) {
            throw new CompletionThreadBlockedException("a blocking packet receive on the session's completion thread would wait"
                    + " for a packet, which needs that thread to arrive");
        }
        return await(packet, deadline, "while receiving a packet");
    }

    /**
     * {@link #receivePacket()} without blocking. A successful {@link ZmuxFuture#cancel} takes no packet; once one was
     * taken for the future, cancel returns false and the future completes with it. A packet the future can no longer
     * take, as it was completed from outside, goes to the next receive. The stream stays usable either way.
     *
     * <p>A packet at hand completes the future before it is returned, except now and then, so that dependent stages
     * which receive again do not nest without bound: those complete on the session's completion context.
     */
    public ZmuxFuture<StreamDatagram> receivePacketAsync() {
        var receiver = new Receiver(false);
        receive(receiver);
        return receiver.future;
    }

    private void receive(Receiver receiver) {
        boolean open;
        lock.lock();
        try {
            open = !closed;
            if (open) receivers.add(receiver);
        } finally {
            lock.unlock();
        }
        if (open) pump(receiver);
        else receiver.fail(packetStreamClosed());
    }

    private static StreamClosedException packetStreamClosed() { return new StreamClosedException(-1, "packet stream closed"); }

    /** A packet its receive could not take is the next one again. */
    private void putBack(StreamDatagram packet) {
        lock.lock();
        try {
            if (closed) return;
            datagrams.addFirst(packet);
            capsuleLast = true;
        } finally {
            lock.unlock();
        }
        pump(null);
    }

    /**
     * Advances the receiving side until it waits for the stream or for a receive. Called after every change;
     * one thread at a time runs it, so an operation that completes in the call that starts it never recurses.
     *
     * @param caller the receive the calling thread is making, or null
     */
    private void pump(Receiver caller) {
        lock.lock();
        try {
            if (pumping) return;
            pumping = true;
            try {
                for (Runnable action; (action = next(caller)) != null; ) {
                    lock.unlock();
                    try { action.run(); } finally { lock.lock(); }
                }
            } finally {
                pumping = false;
            }
        } finally {
            lock.unlock();
        }
    }

    /** The next thing to do without the lock, or null when there is nothing; holds lock. */
    private Runnable next(Receiver caller) {
        if (closed) return null;
        if (chunk != null && !chunk.data().hasRemaining()) {
            var parsed = chunk.buf();
            chunk = null;
            return parsed::unref;
        }
        if (malformed != null) return this::failMalformed;
        if (terminal != null && !lastDatagrams) {
            if (!datagramReceive.active) {
                // Datagrams that arrived before the end are still packets.
                lastDatagrams = datagramReceive.active = true;
                return () -> start(datagramReceive, () -> Spi.access().takeQueuedDatagrams(stream), this::lastDatagramsTaken);
            }
            var waiting = datagramReceive.future;
            if (waiting != null) {
                datagramReceive.future = null;
                return () -> waiting.cancel(true);
            }
        }
        // One datagram ahead of the receives: taking it needs a turn of the session's loop, which then overlaps the application's work.
        if (terminal == null && datagrams.isEmpty() && !datagramReceive.active && !datagramsEnded) {
            datagramReceive.active = true;
            return () -> start(datagramReceive, stream::receiveDatagramAsync, this::datagramTaken);
        }
        if (receivers.isEmpty()) return null;
        if (terminal == null && chunk == null && !chunkRead.active) {
            chunkRead.active = true;
            return () -> start(chunkRead, () -> stream.readChunkAsync(READ), this::chunkTaken);
        }
        StreamDatagram packet = capsuleLast ? datagrams.poll() : null;
        capsuleLast = packet == null && (packet = parse()) != null;
        if (packet == null) packet = datagrams.poll();
        if (packet == null) {
            if (chunk != null) return next(caller); // Parsed to its end, or malformed.
            if (!lastDatagrams || datagramReceive.active) return null;
        }
        Receiver receiver = receivers.remove();
        StreamDatagram delivered = packet;
        Runnable publish = packet == null && terminal != END ? () -> receiver.fail((Throwable) terminal) : () -> receiver.deliver(delivered);
        // Completing these runs no application code: the caller has not got its future yet, and a blocked thread has no stages.
        if (receiver.blocking || (receiver == caller && ++inline % INLINE != 0)) return publish;
        return () -> Spi.access().executeCompletion(stream, publish);
    }

    /** Starts an operation marked active and hands its outcome to taken, under the lock, unless the packet stream was closed. */
    private <T> void start(Outstanding slot, Supplier<ZmuxFuture<T>> operation, BiConsumer<T, Throwable> taken) {
        ZmuxFuture<T> future;
        try {
            future = operation.get();
        } catch (RuntimeException refused) {
            finished(slot, null, refused, taken);
            return;
        }
        future.whenComplete((value, failure) -> finished(slot, value, failure, taken));
        boolean cancel;
        lock.lock();
        try {
            cancel = closed;
            if (slot.active && !closed) slot.future = future;
        } finally {
            lock.unlock();
        }
        if (cancel) future.cancel(true);
    }

    private <T> void finished(Outstanding slot, T value, Throwable failure, BiConsumer<T, Throwable> taken) {
        boolean discard;
        lock.lock();
        try {
            slot.active = false;
            slot.future = null;
            discard = closed;
            if (!closed) taken.accept(value, failure);
        } finally {
            lock.unlock();
        }
        if (discard) Spi.access().discard(value);
        else pump(null);
    }

    private void chunkTaken(Chunk read, Throwable failure) {
        if (failure != null) terminal = failure;
        else if (read != null) chunk = ChunkAccess.take(read);
        else if (cursor.atBoundary()) terminal = END;
        else malformed = "stream ended inside a capsule";
    }

    private void datagramTaken(StreamDatagram datagram, Throwable failure) {
        if (failure != null) datagramsEnded = true; // The capsules decide how the packet stream ends.
        else { receivedDatagrams++; datagrams.add(datagram); }
    }

    private void lastDatagramsTaken(List<StreamDatagram> arrived, Throwable failure) {
        if (failure != null) return; // The session ended: none is left.
        receivedDatagrams += arrived.size();
        datagrams.addAll(arrived);
    }

    /** The next packet of the chunk; null once it is used up or {@link #malformed}. Holds lock. */
    private StreamDatagram parse() {
        if (chunk == null) return null;
        ByteBuffer bytes = chunk.data();
        while (bytes.hasRemaining()) {
            if (!cursor.headerReady()) {
                if (!cursor.readHeader(bytes)) {
                    malformed = "invalid capsule header or length";
                    bytes.position(bytes.limit());
                    return null;
                }
                if (!cursor.headerReady()) continue;
                if (cursor.type() == Capsule.DATAGRAM) payload = new byte[cursor.remaining()];
                else skipped++;
            }
            int n = Math.min(cursor.remaining(), bytes.remaining());
            if (payload != null) bytes.get(payload, payload.length - cursor.remaining(), n);
            else bytes.position(bytes.position() + n);
            cursor.readValue(n);
            if (cursor.remaining() > 0) continue;
            var packet = payload == null ? null : new StreamDatagram(cursor.context(), payload);
            cursor.clear();
            payload = null;
            if (packet != null) { receivedCapsules++; return packet; }
        }
        return null;
    }

    private void failMalformed() {
        stream.stop(PACKET_ERROR);
        stream.reset(PACKET_ERROR);
        long id = stream.id().orElse(-1);
        lock.lock();
        try {
            terminal = new PacketErrorException(id, malformed);
            malformed = null;
        } finally {
            lock.unlock();
        }
    }

    // ---- both ----

    /** This packet stream's counters. */
    public Stats stats() {
        var c = Spi.packetCounters(stream);
        long dropped = c.droppedTooLarge() + c.droppedLimited() + c.droppedOverflow() + c.droppedDeadline()
                + c.droppedClosed() + c.droppedOther();
        lock.lock();
        try {
            return new Stats(c.sentDatagrams(), c.sentCapsules(), c.droppedTooLarge(), c.droppedLimited(),
                    receivedDatagrams, receivedCapsules, skipped, dropped, c.queuedCapsules(),
                    c.droppedOverflow(), c.droppedDeadline(), c.droppedClosed(), c.pendingCapsuleBytes());
        } finally {
            lock.unlock();
        }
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

    /** Marks the packet stream closed, ends its receiving and fails the waiting receives; false when it already was. */
    private boolean shut() {
        List<Receiver> waiting;
        StreamRecv.Chunk held;
        ZmuxFuture<?> reading, receiving;
        lock.lock();
        try {
            if (closed) return false;
            closed = true;
            waiting = new ArrayList<>(receivers); receivers.clear();
            datagrams.clear();
            held = chunk; chunk = null;
            payload = null;
            reading = chunkRead.future; receiving = datagramReceive.future;
        } finally {
            lock.unlock();
        }
        if (held != null) held.buf().unref();
        // An operation whose outcome was decided already hands it to finished, which releases it.
        if (reading != null) reading.cancel(true);
        if (receiving != null) receiving.cancel(true);
        for (var receiver : waiting) {
            if (receiver.blocking) receiver.fail(packetStreamClosed());
            else Spi.access().executeCompletion(stream, () -> receiver.fail(packetStreamClosed()));
        }
        return true;
    }
}
