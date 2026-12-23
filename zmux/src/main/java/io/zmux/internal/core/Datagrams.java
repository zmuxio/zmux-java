package io.zmux.internal.core;

import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.buffer.ReadBuf;
import java.util.function.Predicate;
import java.util.TreeMap;
import java.util.Set;
import java.util.HashSet;
import io.zmux.internal.buffer.CarrierCharge;

import io.zmux.DatagramSendOptions;
import io.zmux.DatagramSendOptions.Carriage;
import io.zmux.internal.util.Bufs;
import io.zmux.internal.util.Num;
import io.zmux.internal.wire.ChannelDatagram;
import io.zmux.shaping.RuntimeReason;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;

/**
 * Datagram queues of one session: the send queue, the session and
 * per-stream receive queues, the receive byte budget and the receive-limiter tokens. Owned by
 * the session's loop; the session resolves flows to streams and supplies the peer's limits.
 * Every queue bounds its datagrams' sojourn with its own {@link CoDel} state
 * ({@link CoreConfig#datagramQueueDelay()}), decided as each datagram leaves it at the session clock.
 */
public final class Datagrams {
    /** Resolves a received datagram flow to its stream. */
    interface FlowLookup {
        /** The stream of a flow, or null; a flow no stream can have is a protocol violation. */
        Stream flow(long streamId) throws WireException;

        /** Whether streamId names a peer stream within the limit that has not been opened yet. */
        boolean unopened(long streamId);

        /** When a datagram held now for a stream not opened yet expires: one smoothed RTT later. */
        long holdUntil();
    }

    /**
     * How DATAGRAM frames may use the datagram channel of the pipe they go to: room 0 when they go in records.
     *
     * @param limit the largest channel datagram the channel supports, or -1 while unknown
     * @param room the largest channel datagram the channel takes now
     * @param id the Pipe Stream ID, or {@link ChannelDatagram#NO_ID}
     */
    record ChannelUse(int limit, int room, long id, boolean padding) {
        static final ChannelUse NONE = new ChannelUse(0, 0, ChannelDatagram.NO_ID, false);

        int paddedLimit() {
            return Math.min(room, ChannelDatagram.MAX_PADDED_FRAME + ChannelDatagram.length(id, 0) - 1);
        }

        /** Whether a DATAGRAM frame of n bytes of data goes on the channel. */
        boolean takes(int n) {
            return room > 0 && ChannelDatagram.length(id, n) <= room;
        }

        boolean supports(int n) { return limit < 0 || (limit > 0 && ChannelDatagram.length(id, n) <= limit); }
    }

    record CopyPath(Pipe pipe, boolean nativePath) {}

    /** The session's view of the pipe DATAGRAM frames go to and its channel. */
    interface Channels {
        /** The pipe DATAGRAM frames go to now, or null. */
        Pipe datagramPipe();

        /** How DATAGRAM frames for p may use its carrier's channel. */
        ChannelUse of(Pipe p);

        /**
         * The cheapest eligible carrier of this datagram, evaluated immediately before dispatch.
         * Test drivers can supply only the queried pipe.
         */
        default Pipe pick(Stream st, Pipe p, int length, long deadline, Carriage carriage) { return p; }

        default int recordRoom() { return 0; }

        default int nativeLimit() {
            var use = of(datagramPipe());
            return use.limit() - ChannelDatagram.length(use.id(), 0);
        }

        default int nativeRoom() {
            var use = of(datagramPipe());
            return use.room() - ChannelDatagram.length(use.id(), 0);
        }

        default boolean fixedRecordPath() { return true; }
        default boolean nativeNegotiated() { return false; }

        default boolean redundant(Stream stream, Pipe original) { return false; }

        default CopyPath copyPath(Stream stream, Pipe original, Set<Pipe> selected, int length,
                                  long deadline, Carriage carriage, boolean distinct, boolean adaptive,
                                  DatagramFeedback.Path impaired) { return null; }

        default boolean copyEligible(Stream stream, Pipe original, Pipe candidate, Set<Pipe> selected,
                                     int length, long deadline, Carriage carriage, boolean distinct) {
            return carries(stream, candidate);
        }

        default void wake(Pipe pipe) {}

        /** Whether a DATAGRAM frame of stream st (null: a session datagram) may go on p now. */
        default boolean carries(Stream st, Pipe p) { return true; }
    }

    private static final Channels NO_CHANNELS = new Channels() {
        @Override public Pipe datagramPipe() { return null; }
        @Override public ChannelUse of(Pipe p) { return ChannelUse.NONE; }
    };

    /** A received datagram for a peer stream not opened yet. */
    private record Held(long id, long sequence, byte[] e, long until, boolean channel) {}

    /** A stream datagram with its context. */
    public record StreamDatagram(long context, byte[] payload, long expiry) {
        public StreamDatagram(long context, byte[] payload) { this(context, payload, Time.NEVER); }
    }

    /**
     * A driver admission token for a received datagram under a receive limiter. No payload
     * leaves the core while application code runs.
     */
    public static final class Limited {
        private final Stream stream;
        private byte[] payload;
        private final int bytes;
        private final long sequence;
        private volatile boolean active = true;

        Limited(Stream stream, byte[] payload, long sequence) {
            this.sequence = sequence;
            this.stream = stream;
            this.payload = payload;
            bytes = payload.length;
        }

        public int bytes() { return bytes; }
        public boolean active() { return active; }

        void revoke() {
            active = false;
            payload = null;
        }
    }

    /** The delay already spent belongs to the queued unit across policy generations. */
    abstract static class NativeWork {
        final Shaping.Delay delay = new Shaping.Delay();
        abstract int dataLengthAt(Datagrams direction);
        abstract long eligibleSince();
        abstract long expiry();
    }

    /** A logical datagram waiting for its first dispatch. */
    public static final class Out extends NativeWork {
        final byte[] payload;
        final int offset, length;
        final ReadBuf owner;
        final Stream st;
        final long context, deadline;
        final DatagramSendOptions options;
        final CarrierCharge charge;
        private ReadBuf.Account descriptor;
        private long queuedAt;
        /** The stream's admission order, shared with its queued capsules ({@link #nextOrder}). */
        private long order;
        private Shaping.PipeShape reserved;

        Out(byte[] payload, Stream st, long context, long deadline, DatagramSendOptions options, CarrierCharge charge) {
            this(payload, 0, payload.length, null, st, context, deadline, options, charge);
        }

        Out(byte[] payload, int offset, int length, ReadBuf owner, Stream st, long context,
            long deadline, DatagramSendOptions options, CarrierCharge charge) {
            this.payload = payload;
            this.offset = offset;
            this.length = length;
            this.owner = owner;
            this.st = st;
            this.context = context;
            this.deadline = deadline;
            this.options = options;
            this.charge = charge;
        }

        void retain() {
            if (owner != null) owner.ref();
            if (charge != null) charge.retain();
        }

        void release() {
            if (descriptor != null) {
                descriptor.release(ENTRY_BYTES);
                descriptor = null;
            }
            releasePayload();
        }

        void releasePayload() {
            if (owner != null) owner.unref();
            if (charge != null) charge.release();
        }

        void attachCharge(RecordWriter writer) { writer.chargeDatagram(charge, length); }

        void unreserve() {
            if (reserved != null) reserved.clearNative();
        }

        void cancelReservation(RuntimeReason reason) {
            if (reserved != null) reserved.cancelNative(reason);
        }

        void releaseReservation(Shaping.PipeShape owner) {
            if (reserved == owner) reserved = null;
        }

        @Override int dataLengthAt(Datagrams direction) { return direction.dataLength(this); }
        @Override long eligibleSince() { return queuedAt; }
        @Override long expiry() { return deadline; }

        int flowLength() {
            return st == null ? 1 : VarInt.length(st.id + 1) + VarInt.length(context);
        }
        boolean ready() { return st == null || st.opened; }
        boolean dead() { return st != null && !st.opened && st.snd.cancelled(); }
    }

    /** A received datagram in a receive queue and when it was queued. */
    private record Queued(byte[] e, long at) {}

    /** One stream's receive queue and its waiters. */
    private static final class PerStream {
        final ArrayDeque<Queued> q = new ArrayDeque<>(2);
        /** The queue's sojourn bound. */
        final CoDel codel = new CoDel();
        private final Incoming incoming = new Incoming();
        /** Receivers waiting for a datagram; one is woken per datagram, every one on an end. */
        final WaitList waiters = new WaitList();
    }

    private final CoreConfig cfg;
    private final SessionStats stats;
    private final Outbox outbox;

    static final class SendFlow {
        final ArrayDeque<Out> queue = new ArrayDeque<>();
        private Shaping.DatagramHold hold;

        Shaping.DatagramHold hold() { return hold; }
        void hold(Shaping.DatagramHold next) { hold = next; }
        final CoDel codel = new CoDel();
        private long bytes;
        private long nativeBytes;
        private int nativeCount;
    }

    private static final class Copy extends NativeWork {
        final Out original;
        final Pipe first;
        final Set<Pipe> prior;
        final long sequence;
        final byte[] data;
        final DatagramFeedback.AdaptivePair adaptive;

        private ReadBuf encoding;
        private ReadBuf.Account descriptor;

        void release() {
            if (encoding != null) encoding.unref();
            if (descriptor != null) descriptor.release(ENTRY_BYTES);
            original.releasePayload();
        }

        Copy(Out original, Pipe first, Set<Pipe> prior, long sequence, byte[] data, DatagramFeedback.AdaptivePair adaptive) {
            this.original = original;
            this.first = first;
            this.prior = prior;
            this.sequence = sequence;
            this.data = data;
            this.adaptive = adaptive;
        }

        @Override int dataLengthAt(Datagrams direction) { return data.length; }
        @Override long eligibleSince() { return original.queuedAt; }
        @Override long expiry() { return original.deadline; }

    }
    private int copyCount;
    /** Payload bytes of the queued originals of every queue, and of the extra copies waiting for dispatch. */
    private long queuedBytes, copyBytes, capsuleBytes, evictableBytes;
    private int capsuleCount;
    private long sendDeadline = Time.NEVER;
    final CopyBudget budget;

    private int sendCount, nativeInFlight;
    /** Payload bytes of native submissions whose carrier outcome is not settled yet. */
    private long nativeInFlightBytes;
    /** The last admission order given to a stream's packet. */
    private long nextOrder;

    /** One ordered holding per destination, including its undecided limiter tokens. */
    private static final class Incoming {
        // The array belongs to one arrival, even for identical (including empty) payloads.
        final IdentityHashMap<byte[], Arrival> order = new IdentityHashMap<>(4);
        private Arrival first, last;
        Stream stream;
        long bytes;
        void clear() {
            order.clear();
            first = last = null;
            bytes = 0;
        }

        byte[] head() { return first.payload; }
        long oldest() { return first.order; }

        void append(Arrival item) {
            order.put(item.payload, item);
            item.previous = last;
            item.next = null;
            if (last == null) first = item;
            else last.next = item;
            last = item;
        }

        void remove(byte[] payload) {
            var item = order.remove(payload);
            if (item.previous == null) first = item.next;
            else item.previous.next = item.next;
            if (item.next == null) last = item.previous;
            else item.next.previous = item.previous;
        }
    }

    // Owner, array header, queue links, order and expiry indexes and a possible limiter token.
    static final long ENTRY_BYTES = 1024;
    private long lastExpiry, arrival, receivedBytes, receivedEntries;
    // An arrival doubles as the identity key for the held-packet expiry queue.
    private static final class Arrival {
        private final byte[] payload;
        private final long order, at, context;
        private Arrival previous, next;

        Arrival(byte[] payload, long order, long at, long context) {
            this.payload = payload;
            this.order = order;
            this.at = at;
            this.context = context;
        }

        @Override public boolean equals(Object other) {
            return other instanceof Arrival a && payload == a.payload;
        }

        @Override public int hashCode() { return System.identityHashCode(payload); }
    }

    long descriptorCapacity() {
        // A configured byte of receive space can always be used by a separate one-byte entry.
        long entries = Math.max(cfg.datagramReceiveQueue(), cfg.datagramReceiveBytes());
        return Math.min(Long.MAX_VALUE / ENTRY_BYTES, entries) * ENTRY_BYTES;
    }

    long receivedEntries() { return receivedEntries; }
    long descriptorBytes() { return (receivedEntries + sendOccupancy()) * ENTRY_BYTES; }

    private final ReadBuf.Account backing;

    // Mutations, never snapshot readers, maintain the domain projection.
    private int packetDepth;

    void beginPackets() {
        if (backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) account.beginSettlement();
        packetDepth++;
    }

    void endPackets() {
        packetDepth--;
        if (backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) account.endSettlement(null);
    }

    private void releaseOriginal(Out out) {
        if (packetDepth == 0 || !(backing instanceof io.zmux.internal.memory.SharedMemory.Receive account)) {
            out.release();
            return;
        }
        // Relay roots may finish a loan on a different owner. Settle their
        // private descriptor here and run foreign returns after publication.
        if (out.descriptor != null) {
            out.descriptor.release(ENTRY_BYTES);
            out.descriptor = null;
            account.afterPackets(out::releasePayload);
        } else {
            if (out.owner != null) out.owner.unref();
            if (out.charge != null) account.afterPackets(out.charge::release);
        }
    }

    private volatile long fixedBytes;
    private volatile int fixedEntries;
    private ArrayDeque<Out> ingress;
    private long stagedDrops;
    private long pendingBytes;

    private void publishFixed() {
        fixedBytes = nativeInFlightBytes + copyBytes + capsuleBytes - evictableBytes;
        fixedEntries = copyCount + nativeInFlight + capsuleCount - (queues == null ? 0 : queues.evictable.size());
    }

    private void balances() {
        publishFixed();
        if (backing instanceof io.zmux.internal.memory.SharedMemory.Receive ledger)
            ledger.packets(nativeInFlightBytes + queuedBytes + copyBytes + capsuleBytes,
                    receivedBytes, receivedEntries, descriptorBytes(), cfg.datagrams() ? descriptorCapacity() : 0);
    }
    // Only receive allocations with a finite flow lifetime have an entry.
    private record Expiry(Incoming queue, byte[] bytes, long deadline) {}


    /** Negotiation and path queries do not need an application's traffic queues. */
    private static final class Queues {
        final LinkedHashMap<Pipe, ArrayDeque<Copy>> copies = new LinkedHashMap<>();
        final LinkedHashMap<PacketSend.Entry, PacketSend.Flow> evictable = new LinkedHashMap<>();
        final LinkedHashMap<Stream, SendFlow> sending = new LinkedHashMap<>();
        final IdentityHashMap<Stream, SendFlow> nativeFlows = new IdentityHashMap<>();
        final ArrayDeque<Queued> recv = new ArrayDeque<>(0);
        final CoDel recvCodel = new CoDel();
        final WaitList recvW = new WaitList();
        final WaitList sendW = new WaitList();
        final WaitList memoryW = new WaitList();
        final IdentityHashMap<Stream, PerStream> streams = new IdentityHashMap<>(4);
        final java.util.LinkedHashSet<Limited> limited = new java.util.LinkedHashSet<>();
        final IdentityHashMap<byte[], Limited> pending = new IdentityHashMap<>(4);
        final Incoming sessionQueue = new Incoming();
        final java.util.TreeSet<Incoming> longest = new java.util.TreeSet<>(
                java.util.Comparator.comparingLong((Incoming q) -> q.bytes).reversed().thenComparingLong(Incoming::oldest));
        final LinkedHashMap<Arrival, Held> held = new LinkedHashMap<>();
        final java.util.HashMap<Long, Incoming> unopened = new java.util.HashMap<>();
        final IdentityHashMap<byte[], Expiry> receiveExpiry = new IdentityHashMap<>(0);
        final TreeMap<Long, Set<Expiry>> expiring = new TreeMap<>();
        final DatagramWindow receiveWindow;

        Queues(int width) { receiveWindow = new DatagramWindow(width); }
    }

    private Queues queues;

    private Queues queues() {
        if (queues == null) queues = new Queues(cfg.datagramWindow());
        return queues;
    }

    private void expiresAt(Incoming q, byte[] bytes, long deadline) {
        if (deadline == Time.NEVER) return;
        var expiry = new Expiry(q, bytes, deadline);
        queues().receiveExpiry.put(bytes, expiry);
        queues().expiring.computeIfAbsent(deadline, ignored -> new HashSet<>()).add(expiry);
    }

    private long forgetExpiry(byte[] bytes) {
        var expiry = queues().receiveExpiry.remove(bytes);
        if (expiry == null) return Time.NEVER;
        var bucket = queues().expiring.get(expiry.deadline());
        bucket.remove(expiry);
        if (bucket.isEmpty()) queues().expiring.remove(expiry.deadline());
        return expiry.deadline();
    }

    private long expiryOf(byte[] bytes) {
        var expiry = queues().receiveExpiry.get(bytes);
        return expiry == null ? Time.NEVER : expiry.deadline();
    }
    private Channels channels = NO_CHANNELS;

    private boolean peerKnown;
    private long peerMax;
    private long peerMaxRecord;
    private boolean sequenced;
    private long nextSequence;
    private volatile boolean sequenceExhausted;

    boolean sequenceExhausted() { return sequenceExhausted; }
    private DatagramFeedback feedback;

    DatagramFeedback feedback() {
        if (feedback == null) feedback = new DatagramFeedback(cfg.sessionPolicy().limits().attachmentLimit());
        return feedback;
    }

    boolean reportPending() { return feedback != null && feedback.reportPending(); }

    boolean exhausted() { return exhausted(1); }

    boolean exhausted(int count) { return sequenced && count - 1L > VarInt.MAX - nextSequence; }
    private int sequenceLength() { return sequenced ? VarInt.length(Math.min(VarInt.MAX, nextSequence)) : 0; }
    private int dataLength(Out out) {
        return out.length + (sequenced ? sequenceLength() + out.flowLength() : 0);
    }

    private record DatagramBacking(io.zmux.internal.memory.SharedMemory memory) implements ReadBuf.Account {
        @Override public Object domain() { return memory.ledger(); }
        @Override public boolean reserve(long bytes) { return memory.tryCharge(bytes); }
        @Override public void release(long bytes) { memory.release(bytes); }
    }

    private byte[] encode(Out out) {
        if (!sequenced && out.length == out.payload.length) return out.payload;
        byte[] data = new byte[dataLength(out)];
        encodeInto(out, data, 0);
        return data;
    }

    private void encodeInto(Out out, byte[] data, int from) {
        int n = prefix(out, data, from);
        System.arraycopy(out.payload, out.offset, data, n, out.length);
        if (out.charge != null) out.charge.encoded(n - from + out.length);
    }

    private int prefix(Out out, byte[] data, int from) {
        int n = from;
        if (sequenced) n = VarInt.put(data, n, nextSequence);
        if (sequenced) n = VarInt.put(data, n, out.st == null ? 0 : out.st.id + 1);
        if (out.st != null) n = VarInt.put(data, n, out.context);
        return n;
    }

    private long dispatched(Pipe pipe, boolean channel) {
        if (!sequenced) return -1;
        long sequence = nextSequence++;
        if (sequence == VarInt.MAX) sequenceExhausted = true;
        if (pipe != null) feedback().dispatched(pipe.id, channel, sequence, clock.getAsLong());
        return sequence;
    }
    /** The largest record cap of the usable pipes' carriers: a datagram beyond it fits on no pipe now. */
    private java.util.function.IntSupplier largestRecordCap = () -> Integer.MAX_VALUE;

    /** The session clock: when a datagram is queued and when it leaves. */
    private final java.util.function.LongSupplier clock;

    Datagrams(CoreConfig cfg, SessionStats stats, Outbox outbox, java.util.function.LongSupplier clock) {
        this(cfg, stats, outbox, clock, cfg.budget() == null ? null : new DatagramBacking(cfg.budget()));
    }

    Datagrams(CoreConfig cfg, SessionStats stats, Outbox outbox, java.util.function.LongSupplier clock,
              ReadBuf.Account backing) {
        this.cfg = cfg;
        this.backing = backing;
        balances();
        this.stats = stats;
        this.outbox = outbox;
        this.clock = clock;
        budget = new CopyBudget(cfg.copyPolicy().extraPercent(), clock.getAsLong());
    }

    /** Sets the session's view of the datagram pipe and its channel. */
    void channels(Channels c) {
        channels = c;
    }

    /** The peer's parameters are known. */
    void peer(long maxDatagramFrame, long maxRecord, boolean sameFamily) {
        peerKnown = true;
        peerMax = maxDatagramFrame;
        peerMaxRecord = maxRecord;
        sequenced = sameFamily;
        long configured = cfg.local().maxDatagramFrameSize;
        long frame = configured > 0 ? configured : TransportParams.DEFAULT_DATAGRAM_FRAME_CAP;
        if (maxDatagramFrame > 0) frame = Math.min(frame, maxDatagramFrame);
        int header = sameFamily ? 1 + 2 * VarInt.length(0) : 1;
        budget.negotiateBurst(Num.clamp(frame - header, 0, Integer.MAX_VALUE));
    }

    void recordCap(java.util.function.IntSupplier largest) {
        largestRecordCap = largest;
    }

    /**
     * The largest datagram data (flow prefix included) whose DATAGRAM frame, type and Length
     * included as the record writer always counts them, fits cap bytes; -1 when none does. The
     * one computation behind both the advertised maximum and the drop at write time.
     */
    static int maxData(long cap) {
        if (cap < 2) return -1;
        long d = Math.min(cap, Integer.MAX_VALUE) - 2;
        while (d > 0 && 1 + VarInt.length(d) + d > cap) d--;
        return (int) d;
    }

    private static final int SEQUENCE_ROOM = VarInt.length(VarInt.MAX);

    /** The largest datagram payload the peer accepts with a flow prefix of flowLen bytes, 0 when none. */
    public int maxPayload(int flowLen) { return Math.max(0, admissionPayload(flowLen)); }

    int admissionPayload(int flowLen) {
        if (!peerKnown || peerMax == 0 || exhausted()) return -1;
        int recordCap = largestRecordCap.getAsInt();
        if (recordCap == 0) recordCap = Integer.MAX_VALUE;
        return payload(Math.max(maxData(Math.min(Math.min(peerMax, peerMaxRecord), recordCap)),
                nativeData(channels.nativeLimit())), flowLen);
    }

    /** Largest eligible payload through either supported carriage. */
    public int pathPayload(int flowLen) {
        if (!peerKnown || peerMax == 0 || exhausted()) return 0;
        int record = channels.recordRoom();
        return Math.max(0, payload(Math.max(maxData(Math.min(peerMax, record)), nativeData(channels.nativeRoom())), flowLen));
    }

    /** Largest eligible native-channel payload, or -1 when unavailable. */
    public int nativePayload(int flowLen) {
        return !peerKnown || peerMax == 0 || exhausted() ? -1 : payload(nativeData(channels.nativeRoom()), flowLen);
    }

    private int nativeData(int channel) {
        return (int) Math.min(peerMax - 1, channel);
    }

    /**
     * Reserves the widest Sequence, so that the sizes an application takes as its MTU stay the same as the sequence
     * grows.
     */
    private int payload(int data, int flow) {
        return Math.max(-1, sequenced ? data - flow - SEQUENCE_ROOM : data);
    }

    /** Observed outgoing datagram delivery and loss feedback. */
    public record FeedbackSnapshot(long acknowledged, int pending, long expired, long unknown,
                                   int rttSamples, long roundTripNanos, long sampleAgeNanos) {}

    public FeedbackSnapshot feedback(long pipe, boolean nativePath) {
        return feedback().snapshot(pipe, nativePath, clock.getAsLong());
    }

    /** Bytes of received datagrams the core holds (memory accounting). */
    long receivedBytes() {
        return receivedBytes;
    }

    // ---- sending ----

    /** Queues a validated original. The sequence and encoding are chosen at dispatch. */
    void enqueueSingle(Stream st, long context, byte[] payload, long deadline,
                       DatagramSendOptions options, CarrierCharge charge) throws CoreException {
        enqueueSingle(st, context, payload, 0, payload.length, deadline, options, charge);
    }

    /** {@link #enqueueSingle(Stream, long, byte[], long, DatagramSendOptions, CarrierCharge)} of payload[offset, offset+length). */
    void enqueueSingle(Stream st, long context, byte[] payload, int offset, int length, long deadline,
                       DatagramSendOptions options, CarrierCharge charge) throws CoreException {
        admitPayload(st, context, payload, null, offset, length, deadline, options, charge, false);
    }

    // A synchronous caller lends its source only for this operation. Take the
    // snapshot after the complete grant. An owned array instead transfers as is.
    boolean admitPayload(Stream st, long context, byte[] payload, ByteBuffer source, int offset, int length,
                      long deadline, DatagramSendOptions options, CarrierCharge charge, boolean wait) throws CoreException {
        beginPackets();
        try {
            return capture(st, context, payload, source, offset, length, deadline, options, charge, wait);
        } catch (CoreException failure) {
            recordRefusal(failure);
            throw failure;
        } finally {
            endPackets();
        }
    }

    private boolean capture(Stream st, long context, byte[] payload, ByteBuffer source, int offset, int length,
                            long deadline, DatagramSendOptions options, CarrierCharge charge, boolean wait) throws CoreException {
        long capacity = ENTRY_BYTES + (payload == null ? length : payload.length);
        if (!fund(capacity, wait)) return false;
        var next = captureFunded(st, context, payload, source, offset, length, deadline, options, charge, capacity);
        try {
            queueCaptured(next);
            return true;
        } finally {
            if (next.owner != null) next.owner.unref();
        }
    }

    private Out captureFunded(Stream st, long context, byte[] payload, ByteBuffer source, int offset, int length,
                              long deadline, DatagramSendOptions options, CarrierCharge charge, long capacity) {
        ReadBuf root = null;
        try {
            if (payload == null) {
                payload = new byte[length];
                Bufs.get(source, source.position(), payload);
            }
            if (backing != null) {
                root = new ReadBuf(ByteBuffer.wrap(payload), ignored -> backing.release(ENTRY_BYTES), (int) ENTRY_BYTES);
                root.prepaid(backing, false);
            }
            return new Out(payload, offset, length, root, st, context, deadline, options, charge);
        } catch (RuntimeException | Error failure) {
            if (root != null) root.unref();
            else if (backing != null) backing.release(capacity);
            throw failure;
        }
    }

    private void queueCaptured(Out next) {
        makeRoom(next.st, next.length);
        enqueue(queuedFlow(next.st), next);
    }

    /** Producer side of the send queue. The driver serializes only insertion and removal. */
    public void offerStaged(Out next) throws CoreException {
        if (!fitsOriginal(next.st, next.length, 0, 0)) throw CoreException.datagramDropped(CoreException.DatagramDrop.QUEUE_OVERFLOW);
        if (ingress == null) ingress = new ArrayDeque<>();
        // Apply the per-stream bound before global eviction, as makeRoom does on the owner.
        if (next.st != null && next.st.pendingPackets() > 0 && !fitsStream(next.st, next.length, true)) {
            int count = ingress.size();
            while (count-- > 0) {
                Out old = ingress.remove();
                if (old.st == next.st && !fitsStream(next.st, next.length, true)) {
                    pendingBytes -= old.length;
                    old.st.adjustPending(-1, -old.length);
                    old.release();
                    stagedDrops++;
                } else ingress.add(old);
            }
        }
        while (!ingress.isEmpty() && !fitsOriginal(null, next.length, ingress.size(), pendingBytes)) {
            Out old = pollStaged();
            old.release();
            stagedDrops++;
        }
        ingress.add(next);
        pendingBytes += next.length;
        if (next.st != null) next.st.adjustPending(1, next.length);
    }

    public int stagedCount() { return ingress.size(); }

    public long takeStagedDrops() {
        long result = stagedDrops;
        stagedDrops = 0;
        return result;
    }

    public Out pollStaged() {
        Out next = ingress.remove();
        pendingBytes -= next.length;
        if (next.st != null) next.st.adjustPending(-1, -next.length);
        return next;
    }

    public void recordEvictions(long dropped) {
        for (long i = 0; i < dropped; i++) countDrop(CoreException.DatagramDrop.QUEUE_OVERFLOW);
    }

    Out stage(Stream st, long context, ByteBuffer source, long deadline, DatagramSendOptions options) throws CoreException {
        int length = source.remaining();
        long capacity = ENTRY_BYTES + length;
        fundImmediate(capacity);
        return captureFunded(st, context, null, source, 0, length, deadline, options, null, capacity);
    }

    public void discardStaged(Out next) {
        next.release();
    }

    void transfer(Out next) {
        beginPackets();
        try {
            if (sendFits(next.st, 1, next.length, false)) queueCaptured(next);
            else stats.datagramSendDrop(CoreException.DatagramDrop.QUEUE_OVERFLOW);
        } finally { endPackets(); }
    }

    /** Records a terminal refusal on the session owner, including refusals posted by a staging caller. */
    public void recordRefusal(CoreException failure) {
        if (failure.reason() == CoreException.Reason.MEMORY_BUDGET) stats.packetResourceRefusal();
        else if (failure.reason() == CoreException.Reason.DATAGRAM_DROPPED) countDrop(failure.datagramDrop());
    }

    private long memoryNeed;
    private Waiter request;
    void beginAdmission(Waiter waiter) { memoryNeed = 0; request = waiter; }
    void endAdmission() { request = null; }

    private boolean fund(long capacity, boolean wait) throws CoreException {
        if (wait && backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) {
            if (!(request != null && account.claim(request, capacity, io.zmux.internal.memory.SharedMemory.Receive.Use.PACKET))
                    && !account.reserve(capacity)) {
                var decision = account.decide(capacity, capacity);
                if (decision == io.zmux.internal.memory.SharedMemory.Decision.IMPOSSIBLE
                        || decision == io.zmux.internal.memory.SharedMemory.Decision.ENDED) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
                memoryNeed = capacity;
                return false;
            }
        } else if (backing != null && !backing.reserve(capacity)) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
        return true;
    }

    private void fundImmediate(long capacity) throws CoreException {
        if (backing instanceof io.zmux.internal.memory.SharedMemory.Receive account
                ? !account.tryReservePacket(capacity) : backing != null && !backing.reserve(capacity))
            throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
    }

    ReadBuf packetRoot(int capacity, boolean wait, boolean capsule) throws CoreException {
        if (!wait) fundImmediate(ENTRY_BYTES + capacity);
        else if (!fund(ENTRY_BYTES + capacity, true)) return null;
        try {
            var ledger = capsule && backing instanceof io.zmux.internal.memory.SharedMemory.Receive account ? account : null;
            var root = new ReadBuf(ByteBuffer.allocate(capacity), backing == null ? null : ignored -> {
                if (ledger != null) ledger.capsule(-capacity);
                backing.release(ENTRY_BYTES);
            }, backing == null ? 0 : (int) ENTRY_BYTES);
            if (ledger != null) ledger.capsule(capacity);
            if (backing != null) root.prepaid(backing, false);
            return root;
        } catch (RuntimeException | Error failure) {
            if (backing != null) backing.release(ENTRY_BYTES + capacity);
            throw failure;
        }
    }

    void enqueuePacket(Stream st, PacketSend.Entry entry, ReadBuf root, long deadline, DatagramSendOptions options) {
        makeRoom(st, entry.payload);
        enqueue(queuedFlow(st), new Out(root.data().array(), entry.header, entry.payload, root,
                st, entry.context, deadline, options, null));
    }

    void admitCapsule(PacketSend.Flow flow, PacketSend.Entry entry) {
        makeRoom(flow.st, entry.length());
        capsuleBytes += entry.length();
        capsuleCount++;
        balances();
        if (entry.evictable) {
            queues().evictable.put(entry, flow);
            evictableBytes += entry.length();
            publishFixed();
        }
    }

    void protectCapsule(PacketSend.Entry entry) {
        if (queues().evictable.remove(entry) != null) {
            evictableBytes -= entry.length();
            publishFixed();
        }
    }

    void removeCapsule(PacketSend.Entry entry) {
        protectCapsule(entry);
        releaseCapsule(entry.length());
    }

    void releaseCapsule(long bytes) {
        capsuleCount--;
        releaseCapsulePayload(bytes);
    }

    void releaseCapsulePayload(long bytes) {
        capsuleBytes -= bytes;
        balances();
        wakeSend();
    }

    private void makeRoom(Stream st, long length) {
        if (st != null) makeStreamRoom(st, length);
        while (sendQueueFull() || (sendOccupancy() != 0 && length > cfg.datagramSendBytes() - sendBytes())) {
            SendFlow oldest = null;
            for (var flow : queues().sending.values()) {
                if (oldest == null || flow.queue.getFirst().order < oldest.queue.getFirst().order) oldest = flow;
            }
            var capsule = queues().evictable.isEmpty() ? null : queues().evictable.entrySet().iterator().next();
            if (capsule != null && (oldest == null || capsule.getKey().order() < oldest.queue.getFirst().order)) {
                var flow = capsule.getValue();
                flow.owner.evict(flow, capsule.getKey());
            } else {
                if (oldest == null) return; // Z3 admits after exhausting all eligible victims.
                var stream = oldest.queue.getFirst().st;
                dropHead(oldest, CoreException.DatagramDrop.QUEUE_OVERFLOW);
                if (stream != null && stream.packet() != null) stream.packet().count(PacketSend.OVERFLOW);
            }
        }
    }

    /**
     * The payload bytes the session holds for sending ({@code send_bytes}): queued originals of
     * every queue, extra copies waiting for dispatch and native submissions not settled yet.
     */
    long sendBytes() {
        if (queues == null) return 0;
        long n = nativeInFlightBytes + queuedBytes + copyBytes + capsuleBytes;
        assert n == recountSendBytes() : n + " != " + recountSendBytes();
        return n;
    }

    /** {@link #sendBytes} summed afresh from the queues: the check of the running counts. */
    private long recountSendBytes() {
        long n = nativeInFlightBytes + capsuleBytes;
        for (var flow : queues().sending.values()) n += flow.bytes;
        for (var queue : queues().copies.values()) for (Copy copy : queue) n += copy.original.length;
        return n;
    }

    /** The next admission order of a stream's packets, datagrams and capsules alike. */
    long nextOrder() { return ++nextOrder; }

    /**
     * Makes room for an incoming packet of st, of either form, in the stream's one send budget
     * ({@code datagramStreamBytes} and {@code datagramStreamQueue}): drops the evictable entries,
     * queued datagrams and queued try capsules, in ascending admission order until it fits, each
     * counted as queue overflow. Native in-flight datagrams, blocking capsules and committed bytes
     * are never dropped. A packet stream still admits the new packet.
     */
    void makeStreamRoom(Stream st, long incoming) {
        long limit = cfg.datagramStreamBytes();
        PacketSend.Flow packets = st.packet();
        while (true) {
            SendFlow flow = streamFlow(st);
            if (streamEntries(st) < cfg.datagramStreamQueue() && (limit < 0 || incoming <= limit - streamCharge(st))) return;
            Out datagram = flow == null || flow.queue.isEmpty() ? null : flow.queue.getFirst();
            PacketSend.Entry capsule = packets == null ? null : packets.oldestEvictable();
            if (datagram == null && capsule == null) return;
            if (capsule == null || (datagram != null && datagram.order < capsule.order())) {
                dropHead(flow, CoreException.DatagramDrop.QUEUE_OVERFLOW);
                if (packets != null) packets.count(PacketSend.OVERFLOW);
            } else {
                packets.owner.evict(packets, capsule);
            }
        }
    }

    private SendFlow streamFlow(Stream st) {
        SendFlow flow = queues().sending.get(st);
        return flow == null ? queues().nativeFlows.get(st) : flow;
    }

    /** The entries of st's one send budget: queued and native in-flight datagrams and queued capsules. */
    private int streamEntries(Stream st) {
        SendFlow flow = streamFlow(st);
        PacketSend.Flow packets = st.packet();
        return (flow == null ? 0 : flow.queue.size() + flow.nativeCount) + (packets == null ? 0 : packets.entries());
    }

    /** The payload bytes of st's one send budget (its send charge), datagrams and capsules together. */
    private long streamCharge(Stream st) {
        SendFlow flow = streamFlow(st);
        PacketSend.Flow packets = st.packet();
        return (flow == null ? 0 : flow.bytes + flow.nativeBytes) + (packets == null ? 0 : packets.charge());
    }

    void enqueueGroup(Stream st, long context, StreamRecv.Chunk[] payloads, long deadline,
                      DatagramSendOptions options, CarrierCharge[] charges) throws CoreException {
        // Quote the entire group without mutating any origin. Sharing requires
        // an already funded local root. A foreign or direct slice gets its own copy.
        long grant = ENTRY_BYTES * payloads.length;
        for (var chunk : payloads) if (!shareable(chunk)) grant += chunk.data().remaining();
        beginPackets();
        try {
            enqueueFunded(st, context, payloads, deadline, options, charges, grant);
        } catch (CoreException failure) {
            recordRefusal(failure);
            throw failure;
        } finally {
            endPackets();
        }
    }

    private void enqueueFunded(Stream st, long context, StreamRecv.Chunk[] payloads, long deadline,
                               DatagramSendOptions options, CarrierCharge[] charges, long grant) throws CoreException {
        fund(grant, false);
        Out[] staged = null;
        try {
            staged = new Out[payloads.length];
            for (int i = 0; i < payloads.length; i++) {
                var chunk = payloads[i];
                ByteBuffer payload = chunk.data();
                ReadBuf owner = chunk.buf();
                boolean copy = !shareable(chunk);
                if (copy) {
                    payload = ByteBuffer.allocate(payload.remaining()).put(payload.duplicate()).flip();
                    owner = new ReadBuf(payload, null);
                    if (backing != null) owner.prepaid(backing, false);
                    grant -= payload.capacity();
                }
                try {
                    var out = new Out(payload.array(), payload.arrayOffset() + payload.position(), payload.remaining(),
                            owner, st, context, deadline, options, charges[i]);
                    out.descriptor = backing;
                    out.retain();
                    staged[i] = out;
                    grant -= ENTRY_BYTES;
                } finally {
                    if (copy) owner.unref();
                }
            }
            SendFlow flow = queuedFlow(st);
            for (var out : staged) enqueue(flow, out);
        } finally {
            if (staged != null) for (var out : staged) if (out != null) {
                if (out.order == 0) out.release();
                else out.releasePayload();
            }
            if (grant != 0 && backing != null) backing.release(grant);
        }
    }

    private boolean shareable(StreamRecv.Chunk chunk) {
        return chunk.data().hasArray() && chunk.buf() != null && (backing == null || chunk.buf().coveredBy(backing));
    }

    private SendFlow queuedFlow(Stream st) {
        return queues().sending.computeIfAbsent(st, ignored -> {
            SendFlow inFlight = queues().nativeFlows.get(st);
            return inFlight == null ? new SendFlow() : inFlight;
        });
    }

    private boolean fitsStream(Stream st, long bytes, boolean pending) {
        int entries = st.nativeCount() + (pending ? st.pendingPackets() : 0);
        long held = st.nativeBytes() + (pending ? st.pendingPacketBytes() : 0);
        long limit = cfg.datagramStreamBytes();
        return entries < cfg.datagramStreamQueue() && (entries == 0 || limit < 0 || bytes <= limit - held);
    }

    private boolean fitsOriginal(Stream st, long bytes, int staged, long stagedBytes) {
        if (st != null && !fitsStream(st, bytes, false)) return false;
        int fixed = fixedEntries + staged;
        return fixed < cfg.datagramSendQueue() && (fixed == 0 || bytes <= cfg.datagramSendBytes() - fixedBytes - stagedBytes);
    }

    boolean sendFits(Stream st, int count, long bytes, boolean group) {
        if (!group) return fitsOriginal(st, bytes, 0, 0);
        long held = sendBytes();
        boolean bytesFit = bytes <= cfg.datagramSendBytes() - held;
        if (count > cfg.datagramSendQueue() - sendOccupancy() || !bytesFit) return false;
        if (st == null) return true;
        long limit = cfg.datagramStreamBytes();
        return count <= cfg.datagramStreamQueue() - streamEntries(st) && (limit < 0 || bytes <= limit - streamCharge(st));
    }

    CoreException reject(CoreException.DatagramDrop reason) {
        countDrop(reason);
        return CoreException.datagramDropped(reason);
    }

    private void countDrop(CoreException.DatagramDrop reason) {
        switch (reason) {
            case LIMITER -> limitedSend();
            default -> stats.datagramSendDrop(reason);
        }
    }

    private void enqueue(SendFlow flow, Out next) {
        if (next.charge != null) next.charge.enqueued(next.length);
        next.order = nextOrder();
        next.retain();
        next.queuedAt = clock.getAsLong();
        flow.queue.add(next);
        flow.bytes += next.length;
        queuedBytes += next.length;
        sendCount++;
        balances();
        sendDeadline = Math.min(sendDeadline, next.deadline);
    }

    /** A send limiter refused a datagram before queueing it. */
    private void limitedSend() {
        stats.datagramDroppedLimit();
        stats.datagramSendDrop(CoreException.DatagramDrop.LIMITER);
    }

    private int sendOccupancy() { return sendCount + copyCount + nativeInFlight + capsuleCount; }

    public boolean sendQueueFull() { return sendOccupancy() >= cfg.datagramSendQueue(); }

    /** The send cursor and primary queue occupancy, read on the session owner. */
    public record SendSnapshot(int queued, long nextSequence) {}

    public SendSnapshot sendSnapshot() { return new SendSnapshot(sendCount, nextSequence); }

    boolean queued() { return sendCount != 0 || copyCount != 0; }

    boolean waitsFor(Stream st) { return queues != null && !st.opened && queues.sending.containsKey(st); }

    private void dropHead(SendFlow flow, CoreException.DatagramDrop reason) {
        flow.queue.getFirst().cancelReservation(RuntimeReason.CANCELLED);
        removeHead(flow);
        droppedSend(reason);
    }

    private void removeHead(SendFlow flow) {
        if (flow.hold != null) flow.hold.close();
        Out out = flow.queue.removeFirst();
        out.unreserve();
        releaseOriginal(out);
        flow.bytes -= out.length;
        queuedBytes -= out.length;
        sendCount--;
        balances();
        queues().sending.remove(out.st);
        if (!flow.queue.isEmpty()) queues().sending.put(out.st, flow);
        else flow.codel.idle();
    }

    long sendDeadline() {
        return sendDeadline;
    }

    void expireSend(long now) {
        if (sendDeadline > now) return;
        sendDeadline = Time.NEVER;
        for (var it = queues().sending.values().iterator(); it.hasNext(); ) {
            SendFlow flow = it.next();
            // Attribute the blocked follower's interval before removing its queue identity.
            if (flow.hold != null) flow.hold.advance(now);
            for (var queued = flow.queue.iterator(); queued.hasNext(); ) {
                Out out = queued.next();
                if (out.deadline > now) {
                    sendDeadline = Math.min(sendDeadline, out.deadline);
                    continue;
                }
                if (flow.hold != null && out == flow.queue.peekFirst()) flow.hold.close();
                queued.remove();
                out.cancelReservation(RuntimeReason.APPLICATION_EXPIRED);
                out.release();
                flow.bytes -= out.length;
                queuedBytes -= out.length;
                sendCount--;
                balances();
                stats.datagramSendDrop(CoreException.DatagramDrop.DEADLINE);
                wakeSend();
            }
            if (flow.queue.isEmpty()) it.remove();
        }
        for (var paths = queues().copies.entrySet().iterator(); paths.hasNext(); ) {
            var path = paths.next();
            Pipe copyPipe = path.getKey();
            var queue = path.getValue();
            for (var pending = queue.iterator(); pending.hasNext(); ) {
                Copy copy = pending.next();
                long deadline = copy.original.deadline;
                if (deadline <= now) {
                    pending.remove();
                    var shape = copyPipe.shape();
                    if (shape != null && shape.nativeItem() == copy) shape.cancelNative(RuntimeReason.APPLICATION_EXPIRED);
                    copy.release();
                    copyCount--;
                    copyBytes -= copy.original.length;
                    balances();
                    stats.datagramCopyPathDrop(1);
                    wakeSend();
                } else sendDeadline = Math.min(sendDeadline, deadline);
            }
            if (queue.isEmpty()) paths.remove();
        }
    }

    void pathRetired(Pipe pipe) {
        if (feedback != null) feedback.retire(pipe.id);
        cancelPathCopies(pipe);
    }

    void cancelPathCopies(Pipe pipe) {
        if (pipe.shape() != null) pipe.shape().clearNative();
        if (queues == null) return;
        var queue = queues.copies.remove(pipe);
        if (queue != null) {
            for (Copy copy : queue) {
                copy.release();
                copyBytes -= copy.original.length;
                balances();
                wakeSend();
            }
            copyCount -= queue.size();
            balances();
        }
    }

    /** Removes datagrams that have no protocol representation, independent of which pipe writes. */
    private void prune() {
        if (!queued()) return;
        expireSend(clock.getAsLong());
        for (var it = queues().sending.values().iterator(); it.hasNext(); ) {
            SendFlow flow = it.next();
            while (!flow.queue.isEmpty()) {
                Out out = flow.queue.getFirst();
                int length = dataLength(out);
                boolean nativeFrame = channels.nativeNegotiated() && fitsNativeFrame(length);
                boolean recordFrame = fitsRecord(channels.fixedRecordPath() ? largestRecordCap.getAsInt() : Integer.MAX_VALUE, length);
                boolean unavailable = peerKnown && out.options.carriage() == Carriage.REQUIRE_NATIVE && !channels.nativeNegotiated();
                if (!unavailable && !out.dead() && !exhausted() && (out.st == null || sequenced) && (recordFrame || nativeFrame)) break;
                if (flow.hold != null) flow.hold.close();
                flow.queue.removeFirst();
                out.cancelReservation(RuntimeReason.CANCELLED);
                out.release();
                flow.bytes -= out.length;
                queuedBytes -= out.length;
                sendCount--;
                balances();
                droppedSend(unavailable ? CoreException.DatagramDrop.NO_NATIVE_PATH
                        : out.dead() ? CoreException.DatagramDrop.FLOW_CLOSED
                        : exhausted() ? CoreException.DatagramDrop.SEQUENCE_EXHAUSTED
                        : CoreException.DatagramDrop.SIZE);
            }
            if (flow.queue.isEmpty()) it.remove();
        }
    }

    private SendFlow select(Pipe pipe, int recordLimit, ChannelUse nativeUse, boolean nativeChannel, int maxUrgency) {
        SendFlow selected = null;
        int best = maxUrgency + 1;
        for (var flow : queues().sending.values()) {
            Out out = flow.queue.getFirst();
            int urgency = out.st == null ? 3 : out.st.urgency;
            if (urgency >= best || out.reserved != null || !out.ready() || !channels.carries(out.st, pipe)) continue;
            int n = dataLength(out);
            if (nativeChannel ? !fitsNativeFrame(n) || !nativeUse.takes(n)
                    : (out.options.carriage() == Carriage.REQUIRE_NATIVE || nativeUse.supports(n) || n > maxData(Math.min(peerMax, recordLimit)))) continue;
            if (channels.pick(out.st, pipe, n, out.deadline, out.options.carriage()) != pipe) continue;
            selected = flow;
            best = urgency;
        }
        return selected;
    }

    /** Explicit Urgent, or unset Urgent on a stream of urgency 2 or more urgent. */
    private static boolean urgent(Out out) {
        return out.options.urgent() != null ? out.options.urgent() : out.st != null && out.st.urgency <= 2;
    }

    private static long copyCharge(Out original) { return Math.max(1, original.length); }

    private void planCopies(Out out, Pipe original, boolean nativePath, long sequence, byte[] encoded, int from, ReadBuf encoding) {
        long now = clock.getAsLong();
        budget.original(now, out.length);
        if (sequence < 0) return;
        boolean adaptive = out.options.copies() == DatagramSendOptions.Copies.Adaptive.INSTANCE;
        int requested = switch (out.options.copies()) {
            case null -> 1;
            case DatagramSendOptions.Copies.Single ignored -> 1;
            case DatagramSendOptions.Copies.Duplicate duplicate -> duplicate.count();
            case DatagramSendOptions.Copies.Adaptive ignored -> 2;
        };
        int count = Math.min(requested, cfg.copyPolicy().maxCopies());
        if (count <= 1) return;
        if (!channels.redundant(out.st, original)) {
            // An explicit request no second path can serve is a path degradation; Adaptive asked for nothing definite.
            if (!adaptive) stats.datagramCopyPathDrop(count - 1);
            return;
        }
        boolean distinct = adaptive || Boolean.TRUE.equals(out.options.distinct());
        boolean urgent = urgent(out);
        var originalPath = adaptive ? new DatagramFeedback.Path(original.id, nativePath) : null;
        var impaired = urgent ? null : originalPath;
        var selected = new HashSet<Pipe>();
        selected.add(original);
        byte[] data = encoded;
        while (selected.size() < count) {
            int missing = count - selected.size(); // each requested copy not made counts once, by its first reason
            // The original still sits in its queue until the caller removes it. A record original is no longer held
            // then; a native one is held once, as its unsettled submission. Each copy adds its own entry and bytes.
            int held = sendOccupancy() - 1;
            long heldBytes = sendBytes() - out.length;
            if (held + 1 > cfg.datagramSendQueue() || budget.remaining(now) < copyCharge(out)
                    || heldBytes + out.length > cfg.datagramSendBytes()) {
                // A nonurgent Adaptive copy is only an opportunity: short budget skips it uncounted.
                if (!adaptive || urgent) stats.datagramCopyBudgetDrop(missing);
                return;
            }
            int length = encoded.length - from;
            var target = channels.copyPath(out.st, original, selected, length, out.deadline,
                    out.options.carriage(), distinct, adaptive, impaired);
            if (target == null) {
                if (impaired != null) return;
                // Only fate evidence stopped it when an eligible pipe exists without the independence requirement.
                if (distinct && channels.copyPath(out.st, original, selected, length, out.deadline,
                        out.options.carriage(), false, adaptive, null) != null) stats.datagramCopyIndependenceDrop(missing);
                else stats.datagramCopyPathDrop(missing);
                return;
            }
            Pipe pipe = target.pipe();
            var pair = adaptive ? feedback().bindPair(originalPath,
                    new DatagramFeedback.Path(pipe.id, target.nativePath()), urgent) : null;
            if (adaptive && pair == null) {
                stats.datagramCopyPathDrop(missing);
                return;
            }
            long increment = ENTRY_BYTES + (encoding == null && (from != 0 || data != out.payload) ? length : 0);
            if (backing != null && !backing.reserve(increment)) {
                stats.datagramCopyBudgetDrop(missing);
                return;
            }
            if (from != 0 && data == encoded) data = java.util.Arrays.copyOfRange(encoded, from, encoded.length);
            var copy = new Copy(out, original, Set.copyOf(selected), sequence, data, pair);
            copy.descriptor = backing;
            if (backing != null && data != out.payload) {
                if (encoding == null) {
                    encoding = new ReadBuf(ByteBuffer.wrap(data), null);
                    encoding.prepaid(backing, false);
                } else encoding.ref();
                copy.encoding = encoding;
            }
            out.retain();
            queues().copies.computeIfAbsent(pipe, ignored -> new ArrayDeque<>()).addLast(copy);
            selected.add(pipe);
            copyCount++;
            copyBytes += out.length;
            balances();
            channels.wake(pipe);
        }
    }

    private Copy copyFor(Pipe pipe, int recordLimit, ChannelUse channel, boolean nativeChannel) {
        var queue = queues().copies.get(pipe);
        if (queue == null) return null;
        while (!queue.isEmpty()) {
            Copy copy = queue.getFirst();
            Out original = copy.original;
            boolean nativeFit = channel.supports(copy.data.length);
            long now = clock.getAsLong();
            boolean samePair = copy.adaptive == null
                    || (copy.adaptive.nativePath() == nativeFit && feedback().current(copy.adaptive, now));
            boolean distinct = copy.adaptive != null || Boolean.TRUE.equals(original.options.distinct());
            if (!samePair || !channels.copyEligible(original.st, copy.first, pipe, copy.prior,
                    copy.data.length, original.deadline, original.options.carriage(), distinct)) {
                stats.datagramCopyPathDrop(1);
            } else {
                if (nativeChannel != nativeFit || (nativeFit && !channel.takes(copy.data.length))) return null;
                if (!nativeFit && (original.options.carriage() == Carriage.REQUIRE_NATIVE
                        || !fitsRecord(recordLimit, copy.data.length))) {
                    stats.datagramCopyPathDrop(1);
                } else if (budget.remaining(now) < copyCharge(original)) {
                    if (copy.adaptive == null || urgent(original)) stats.datagramCopyBudgetDrop(1);
                } else {
                    return copy;
                }
            }
            removeCopy(pipe, queue);
        }
        return null;
    }

    private void removeCopy(Pipe pipe, ArrayDeque<Copy> queue) {
        Copy copy = queue.removeFirst();
        clearCopyReservation(pipe, copy);
        copy.release();
        copyCount--;
        copyBytes -= copy.original.length;
        balances();
        if (queue.isEmpty()) queues().copies.remove(pipe);
        // A copy's entry and bytes are room a sender may wait for, as an original's are.
        wakeSend();
    }

    private static void clearCopyReservation(Pipe pipe, Copy copy) {
        var shape = pipe.shape();
        if (shape != null && shape.nativeItem() == copy) shape.clearNative();
    }

    private void copied(Pipe pipe, Copy copy, boolean nativeChannel) {
        removeCopy(pipe, queues().copies.get(pipe));
        long now = clock.getAsLong();
        budget.copy(now, copyCharge(copy.original));
        feedback().dispatched(pipe.id, nativeChannel, copy.sequence, now);
        if (!nativeChannel) {
            stats.datagramSent();
            stats.datagramCopy(copy.original.length);
            sentBytes(copy.original.st, copy.original.length);
        }
    }

    private boolean fitsNativeFrame(int data) { return 1L + data <= peerMax; }

    boolean fitsRecord(int recordLimit, int bytes) {
        return bytes <= maxData(Math.min(peerMax, recordLimit));
    }

    boolean sendable(Pipe pipe, int recordLimit) {
        if (!peerKnown || !queued()) return false;
        prune();
        var channel = channels.of(pipe);
        return copyFor(pipe, recordLimit, channel, false) != null || select(pipe, recordLimit, channel, false, 7) != null;
    }

    /** Writes at most one logical datagram, with priority and rotation shared with the native path. */
    boolean write(RecordWriter writer, Pipe pipe, int urgency) {
        if (!peerKnown || !queued()) return false;
        prune();
        var channel = channels.of(pipe);
        Copy copy = copyFor(pipe, writer.recordLimit(), channel, false);
        if (copy != null && writer.datagram(copy.data, -1, copy, null, null, null)) {
            ReadBuf root = copy.encoding != null ? copy.encoding : copy.original.owner;
            if (root != null) writer.b().pin(new Pin(root));
            copy.original.attachCharge(writer);
            copied(pipe, copy, false);
            return true;
        }
        for (;;) {
            var flow = select(pipe, writer.recordLimit(), channel, false, urgency);
            if (flow == null) return false;
            Out out = flow.queue.getFirst();
            if (sojournDrop(out, flow)) { dropHead(flow, CoreException.DatagramDrop.CODEL); continue; }
            // A normal record needs only a short wire prefix. Copies share their
            // immutable encoding, and a shaper can still stage the whole frame.
            boolean split = writer.shape() == null && (out.options.copies() == null
                    || out.options.copies() == DatagramSendOptions.Copies.Single.INSTANCE);
            byte[] data;
            ReadBuf encoding = null;
            if (split) {
                int size = dataLength(out) - out.length;
                data = size == 0 ? null : new byte[size];
                if (size != 0) prefix(out, data, 0);
            } else if (backing != null && (sequenced || out.length != out.payload.length)) {
                int capacity = dataLength(out);
                if (!reserveEncoding(capacity)) {
                    dropHead(flow, CoreException.DatagramDrop.QUEUE_OVERFLOW);
                    continue;
                }
                try {
                    data = encode(out);
                    encoding = new ReadBuf(ByteBuffer.wrap(data), ignored -> releaseEncoding(capacity));
                } catch (RuntimeException | Error error) {
                    releaseEncoding(capacity);
                    throw error;
                }
            } else data = encode(out);
            int recordLimit = writer.recordLimit();
            Pipe.OutLane lane = pipe.out().lane(writer.b().lane());
            java.util.function.Predicate<NativeWork> eligible = writer.shape() == null ? null : item -> {
                Out candidate = (Out) item;
                int bytes = dataLength(candidate);
                assert lane != null : "the writer has an outbound lane";
                return !lane.tx.notWritable() && !lane.tx.writing() && candidate.ready()
                        && candidate.options.carriage() != Carriage.REQUIRE_NATIVE
                        && !channel.supports(bytes) && fitsRecord(recordLimit, bytes);
            };
            try {
                if (!writer.datagram(data, out.length, out, flow, eligible, split ? out : null)) return false;
                if (encoding != null) writer.b().pin(new Pin(encoding));
                else if (!split && out.owner != null) writer.b().pin(new Pin(out.owner));
            } finally {
                if (encoding != null) encoding.unref();
            }
            out.attachCharge(writer);
            if (out.charge != null) {
                if (split) out.charge.encoded(dataLength(out));
                out.charge.dispatched(false);
            }
            long sequence = dispatched(pipe, false);
            if (split) {
                budget.original(clock.getAsLong(), out.length);
            } else planCopies(out, pipe, false, sequence, data, 0, encoding);
            removeHead(flow);
            stats.datagramSent();
            sentBytes(out.st, out.length);
            wakeSend();
            return true;
        }
    }

    void write(RecordWriter writer, Pipe pipe) {
        boolean wrote;
        do {
            wrote = write(writer, pipe, 7);
        } while (wrote);
    }

    private boolean sojournDrop(Out out, SendFlow flow) {
        return flow.codel.drop(Time.add(out.queuedAt, out.delay.spent()), clock.getAsLong(), cfg.datagramQueueDelay(), flow.queue.size() == 1);
    }

    private void droppedSend(CoreException.DatagramDrop reason) {
        stats.datagramSendDrop(reason);
        wakeSend();
    }

    void wakeSend() {
        if (queues == null) return;
        Waiter sw = queues().sendW.poll();
        if (sw != null) outbox.wake(sw);
    }

    int pollChannel(Pipe pipe, ChannelUse channel, java.util.List<byte[]> dst, java.util.List<ChannelSent> sent, Shaping shaping) {
        if (!peerKnown) return 0;
        prune();
        var shape = pipe.shape();
        var reserved = shape == null ? null : shape.nativeItem();
        if (reserved != null) shape.nativeRoom(channel);
        boolean releasing = reserved != null && clock.getAsLong() >= shape.nativeReady();
        if (reserved instanceof Out out && (!out.ready() || !channels.carries(out.st, pipe)
                || !channel.supports(dataLength(out)) || !fitsNativeFrame(dataLength(out))
                || (releasing && (!channel.takes(dataLength(out)) || channels.pick(out.st, pipe, dataLength(out),
                        out.deadline, out.options.carriage()) != pipe)))) {
            shape.cancelNative(RuntimeReason.CLIPPED_ROOM);
            reserved = null;
        }
        if (!queued()) {
            if (shape != null) shape.cancelNative(RuntimeReason.CANCELLED);
            return 0;
        }
        if (reserved instanceof Out out && !channel.takes(dataLength(out))) return 0;
        if (reserved instanceof Copy copy && !channel.takes(copy.data.length)) {
            if (!releasing && channel.supports(copy.data.length)) return 0;
            shape.cancelNative(RuntimeReason.CLIPPED_ROOM);
            reserved = null;
        }
        if (channel.room() == 0) return 0;
        int count = 0;
        for (;;) {
            if (exhausted()) {
                prune();
                if (reserved instanceof Out) reserved = null;
            }
            SendFlow flow = reserved instanceof Out out ? queues().sending.get(out.st)
                    : reserved != null || exhausted() ? null : select(pipe, 0, channel, true, 7);
            Copy copy = flow != null ? null : copyFor(pipe, 0, channel, true);
            if (reserved instanceof Copy && copy != reserved) shape.clearNative();
            if (copy != null) {
                int pad = padding(shape, channel, copy, null, true, copy.original.deadline);
                if (pad < 0) return count;
                if (backing != null && !reserveEncoding(ChannelDatagram.length(channel.id(), copy.data.length) + pad)) {
                    removeCopy(pipe, queues().copies.get(pipe));
                    stats.datagramCopyBudgetDrop(1);
                    reserved = null;
                    continue;
                }
                byte[] bytes = ChannelDatagram.encode(channel.id(), copy.data, pad);
                addChannel(pipe, copy.original, copy.sequence, null, bytes, pad, dst, sent, shaping);
                copied(pipe, copy, true);
                reserved = null;
                count++;
                if (shape != null && shape.serialNative()) return count;
                continue;
            }
            if (flow == null) return count;
            Out out = flow.queue.getFirst();
            if (sojournDrop(out, flow)) {
                dropHead(flow, CoreException.DatagramDrop.CODEL);
                reserved = null;
                continue;
            }
            int length = dataLength(out);
            int pad = padding(shape, channel, out, flow, false, out.deadline);
            if (pad < 0) {
                out.reserved = shape;
                return count;
            }
            int capacity = ChannelDatagram.length(channel.id(), length) + pad;
            if (backing != null && !reserveEncoding(capacity)) {
                dropHead(flow, CoreException.DatagramDrop.QUEUE_OVERFLOW);
                reserved = null;
                continue;
            }
            byte[] bytes = new byte[capacity];
            int from = ChannelDatagram.writeHeader(bytes, channel.id(), pad);
            encodeInto(out, bytes, from);
            if (out.charge != null) out.charge.dispatched(true);
            long sequence = dispatched(pipe, true);
            addChannel(pipe, out, sequence, flow, bytes, pad, dst, sent, shaping);
            planCopies(out, pipe, true, sequence, bytes, from, null);
            removeHead(flow);
            reserved = null;
            count++;
            wakeSend();
            if (shape != null && shape.serialNative()) return count;
        }
    }

    private int padding(Shaping.PipeShape shape, ChannelUse ch, NativeWork item, SendFlow flow, boolean copy, long expiry) {
        return shape == null ? 0 : shape.nativePadding(this, ch, item, flow, copy, expiry);
    }

    private boolean reserveEncoding(int bytes) {
        return backing instanceof io.zmux.internal.memory.SharedMemory.Receive account
                ? account.reserveNative(bytes) : backing.reserve(bytes);
    }

    private void releaseEncoding(int bytes) {
        if (backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) account.releaseNative(bytes);
        else backing.release(bytes);
    }

    private void addChannel(Pipe pipe, Out out, long sequence, SendFlow flow, byte[] bytes, int padding,
                            java.util.List<byte[]> dst, java.util.List<ChannelSent> sent, Shaping shaping) {
        var shape = pipe.shape();
        if (shape != null && !shape.wantsOutbound()) shape = null;
        if (out.charge != null) out.charge.retain();
        long receipt = Accounts.NONE;
        boolean tracked = false;
        try {
            if (shaping != null) receipt = shaping.submit(padding, pipe);
            sent.add(new ChannelSent(out.st, out.length, pipe, sequence, flow, out.deadline, bytes.length,
                    shape, out.charge, shaping == null ? null : shaping.accounts(), receipt, padding,
                    pipe.wireObservation().submit(bytes.length)));
            nativeInFlight++;
            nativeInFlightBytes += out.length;
            balances();
            if (flow != null) {
                flow.nativeCount++;
                flow.nativeBytes += out.length;
                if (out.st != null) out.st.publishNative(flow.nativeCount, flow.nativeBytes);
            }
            tracked = true;
            if (flow != null) queues().nativeFlows.put(out.st, flow);
            dst.add(bytes);
        } finally {
            if (!tracked) {
                if (backing != null) releaseEncoding(bytes.length);
                try {
                    if (receipt != Accounts.NONE) shaping.accounts().settle(receipt, 0, 0, false);
                } finally {
                    if (out.charge != null) out.charge.release();
                }
            }
        }
    }

    /** A dispatch ticket used exactly once by the carrier completion. */
    public static final class ChannelSent {
        final Stream stream;
        final int payload, length;
        final long pipe, sequence, expiry;
        /** The attachment that carried the datagram; its ID can name a later attachment by the completion. */
        final Pipe origin;
        final boolean copy;
        final Shaping.PipeShape shape;
        private final CarrierCharge charge;
        private final SendFlow flow;
        /** The datagram's payment in accounts. */
        private final Accounts accounts;
        private final long overhead;
        private final int padding;
        private final OutputObservation.Dispatch output;
        private boolean settled;

        ChannelSent(Stream stream, int payload, Pipe origin, long sequence, SendFlow flow, long expiry,
                    int length, Shaping.PipeShape shape, CarrierCharge charge, Accounts accounts, long overhead, int padding,
                    OutputObservation.Dispatch output) {
            this.accounts = accounts;
            this.overhead = overhead;
            this.padding = padding;
            this.output = output;
            this.stream = stream;
            this.payload = payload;
            this.origin = origin;
            pipe = origin.id;
            this.sequence = sequence;
            this.flow = flow;
            this.copy = flow == null;
            this.expiry = expiry;
            this.length = length;
            this.shape = shape;
            this.charge = charge;
        }

        public long expiry() { return expiry; }

        private void completeCharge(boolean accepted) {
            if (charge == null) return;
            try {
                if (accepted) charge.accepted(0, payload);
            } finally {
                charge.release();
            }
        }
    }

    private void sentBytes(Stream st, int payload) {
        stats.datagramBytesSent(payload);
        if (st != null) {
            st.datagramCounters().datagramSent(1, payload);
            st.refreshDatagramStats();
        }
    }

    boolean channelDone(ChannelSent ticket, io.zmux.carrier.CarrierChannel.Outcome outcome) {
        boolean accepted = outcome == io.zmux.carrier.CarrierChannel.Outcome.ACCEPTED;
        if (ticket.settled) return false;
        ticket.settled = true;
        ticket.output.progress(accepted ? ticket.length : 0, true);
        try {
            if (ticket.overhead != Accounts.NONE) ticket.accounts.settle(ticket.overhead, accepted ? ticket.length - ticket.padding : 0,
                    accepted ? ticket.padding : 0, outcome == io.zmux.carrier.CarrierChannel.Outcome.UNKNOWN);
        } finally {
            beginPackets();
            try {
                nativeInFlight--;
                nativeInFlightBytes -= ticket.payload;
                if (backing != null) releaseEncoding(ticket.length);
                balances();
            } finally { endPackets(); }
            var flow = ticket.flow;
            if (flow != null) {
                flow.nativeBytes -= ticket.payload;
                if (--flow.nativeCount == 0) queues().nativeFlows.remove(ticket.stream);
                if (ticket.stream != null) ticket.stream.publishNative(flow.nativeCount, flow.nativeBytes);
            }
            try {
                ticket.completeCharge(accepted);
            } finally {
                wakeSend();
            }
        }
        if (ticket.sequence >= 0) feedback().completed(ticket.pipe, ticket.sequence, accepted);
        if (!accepted) {
            // A dispatched copy the carrier rejected, expired or cancelled is one copy degradation under path; the
            // original it copied was sent: no send drop.
            if (ticket.copy) stats.datagramCopyPathDrop(1);
            else stats.datagramSendDrop(CoreException.DatagramDrop.CARRIER_REJECTED);
            return true;
        }
        stats.datagramSentChannel();
        if (ticket.copy) stats.datagramCopy(ticket.payload);
        sentBytes(ticket.stream, ticket.payload);
        return true;
    }

    void waitSend(Waiter w, Runnable retry) {
        if (memoryNeed != 0 && backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) {
            w.registeredAgain();
            queues().memoryW.add(w);
            account.register(w, memoryNeed, memoryNeed, 0, false, retry);
            memoryNeed = 0;
        } else waitSend(w);
    }

    public void waitSend(Waiter w) {
        queues().sendW.add(w);
    }

    public void cancelSendWait(Waiter w) {
        if (queues().memoryW.remove(w) && backing instanceof io.zmux.internal.memory.SharedMemory.Receive account) w.removeMemoryWait(account);
        queues().sendW.remove(w);
    }

    // ---- receiving ----

    /**
     * Handles a DATAGRAM frame, from a record or (channel) a carrier's datagram channel; lookup
     * resolves a stream flow.
     */
    void onFrame(Frame f, FlowLookup lookup, long pipe, boolean channel) throws WireException {
        int pos = f.dataPos, end = f.dataPos + f.dataLen;
        if (!sequenced) {
            receiveFrame(f, pos, end, null, -1, 0, channel);
            return;
        }
        long sequence = f.varint(pos, end);
        if (sequence < 0) throw WireException.protocol("truncated datagram sequence");
        pos += VarInt.lengthOf(f.get(pos));
        long now = clock.getAsLong();
        expireHeld(now);
        boolean discard = queues().receiveWindow.stale(sequence);
        if (discard) stats.datagramStale();
        else if (queues().receiveWindow.occupied(sequence)) {
            stats.datagramDuplicate();
            discard = true;
        }
        try {
            sequencedFrame(f, pos, end, sequence, lookup, pipe, channel, now, discard);
        } catch (WireException bad) {
            // An occupied or stale Sequence discards the copy before its association affects the session.
            if (!discard) throw bad;
        }
    }

    private void sequencedFrame(Frame f, int pos, int end, long sequence, FlowLookup lookup,
                                long pipe, boolean channel, long now, boolean discard) throws WireException {
        long flow = f.varint(pos, end);
        if (flow < 0) throw WireException.protocol("truncated datagram flow");
        pos += VarInt.lengthOf(f.get(pos));
        Stream stream = null;
        long context = 0;
        if (flow != 0) {
            context = f.varint(pos, end);
            if (context < 0) throw WireException.protocol("truncated datagram context");
            pos += VarInt.lengthOf(f.get(pos));
            stream = lookup.flow(flow - 1);
        }
        feedback().arrived(pipe, channel, sequence, now);
        if (discard) return;
        queues().receiveWindow.observe(sequence);
        if (flow != 0) {
            if (stream == null && lookup.unopened(flow - 1)) {
                if (queues().held.size() >= cfg.datagramHoldPackets()) { dropReceived(); return; }
                long until = lookup.holdUntil();
                beginPackets();
                try {
                    if (!accept(null, end - pos)) return;
                    hold(flow - 1, sequence, context, payload(f, pos, end), until, channel);
                } finally { endPackets(); }
            } else if (stream == null || stream.datagramsEnded() || stream.rcv.stopped()) {
                dropReceived();
            } else {
                receiveFrame(f, pos, end, stream, sequence, context, channel);
            }
            return;
        }
        receiveFrame(f, pos, end, null, sequence, 0, channel);
    }

    private void receiveFrame(Frame frame, int pos, int end, Stream stream, long sequence, long context, boolean channel) {
        beginPackets();
        try {
            if (accept(stream, end - pos)) admit(stream, sequence, context, payload(frame, pos, end), channel);
        } finally { endPackets(); }
    }

    private void admit(Stream st, long sequence, long context, byte[] payload, boolean channel) {
        if (queue(st, sequence, payload, incoming(st), arrived(payload, context))) {
            queues().receiveWindow.occupy(sequence);
            countReceived(channel);
        } else {
            queues().receiveWindow.release(sequence);
        }
    }

    // Keep context in the arrival descriptor. The payload allocation can move
    // unchanged through hold, limiter, dequeue and application ownership.
    private static byte[] payload(Frame f, int from, int end) {
        byte[] bytes = new byte[end - from];
        f.copy(from, bytes);
        return bytes;
    }

    // ---- datagrams for peer streams not opened yet ----

    /**
     * Counts a datagram delivered to a receive queue (or the receive limiter); one dropped
     * before, on arrival or while held, counts as dropped only.
     */
    private void countReceived(boolean channel) {
        stats.datagramReceived();
        if (channel) stats.datagramsReceivedChannel(1);
    }

    /**
     * Holds a datagram for the peer stream id, not opened yet, within the byte limit: for one
     * smoothed RTT, but not past one held after it, so that held datagrams expire in arrival order.
     */
    private void hold(long id, long sequence, long context, byte[] e, long until, boolean channel) {
        lastExpiry = queues().held.isEmpty() ? until : Math.max(lastExpiry, until);
        Arrival item = arrived(e, context);
        queues().held.put(item, new Held(id, sequence, e, lastExpiry, channel));
        queues().receiveWindow.occupy(sequence);
        track(queues().unopened.computeIfAbsent(id, ignored -> new Incoming()), e, item);
    }

    /** Move the backing and its original admission order. No refund or second grant. */
    void releaseHeld(Stream st) {
        if (queues == null || !queues.unopened.containsKey(st.id)) return;
        beginPackets();
        try { moveHeld(st); }
        finally { endPackets(); }
    }

    private void moveHeld(Stream st) {
        Incoming source = queues().unopened.remove(st.id);
        if (source == null) return;
        queues().longest.remove(source);
        Incoming target = incoming(st);
        while (!source.order.isEmpty()) {
            Arrival item = source.first;
            byte[] e = item.payload;
            source.remove(e);
            Held h = queues().held.remove(item);
            receivedBytes -= e.length;
            if (queue(st, h.sequence, e, target, item)) countReceived(h.channel);
            else queues().receiveWindow.release(h.sequence);
        }
    }

    long heldDeadline() {
        if (queues == null) return Time.NEVER;
        long next = queues().held.isEmpty() ? Time.NEVER : queues().held.values().iterator().next().until;
        return queues().expiring.isEmpty() ? next : Math.min(next, queues().expiring.firstKey());
    }

    void expireHeld(long now) {
        if (queues == null) return;
        while (!queues().held.isEmpty()) {
            Held h = queues().held.values().iterator().next();
            if (h.until > now) break;
            evict(queues().unopened.get(h.id), h.e);
        }
        while (!queues().expiring.isEmpty() && queues().expiring.firstKey() <= now) {
            byte[] bytes = queues().expiring.firstEntry().getValue().iterator().next().bytes();
            evict(queues().receiveExpiry.get(bytes).queue(), bytes);
        }
    }

    private Incoming incoming(Stream st) {
        if (st == null) return queues().sessionQueue;
        var q = queues().streams.computeIfAbsent(st, ignored -> new PerStream()).incoming;
        q.stream = st;
        return q;
    }

    private Arrival arrived(byte[] payload, long context) {
        return new Arrival(payload, ++arrival, clock.getAsLong(), context);
    }

    void received(Stream st, byte[] e) {
        beginPackets();
        try {
            if (accept(st, e.length)) queue(st, -1, e, incoming(st), arrived(e, 0));
        } finally { endPackets(); }
    }

    private boolean accept(Stream st, int length) {
        if (length <= cfg.datagramReceiveBytes()) {
            if (receivedEntries < descriptorCapacity() / ENTRY_BYTES
                    && (backing == null || backing.reserve(ENTRY_BYTES + length))) {
                receivedEntries++;
                return true;
            }
            stats.datagramResourceDrop();
        }
        dropped(st);
        return false;
    }

    private void releaseEntry(byte[] bytes, boolean refund) {
        receivedEntries--;
        balances();
        if (backing != null) backing.release(ENTRY_BYTES + (refund ? bytes.length : 0));
    }

    private boolean queue(Stream st, long sequence, byte[] e, Incoming q, Arrival order) {
        if (st != null && (st.datagramsEnded() || st.rcv.stopped() || st.datagramReceiveLifetime() == 0)) {
            releaseEntry(e, true);
            dropped(st);
            return false;
        }
        if (st != null && st.datagramReceiveLifetime() != Time.NEVER)
            expiresAt(q, e, Time.add(order.at, st.datagramReceiveLifetime()));
        if (cfg.datagramReceiveLimited()) {
            Limited token = new Limited(st, e, sequence);
            queues().limited.add(token);
            queues().pending.put(e, token);
        }
        track(q, e, order);
        if (!q.order.containsKey(e)) return false;
        if (!cfg.datagramReceiveLimited()) publish(st, e);
        return true;
    }

    public Limited pollLimited() {
        if (queues == null || queues.limited.isEmpty()) return null;
        var it = queues().limited.iterator();
        var token = it.next();
        it.remove();
        return token;
    }

    /** A limiter decision changes visibility only. Eviction invalidates even a polled token. */
    boolean deliver(Limited p, boolean drop, boolean closing) {
        if (!p.active || p.payload == null) return false;
        byte[] bytes = p.payload;
        Stream st = p.stream;
        if (drop || closing || expiryOf(bytes) <= clock.getAsLong()
                || (st != null && (st.datagramsEnded() || st.rcv.stopped()))) {
            if (drop) stats.datagramDroppedLimit();
            evict(incoming(st), bytes);
            return false;
        }
        queues().pending.remove(bytes);
        p.revoke();
        publish(st, bytes);
        return true;
    }

    private void publish(Stream st, byte[] e) {
        Queued ready = new Queued(e, incoming(st).order.get(e).at);
        if (st == null) {
            queues().recv.add(ready);
            queues().recvW.wakeFirst(outbox);
        } else {
            PerStream ps = queues().streams.get(st);
            ps.q.add(ready);
            st.datagramCounters().datagramQueued();
            ps.waiters.wakeFirst(outbox);
            outbox.wake(st.rcv.rsig());
        }
    }

    void dropReceived() { stats.datagramDroppedRecv(); }

    private void dropped(Stream st) {
        dropReceived();
        if (st != null) {
            st.datagramCounters().datagramDropped();
            st.refreshDatagramStats();
        }
    }

    private void dropStreamHead(Stream st, PerStream ps) {
        untrack(ps.incoming, ps.q.remove().e(), true);
        dropped(st);
    }

    private void track(Incoming q, byte[] bytes, Arrival order) {
        if (!q.order.isEmpty()) queues().longest.remove(q);
        int n = bytes.length;
        receivedBytes += n;
        q.bytes += n;
        q.append(order);
        balances();
        queues().longest.add(q);
        int count = q == queues().sessionQueue ? cfg.datagramReceiveQueue() : cfg.datagramStreamQueue();
        long max = cfg.datagramStreamBytes();
        while (q.order.size() > count || (q != queues().sessionQueue && max >= 0 && q.bytes > max && q.order.size() > 1))
            evict(q, q.head());
        while (receivedBytes > cfg.datagramReceiveBytes()) {
            Incoming victim = queues().longest.first();
            if (victim.bytes == q.bytes) victim = q;
            evict(victim, victim.head());
        }
    }

    private void untrack(Incoming q, byte[] bytes, boolean refund) {
        queues().longest.remove(q);
        q.remove(bytes);
        int n = bytes.length;
        q.bytes -= n;
        receivedBytes -= n;
        if (!q.order.isEmpty()) queues().longest.add(q);
        forgetExpiry(bytes);
        releaseEntry(bytes, refund);
    }

    private void evict(Incoming q, byte[] bytes) {
        Held h = queues().held.isEmpty() ? null : queues().held.remove(q.order.get(bytes));
        Limited token = queues().pending.remove(bytes);
        if (h != null) {
            queues().receiveWindow.release(h.sequence);
            if (q.order.size() == 1) queues().unopened.remove(h.id);
        } else if (token != null) {
            queues().receiveWindow.release(token.sequence);
            token.revoke();
            queues().limited.remove(token);
        } else {
            var ready = q == queues().sessionQueue ? queues().recv : queues().streams.get(q.stream).q;
            if (!ready.isEmpty() && ready.peek().e() == bytes) ready.remove();
            else ready.removeIf(item -> item.e() == bytes);
        }
        untrack(q, bytes, true);
        dropped(q.stream);
    }

    /** Pops a session datagram, or null; those queued longer than the queue delay allows are dropped on the way, counted. */
    public byte[] receive() {
        long now = clock.getAsLong(), target = cfg.datagramQueueDelay();
        while (!queues().recv.isEmpty() && queues().recvCodel.drop(queues().recv.getFirst().at(), now, target, queues().recv.size() == 1)) {
            untrack(queues().sessionQueue, queues().recv.remove().e(), true);
            dropReceived();
        }
        if (queues().recv.isEmpty()) {
            queues().recvCodel.idle();
            return null;
        }
        byte[] e = queues().recv.remove().e();
        untrack(queues().sessionQueue, e, true);
        // One waiter is woken per datagram; several queued at once each pass one on.
        if (!queues().recv.isEmpty()) queues().recvW.wakeFirst(outbox);
        stats.datagramBytesReceived(e.length);
        return e;
    }

    public void waitReceive(Waiter w) {
        queues().recvW.add(w);
    }

    public void cancelReceiveWait(Waiter w) {
        queues().recvW.remove(w);
    }

    /** Wakes the next waiter while a datagram is queued: the one woken for it gave up before taking it. */
    public void passReceiveWake() {
        if (!queues().recv.isEmpty()) queues().recvW.wakeFirst(outbox);
    }

    /** Pops a stream datagram, or null; those queued longer than the queue delay allows are dropped on the way, counted. */
    public StreamDatagram receive(Stream st) {
        Queued head = readableHead(st);
        if (head == null) return null;
        byte[] data = head.e();
        long context = incoming(st).order.get(data).context;
        long expiry = expiryOf(data);
        commitReceive(st, data, true);
        return new StreamDatagram(context, data, expiry);
    }

    /** The sole reference to a receive allocation moves with this view at dequeue. */
    public record OwnedDatagram(long context, StreamRecv.Chunk payload, long expiry) {}

    public OwnedDatagram transfer(Stream st, ReceiveLoans loans,
                                  Predicate<ReadBuf> fits) throws CoreException {
        Queued head = readableHead(st);
        if (head == null) return null;
        byte[] data = head.e();
        ByteBuffer view = ByteBuffer.wrap(data);
        long context = incoming(st).order.get(data).context;
        var root = new ReadBuf(view, null);
        var lease = loans.transfer(root, true, fits);
        if (lease == null) {
            root.unref();
            throw CoreException.of(CoreException.Reason.CHUNK_BUDGET);
        }
        var result = new OwnedDatagram(context,
                new StreamRecv.Chunk(view, lease, false), expiryOf(data));
        if (backing != null) {
            root.external(false);
            root.prepaid(backing, false);
            root.external(true);
        }
        commitReceive(st, data, false);
        return result;
    }

    private Queued readableHead(Stream st) {
        PerStream ps = queues().streams.get(st);
        if (ps == null) return null;
        long now = clock.getAsLong(), target = cfg.datagramQueueDelay();
        expireHeld(now);
        while (!ps.q.isEmpty() && ps.codel.drop(ps.q.peek().at(), now, target, ps.q.size() == 1)) dropStreamHead(st, ps);
        if (ps.q.isEmpty()) ps.codel.idle();
        return ps.q.peekFirst();
    }

    private void commitReceive(Stream st, byte[] data, boolean refund) {
        PerStream ps = queues().streams.get(st);
        ps.q.removeFirst();
        untrack(ps.incoming, data, refund);
        if (!ps.q.isEmpty()) ps.waiters.wakeFirst(outbox);
        stats.datagramBytesReceived(data.length);
        st.datagramCounters().datagramReturned(data.length);
        st.refreshDatagramStats();
    }

    /** Datagrams of st queued for the application (test instrumentation). */
    public int queued(Stream st) {
        PerStream ps = queues().streams.get(st);
        return ps == null ? 0 : ps.q.size();
    }

    public void waitReceive(Stream st, Waiter w) {
        queues().streams.computeIfAbsent(st, k -> new PerStream()).waiters.add(w);
    }

    public void cancelReceiveWait(Stream st, Waiter w) {
        PerStream ps = queues().streams.get(st);
        if (ps != null) ps.waiters.remove(w);
    }

    /** {@link #passReceiveWake()} for st's datagrams. */
    public void passReceiveWake(Stream st) {
        PerStream ps = queues().streams.get(st);
        if (ps != null && !ps.q.isEmpty()) ps.waiters.wakeFirst(outbox);
    }

    // ---- ends ----

    /** Queues every waiter of st's datagrams, keeping them registered (the stream's state changed). */
    void wakeStream(Stream st) {
        if (queues == null) return;
        PerStream ps = queues().streams.get(st);
        if (ps != null) ps.waiters.wakeEvery(outbox);
    }

    /** Wakes and withdraws the session-level waiters (close, GOAWAY). */
    void wakeAll() {
        if (queues == null) return;
        queues().recvW.wakeAll(outbox);
        queues().sendW.wakeAll(outbox);
        queues().memoryW.wakeEvery(outbox);
    }

    /**
     * A stream discarded after the application finished with both its parts: the datagrams queued for it stay
     * readable until its handle is released ({@link #dropStream}); without any, it has nothing to keep.
     */
    void endStream(Stream st) {
        if (queues == null) return;
        PerStream ps = queues().streams.get(st);
        if (ps == null || ps.q.isEmpty()) dropStream(st);
    }

    /** A released stream: its queued and limiter-held datagrams go. */
    void dropStream(Stream st) {
        if (queues == null) return;
        PerStream ps = queues().streams.get(st);
        if (ps == null) return;
        while (!ps.q.isEmpty()) untrack(ps.incoming, ps.q.remove().e(), true);
        while (!ps.incoming.order.isEmpty()) evict(ps.incoming, ps.incoming.head());
        queues().streams.remove(st);
    }

    /** Drops every buffer (CLOSED); outstanding limiter tokens are revoked. */
    void releaseAll() {
        if (feedback != null) feedback.clear();
        if (queues == null) return;
        for (Limited token : queues().pending.values()) token.revoke();
        queues().limited.clear();
        queues().pending.clear();
        for (Incoming q : queues().longest) for (byte[] bytes : q.order.keySet()) releaseEntry(bytes, true);
        queues().longest.clear();
        queues().unopened.clear();
        queues().sessionQueue.clear();
        queues().receiveExpiry.clear();
        queues().expiring.clear();
        queues().held.clear();
        queues().recv.clear();
        for (SendFlow flow : queues().sending.values()) for (Out out : flow.queue) out.release();
        for (var queue : queues().copies.values()) for (Copy copy : queue) copy.release();
        queues().sending.clear();
        queues().copies.clear();
        sendCount = copyCount = 0;
        queuedBytes = copyBytes = 0;
        sendDeadline = Time.NEVER;
        queues().streams.clear();
        receivedBytes = 0;
        balances();
    }
}
