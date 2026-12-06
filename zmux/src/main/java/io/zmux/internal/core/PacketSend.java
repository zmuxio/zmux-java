package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.Capsule;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongSupplier;

/**
 * Each packet stream's FIFO capsule queue, its share of the stream's datagram budget,
 * and its send-side counters.
 * The try and the blocking write share the one queue, so stream bytes follow queue order. A
 * capsule is committed to the stream send buffer whole, by ownership transfer, only while the
 * stream holds at most one capsule unsent: everything else waits here, where try entries can be
 * dropped. Owner-only, except that an {@link Entry} may be withdrawn and counters read from any thread.
 */
public final class PacketSend {
    /** Indexes of {@link Counts#values}. */
    static final int SENT_DATAGRAMS = 0, SENT_CAPSULES = 1, TOO_LARGE = 2, LIMITED = 3, QUEUED_CAPSULES = 4,
            OVERFLOW = 5, DEADLINE = 6, CLOSED = 7, OTHER = 8, PENDING_BYTES = 9, COUNTERS = 10;

    /**
     * Send-side counters of one packet stream.
     *
     * @param pendingCapsuleBytes gauge: payload of queued capsules and of committed capsules not yet written
     * @param droppedOther local refusals of other causes (no native path, sequence exhausted)
     */
    public record Counters(long sentDatagrams, long sentCapsules, long droppedTooLarge, long droppedLimited,
                           long queuedCapsules, long droppedOverflow, long droppedDeadline, long droppedClosed,
                           long droppedOther, long pendingCapsuleBytes) {
        public static final Counters ZERO = new Counters(0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    /**
     * One packet of a packet stream, built by the caller before it reaches the owner. Its fate is
     * decided by one CAS: the owner queues it, takes it as a datagram, commits or removes it; the
     * caller may withdraw it first, and then it is never sent.
     */
    public static final class Entry {
        private static final int NEW = 0, QUEUED = 1, COMMITTED = 2, REMOVED = 3, DATAGRAM = 4, WITHDRAWN = 5;
        private final AtomicInteger state = new AtomicInteger();
        /** The encoded capsule: header, then payload; null for a finish marker. */
        final byte[] bytes;
        final long context;
        final int header, payload;
        final boolean evictable;
        private long order, deadline;
        private ReadBuf root;
        private Waiter waiter;
        private volatile CoreException error;

        private Entry(byte[] bytes, long context, int header, int payload, boolean evictable) {
            this.bytes = bytes; this.context = context; this.header = header; this.payload = payload; this.evictable = evictable;
        }

        /** Copies payload's remaining bytes (not consumed) into a capsule; evictable for a try write. */
        public static Entry packet(long context, ByteBuffer payload, boolean evictable) {
            int n = payload.remaining();
            int h = Capsule.datagramHeaderLength(context, n);
            byte[] b = new byte[h + n];
            Capsule.putDatagramHeader(b, 0, context, n);
            payload.get(payload.position(), b, h, n);
            return new Entry(b, context, h, n, evictable);
        }

        /** A marker committed once every entry before it was: its caller then finishes the sending part. */
        public static Entry finish() { return new Entry(null, 0, 0, 0, false); }

        /** The payload as a datagram would carry it. */
        public byte[] array() { return bytes; }
        public int offset() { return header; }
        public int length() { return payload; }

        /** Gives the entry up before the owner committed it; false once its fate was decided. */
        public boolean withdraw() {
            return state.compareAndSet(NEW, WITHDRAWN) || state.compareAndSet(QUEUED, WITHDRAWN);
        }

        public boolean committed() { return state.get() == COMMITTED; }
        public boolean queued() { return state.get() == QUEUED; }
        /** Removed by the owner; {@link #error()} says why. */
        public boolean removed() { return state.get() == REMOVED; }
        public boolean withdrawn() { return state.get() == WITHDRAWN; }
        public CoreException error() { return error; }

        /** The stream's admission order, shared with its datagrams. */
        long order() { return order; }

        /** Whether the entry still holds its charged backing (queued, not committed or dropped). */
        boolean holdsBacking() { return root != null; }

        /** The operation to wake when the entry is committed or removed; owner-only. */
        public void waiter(Waiter w) { waiter = w; }

        /** Claims the entry for the datagram form; false when it was withdrawn. */
        boolean takeAsDatagram() { return state.compareAndSet(NEW, DATAGRAM); }

        /** Whether this is a finish marker. */
        public boolean finishMarker() { return bytes == null; }
    }

    /** A packet stream's sending state; on its {@link Stream} from the first packet. */
    static final class Flow {
        final PacketSend owner;
        final Stream st;
        final ArrayDeque<Entry> queue = new ArrayDeque<>();
        /** Ends (stream offsets) and payloads of committed capsules not yet written. */
        private final ArrayDeque<long[]> committed = new ArrayDeque<>();
        private long queuedPayload, committedPayload;
        /** The largest capsule's encoded size: the bound of the committed, unsent bytes. */
        private int largest;
        private boolean dispatching;
        /** Read from any thread; kept apart from the owner-only fields above. */
        final Counts counts = new Counts();

        Flow(PacketSend owner, Stream st) { this.owner = owner; this.st = st; }

        /** The stream's sending state changed: commit what may go now. */
        void progress() { owner.dispatch(this); }

        /** This flow's charge to the stream's send budget: queued and committed unsent capsule payload. */
        long charge() {
            prune();
            return queuedPayload + committedPayload;
        }

        int entries() { return queue.size(); }

        /** The oldest queued try entry, or null. */
        Entry oldestEvictable() {
            for (Entry e : queue) if (e.evictable && e.state.get() == Entry.QUEUED) return e;
            return null;
        }

        void count(int counter) { counts.values.incrementAndGet(counter); }

        private void prune() {
            long sent = Math.max(st.snd.sent(), st.snd.q().base());
            while (!committed.isEmpty() && committed.peekFirst()[0] <= sent) committedPayload -= committed.pollFirst()[1];
            gauge();
        }

        private void gauge() { counts.values.set(PENDING_BYTES, queuedPayload + committedPayload); }

        Counters snapshot() { return counts.snapshot(); }
    }

    /** One flow's counters, written on the owner and read anywhere. */
    static final class Counts {
        final AtomicLongArray values = new AtomicLongArray(COUNTERS);

        Counters snapshot() {
            var c = values;
            return new Counters(c.get(SENT_DATAGRAMS), c.get(SENT_CAPSULES), c.get(TOO_LARGE), c.get(LIMITED),
                    c.get(QUEUED_CAPSULES), c.get(OVERFLOW), c.get(DEADLINE), c.get(CLOSED), c.get(OTHER), c.get(PENDING_BYTES));
        }
    }

    private final StreamSend send;
    private final SessionStats stats;
    private final Outbox outbox;
    private final LongSupplier clock;
    private final ArrayList<Flow> flows = new ArrayList<>(0);

    PacketSend(StreamSend send, SessionStats stats, Outbox outbox, LongSupplier clock) {
        this.send = send; this.stats = stats; this.outbox = outbox; this.clock = clock;
    }

    /** The counters of st as a packet stream; zero before its first packet. Any thread. */
    public static Counters counters(Stream st) {
        Flow f = st.packet();
        return f == null ? Counters.ZERO : f.snapshot();
    }

    /** st's flow, created at its first packet; maxPacket bounds the capsules it commits. */
    Flow flow(Stream st, int maxPacket) {
        Flow f = st.packet();
        if (f == null) {
            f = new Flow(this, st);
            st.packet(f);
            flows.add(f);
        }
        f.largest = Math.max(f.largest, Capsule.MAX_DATAGRAM_HEADER + maxPacket);
        return f;
    }

    /** Counts a synchronous refusal of a packet. */
    void refused(Flow f, CoreException e, boolean capsule) {
        switch (e.reason()) {
            case DATAGRAM_TOO_LARGE -> f.count(TOO_LARGE);
            case DATAGRAM_DROPPED -> {
                switch (e.datagramDrop()) {
                    case LIMITER -> f.count(LIMITED);
                    case DEADLINE -> {
                        f.count(DEADLINE);
                        if (capsule) stats.capsuleDropped(CoreException.DatagramDrop.DEADLINE);
                    }
                    case QUEUE_OVERFLOW -> f.count(OVERFLOW);
                    case FLOW_CLOSED -> f.count(CLOSED);
                    case NO_NATIVE_PATH, SEQUENCE_EXHAUSTED -> f.count(OTHER);
                    // Counted where they happen, never refused synchronously.
                    case CODEL, SIZE, CARRIER_REJECTED -> { }
                }
            }
            default -> {}
        }
    }

    /**
     * Queues a capsule (or a finish marker) behind f's entries after making room in the stream's
     * budget, and commits what may go now. The caller already evicted for this packet.
     */
    void queue(Flow f, Entry e, long deadline, long order) throws CoreException {
        Stream st = f.st;
        CoreException closed = send.writeError(st);
        if (closed != null) throw closed;
        if (!e.finishMarker()) {
            var root = new ReadBuf(ByteBuffer.wrap(e.bytes), null);
            if (!send.backing(st).reserveSlice(root)) {
                root.unref();
                f.count(OVERFLOW);
                stats.capsuleDropped(CoreException.DatagramDrop.QUEUE_OVERFLOW);
                throw CoreException.datagramDropped(CoreException.DatagramDrop.QUEUE_OVERFLOW);
            }
            e.root = root;
        }
        e.order = order;
        e.deadline = deadline;
        if (!e.state.compareAndSet(Entry.NEW, Entry.QUEUED)) {
            release(f, e);
            return;
        }
        f.queue.add(e);
        f.queuedPayload += e.payload;
        dispatch(f);
        if (e.queued() && !e.finishMarker()) f.count(QUEUED_CAPSULES);
        f.gauge();
    }

    /** Drops the oldest try entry to make room: counted as queue overflow. */
    void evict(Flow f, Entry e) {
        if (!e.state.compareAndSet(Entry.QUEUED, Entry.REMOVED)) return;
        e.error = CoreException.datagramDropped(CoreException.DatagramDrop.QUEUE_OVERFLOW);
        unlink(f, e);
        f.count(OVERFLOW);
        stats.capsuleDropped(CoreException.DatagramDrop.QUEUE_OVERFLOW);
    }

    /** A withdrawn entry leaves the queue (its caller cancelled before commit). */
    void purge(Stream st, Entry e) {
        Flow f = st.packet();
        if (f == null || !e.withdrawn() || !f.queue.contains(e)) return;
        unlink(f, e);
        dispatch(f);
    }

    private void unlink(Flow f, Entry e) {
        f.queue.remove(e);
        f.queuedPayload -= e.payload;
        release(f, e);
        f.gauge();
        outbox.wake(e.waiter);
    }

    private void release(Flow f, Entry e) {
        ReadBuf root = e.root;
        if (root == null) return;
        e.root = null;
        root.unref();
        send.backing(f.st).releaseSlice();
    }

    /**
     * Commits head entries while the stream holds no unsent bytes, or while the head fits in one
     * largest capsule with what is unsent and in the send buffer's room. Ends the queue when the
     * sending part can no longer take bytes.
     */
    void dispatch(Flow f) {
        if (f.dispatching) return;
        f.dispatching = true;
        try {
            Stream st = f.st;
            f.prune();
            CoreException closed = send.writeError(st);
            if (closed != null) {
                close(f, closed);
                return;
            }
            long now = clock.getAsLong();
            for (Entry h; (h = f.queue.peekFirst()) != null; ) {
                if (h.withdrawn()) { unlink(f, h); continue; }
                if (h.finishMarker()) {
                    if (!h.state.compareAndSet(Entry.QUEUED, Entry.COMMITTED)) continue;
                    f.queue.pollFirst();
                    outbox.wake(h.waiter); // every entry before it was committed: its caller finishes the part
                    continue;
                }
                if (h.deadline <= now) {
                    if (!h.state.compareAndSet(Entry.QUEUED, Entry.REMOVED)) continue;
                    h.error = CoreException.datagramDropped(CoreException.DatagramDrop.DEADLINE);
                    unlink(f, h);
                    f.count(DEADLINE);
                    stats.capsuleDropped(CoreException.DatagramDrop.DEADLINE);
                    continue;
                }
                long unsent = st.unsent();
                int length = h.bytes.length;
                if (unsent != 0 && (unsent + length > f.largest || send.sendRoom(st) < length)) break;
                if (!h.state.compareAndSet(Entry.QUEUED, Entry.COMMITTED)) continue;
                f.queue.pollFirst();
                f.queuedPayload -= h.payload;
                ReadBuf root = h.root;
                h.root = null;
                long end = send.commitCapsule(st, root);
                f.committed.add(new long[] {end, h.payload});
                f.committedPayload += h.payload;
                f.count(SENT_CAPSULES);
                stats.capsuleSent(h.payload);
                outbox.wake(h.waiter);
            }
        } finally {
            f.dispatching = false;
            f.gauge();
        }
    }

    /** Ends f's queue: try entries count as flow_closed, blocking ones report error. */
    private void close(Flow f, CoreException error) {
        for (Entry e; (e = f.queue.pollFirst()) != null; ) {
            f.queuedPayload -= e.payload;
            if (!e.state.compareAndSet(Entry.QUEUED, Entry.REMOVED)) { release(f, e); continue; }
            if (e.evictable) {
                e.error = CoreException.datagramDropped(CoreException.DatagramDrop.FLOW_CLOSED);
                f.count(CLOSED);
                stats.capsuleDropped(CoreException.DatagramDrop.FLOW_CLOSED);
            } else {
                e.error = error;
            }
            release(f, e);
            outbox.wake(e.waiter);
        }
        f.committed.clear();
        f.committedPayload = 0;
        f.gauge();
    }

    /** The session ended: every queue ends with error. */
    void closeAll(CoreException error) {
        for (Flow f : flows) close(f, error);
    }

    /** st is gone: its queue ends and the flow is forgotten (its counters stay readable). */
    void discarded(Stream st) {
        Flow f = st.packet();
        if (f == null) return;
        close(f, CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, st.tab.id())));
        flows.remove(f);
    }
}
