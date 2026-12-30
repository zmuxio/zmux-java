package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.util.Bufs;
import io.zmux.internal.util.Seq;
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
 * capsule commits its order once, then stages as much as the stream can fund.
 * A committed suffix stays in the FIFO and cannot be evicted. Owner-only, except that an {@link Entry} may be withdrawn and counters read from any thread.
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
        /** Borrowed until the owner has a grant, or until cancellation. */
        private ByteBuffer source;
        final long context;
        final int header, payload;
        final boolean evictable;
        private long order, deadline;
        private ReadBuf root;
        private Waiter waiter;
        private volatile CoreException error;

        private Entry(ByteBuffer source, long context, int header, int payload, boolean evictable) {
            this.source = source;
            this.context = context;
            this.header = header;
            this.payload = payload;
            this.evictable = evictable;
        }

        public static Entry packet(long context, ByteBuffer payload, boolean evictable) {
            int n = payload.remaining();
            return new Entry(payload.duplicate(), context, Capsule.datagramHeaderLength(context, n), n, evictable);
        }

        /** One grant and one array for either representation. No queue is touched on denial. */
        boolean capture(Datagrams dg, boolean capsule) throws CoreException {
            root = dg.packetRoot(header + payload, !evictable, capsule);
            if (root == null) return false;
            byte[] bytes = root.data().array();
            Capsule.putDatagramHeader(bytes, 0, context, payload);
            Bufs.get(source, source.position(), bytes, header, payload);
            source = null;
            return true;
        }

        ReadBuf takeRoot() {
            ReadBuf captured = root;
            root = null;
            return captured;
        }

        /** A marker committed once every entry before it was: its caller then finishes the sending part. */
        public static Entry finish() { return new Entry(null, 0, 0, 0, false); }

        public int length() { return payload; }

        /** Release a funded entry that never reached the core queue. */
        public void discard() { release(this); }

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
        public boolean holdsBacking() { return root != null; }

        /** The operation to wake when the entry is committed or removed; owner-only. */
        public void waiter(Waiter w) { waiter = w; }

        /** Claims the entry for the datagram form; false when it was withdrawn. */
        boolean takeAsDatagram() { return state.compareAndSet(NEW, DATAGRAM); }

        /** Whether this is a finish marker. */
        public boolean finishMarker() { return header == 0; }
    }

    /** A packet stream's sending state; on its {@link Stream} from the first packet. */
    static final class Flow extends Waiter {
        final PacketSend owner;
        final Stream st;
        final ArrayDeque<Entry> queue = new ArrayDeque<>();
        /** Ends (stream offsets) and payloads of committed capsules not yet written. */
        private final ArrayDeque<long[]> committed = new ArrayDeque<>();
        private long queuedPayload, committedPayload;
        private Entry staging;
        private int staged;

        boolean staging() { return staging != null; }
        private boolean waitingRoom;

        boolean waitingRoom() { return waitingRoom; }
        void waitingRoom(boolean value) { waitingRoom = value; }

        @Override public void wake() {
            if (waitingRoom) progress();
        }
        /** The largest capsule's encoded size: the bound of the committed, unsent bytes. */
        private int largest;
        private boolean dispatching;
        /** Its index in {@link PacketSend#flows}; -1 while it holds nothing. */
        private int listed = -1;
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

        int entries() { return queue.size() + committed.size(); }

        /** The oldest queued try entry, or null. */
        Entry oldestEvictable() {
            for (Entry e : queue) if (e.evictable && e.state.get() == Entry.QUEUED) return e;
            return null;
        }

        void count(int counter) { counts.values.incrementAndGet(counter); }

        private void prune() {
            long sent = Math.max(st.snd.sent(), st.snd.queueBase()) - st.snd.preLen();
            while (!committed.isEmpty() && committed.peekFirst()[0] <= sent) {
                long n = committed.pollFirst()[1];
                committedPayload -= n;
                owner.datagrams.releaseCapsule(n);
            }
            if (!committed.isEmpty()) {
                long[] head = committed.peekFirst();
                long consumed = head[1] - Math.min(head[1], head[0] - sent);
                if (consumed > 0) {
                    head[1] -= consumed;
                    committedPayload -= consumed;
                    owner.datagrams.releaseCapsulePayload(consumed);
                }
            }
            settle();
        }

        /** After a change of what the flow holds: its gauge, and its place among the owner's flows. */
        private void settle() {
            counts.values.set(PENDING_BYTES, queuedPayload + committedPayload);
            owner.list(this);
        }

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
    /** The flows that hold entries: an idle or ended stream leaves no reference here. */
    private final ArrayList<Flow> flows = new ArrayList<>();

    private final Datagrams datagrams;

    PacketSend(StreamSend send, SessionStats stats, Outbox outbox, LongSupplier clock, Datagrams datagrams) {
        this.datagrams = datagrams;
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
        }
        f.largest = Math.max(f.largest, Capsule.MAX_DATAGRAM_HEADER + maxPacket);
        return f;
    }

    /** Keeps f among the flows while it holds entries. */
    private void list(Flow f) {
        boolean holds = !f.queue.isEmpty() || f.staging != null || !f.committed.isEmpty();
        if (holds == f.listed >= 0) return;
        if (holds) {
            f.listed = flows.size();
            flows.add(f);
            return;
        }
        Flow last = Seq.removeLast(flows);
        if (last != f) {
            flows.set(f.listed, last);
            last.listed = f.listed;
        }
        f.listed = -1;
    }

    /** How many flows hold entries. */
    int listed() { return flows.size(); }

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
     * budget, and commits what may go now. Reserve backing before evicting anything.
     */
    void queue(Flow f, Entry e, long deadline, long order) throws CoreException {
        Stream st = f.st;
        CoreException closed = send.writeError(st);
        if (closed != null) throw closed;
        e.order = order;
        e.deadline = deadline;
        if (!e.state.compareAndSet(Entry.NEW, Entry.QUEUED)) {
            release(e);
            return;
        }
        if (!e.finishMarker()) datagrams.admitCapsule(f, e);
        f.queue.add(e);
        f.queuedPayload += e.payload;
        list(f);
        dispatch(f);
        if (e.queued() && !e.finishMarker()) f.count(QUEUED_CAPSULES);
        f.settle();
    }

    /** Drops the oldest try entry to make room: counted as queue overflow. */
    void evict(Flow f, Entry e) {
        if (!e.state.compareAndSet(Entry.QUEUED, Entry.REMOVED)) {
            if (e.withdrawn()) unlink(f, e);
            return;
        }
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
        if (!e.finishMarker()) datagrams.removeCapsule(e);
        f.queuedPayload -= e.payload;
        release(e);
        f.settle();
        outbox.wake(e.waiter);
    }

    private static void release(Entry e) {
        ReadBuf root = e.root;
        if (root == null) return;
        e.root = null;
        root.unref();
    }

    /** A committed capsule owns the byte order until the entire suffix has been staged. */
    private boolean stage(Flow f, int grant) {
        Entry entry = f.staging;
        int remaining = (entry.header + entry.payload) - f.staged;
        int n = grant > 0 ? grant : send.reserveCapsule(f, remaining, 1);
        if (n == 0) return false;
        send.stageCapsule(f.st, entry.root, f.staged, n);
        f.staged += n;
        if (n < remaining) {
            send.waitCapsule(f, remaining - n, 1);
            return false;
        }
        entry.root.unref();
        entry.root = null;
        f.staging = null;
        f.staged = 0;
        return true;
    }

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
            if (f.staging != null && !stage(f, 0)) return;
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
                int length = h.header + h.payload;
                if (unsent != 0 && unsent + length > f.largest) {
                    send.cancelCapsuleWait(f);
                    break;
                }
                int grant = send.reserveCapsule(f, length, unsent == 0 ? 1 : length);
                if (grant == 0) break;
                if (!h.state.compareAndSet(Entry.QUEUED, Entry.COMMITTED)) {
                    send.settle(st, 0, grant, true);
                    continue;
                }
                f.queue.pollFirst();
                datagrams.protectCapsule(h);
                f.queuedPayload -= h.payload;
                f.staging = h;
                long end = st.snd.queueEnd() - st.snd.preLen() + length;
                f.committed.add(new long[] {end, h.payload});
                f.committedPayload += h.payload;
                f.count(SENT_CAPSULES);
                stats.capsuleSent(h.payload);
                outbox.wake(h.waiter);
                if (!stage(f, grant)) break;
            }
        } finally {
            if (f.staging == null && f.queue.isEmpty()) send.cancelCapsuleWait(f);
            f.dispatching = false;
            f.settle();
        }
    }

    /** Ends f's queue: try entries count as flow_closed, blocking ones report error. */
    private void close(Flow f, CoreException error) {
        send.cancelCapsuleWait(f);
        for (Entry e; (e = f.queue.pollFirst()) != null; ) {
            if (!e.finishMarker()) datagrams.removeCapsule(e);
            f.queuedPayload -= e.payload;
            if (!e.state.compareAndSet(Entry.QUEUED, Entry.REMOVED)) { release(e); continue; }
            if (e.evictable) {
                e.error = CoreException.datagramDropped(CoreException.DatagramDrop.FLOW_CLOSED);
                f.count(CLOSED);
                stats.capsuleDropped(CoreException.DatagramDrop.FLOW_CLOSED);
            } else {
                e.error = error;
            }
            release(e);
            outbox.wake(e.waiter);
        }
        if (f.staging != null) {
            release(f.staging);
            f.staging = null;
            f.staged = 0;
        }
        while (!f.committed.isEmpty()) datagrams.releaseCapsule(f.committed.removeFirst()[1]);
        f.committedPayload = 0;
        f.settle();
    }

    /** The session ended: every queue ends with error. */
    void closeAll(CoreException error) {
        while (!flows.isEmpty()) close(Seq.last(flows), error);
    }

    /** st is gone: its queue ends (its counters stay readable). */
    void discarded(Stream st) {
        Flow f = st.packet();
        if (f == null) return;
        close(f, CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, st.id)));
    }
}
