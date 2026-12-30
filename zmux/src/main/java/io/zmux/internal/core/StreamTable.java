package io.zmux.internal.core;

import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.Preamble;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.WireException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * The streams of one session: the table of live streams,
 * local and peer stream counts and credit, the accept queues, open and accept waiters,
 * provisional streams (opened before establishment), identifier allocation, opening by
 * peer frames, and discarding. Effects on the sending and receiving parts and on the
 * session go through {@link Port}.
 */
public final class StreamTable {
    /** What the table asks of the session. */
    interface Port {
        /** A control frame or stream data wants to be written. */
        void wantWrite();

        /** The session's terminal error, or null. */
        SessionError error();

        /** Both parameter blocks are exchanged: the local one written, the peer's processed. */
        boolean established();
        /** The peer's parameters were processed. */
        boolean peerKnown();
        boolean earlySending();

        /** The peer's parameters once established. */
        TransportParams peer();

        Features features();

        /** The session's role is the responder. */
        boolean responder();

        /** Resets the sending part with code (an application reset). */
        void reset(Stream st, long code);

        /** Resets the sending part with ZMUX_REJECTED. */
        void rejectSend(Stream st);

        /** Abandons the receiving part with code (STOP_SENDING). */
        void stopRecv(Stream st, long code);

        /** The stream was discarded: drop what other components keep for it. */
        void discarded(Stream st);

        void memoryCommand(Runnable command);

        /** The stream got its identifier. */
        void opened(Stream st);

        /** The last stream that held unread data after the peer's close was read or dropped. */
        void unreadDrained();
        void readAdvanced();
    }

    private static final class LocalCount {
        private volatile long next;
        // Pinned IDs and reservations (including opens in transit to this owner).
        private final java.util.concurrent.atomic.AtomicLong used = new java.util.concurrent.atomic.AtomicLong();
        private volatile long limit;
        private long blocked;
    }

    private static final class RemoteCount {
        private long opened;
        private long limit;
        private long target;
        private long paid;
        private long charged;
        private long floor;
        private long discarded;
        private boolean staged;
        private boolean activating;
        private long blockedSeen;
    }

    static long batch(long target, long window, boolean bidi) {
        long perWindow = Math.max(1, (window / 4) / (bidi ? 512 : 256));
        return Math.min(target, perWindow);
    }

    private final CoreConfig cfg;
    private final SessionStats stats;
    private final Outbox outbox;
    private final Lifecycle life;
    private final Datagrams dg;
    private final ConnFlow conn;
    private final StreamScheduler sched;
    private final ControlQueue ctl;
    /** What the first accept moves staged unidirectional credit to. */
    private long uniTarget;
    private final Port port;

    private final LongMap<Stream> streams = new LongMap<>(Stream[]::new, 1);
    private final LocalCount[] loc = {new LocalCount(), new LocalCount()};
    private final RemoteCount[] rem = {new RemoteCount(), new RemoteCount()};
    /** The accept queues by {@link Stream#typeIndex}; see {@link #acceptQ}. */
    private final ArrayDeque<Stream> acceptQ0 = new ArrayDeque<>(0), acceptQ1 = new ArrayDeque<>(0);
    private final WaitList[] acceptW = {new WaitList(), new WaitList()};
    private WaitList memoryOpen;
    private final WaitList[] openW = {new WaitList(), new WaitList()};
    private final java.util.LinkedHashSet<Stream> provisional = new java.util.LinkedHashSet<>();
    // Exact base-2^63 sum so a close can bring a saturated cap back into range.
    private long localWindowLow, localWindowHigh;
    private volatile boolean greaseFirst;

    StreamTable(CoreConfig cfg, SessionStats stats, Outbox outbox, Lifecycle life, Datagrams dg,
                ConnFlow conn, StreamScheduler sched, ControlQueue ctl, Port port,
                long desiredBidi, long desiredUni) {
        this.cfg = cfg;
        this.stats = stats;
        this.outbox = outbox;
        this.life = life;
        this.dg = dg;
        this.conn = conn;
        this.sched = sched;
        this.ctl = ctl;
        this.port = port;
        TransportParams l = cfg.local();
        rem[0].limit = l.maxStreamsBidi;
        rem[0].target = desiredBidi;
        rem[0].paid = l.maxStreamsBidi;
        rem[0].floor = l.maxStreamsBidi;
        rem[1].limit = l.maxStreamsUni;
        rem[1].target = desiredUni;
        rem[1].paid = l.maxStreamsUni;
        rem[1].floor = l.maxStreamsUni;
        for (RemoteCount count : rem) count.charged = count.paid;
        conn.bufferCap(bufferCap());
        rem[1].staged = cfg.stagedUni();
        uniTarget = cfg.uniTarget();
        greaseFirst = !cfg.test().enabled() || cfg.test().greaseTlv() != null;
    }

    // ---- queries ----

    Stream get(long id) { return streams.get(id); }

    Iterable<Stream> live() { return streams.values(); }

    /** Read-only traversal before the first frame pins a stream identifier. */
    java.util.Set<Stream> pendingId() { return provisional; }

    /** A copy of the streams without an identifier yet. */
    java.util.List<Stream> withoutId() { return new java.util.ArrayList<>(provisional); }

    /** Stable order for early encoding, which can pin provisional streams while walking the copy. */
    List<Stream> earlyBatchStreams() {
        var batch = new ArrayList<Stream>(count());
        live().forEach(batch::add);
        batch.addAll(provisional);
        return batch;
    }

    /** The streams the session holds, those without an identifier yet included. */
    int count() { return streams.size() + provisional.size(); }

    /** A copy of the live streams, for loops that may discard. */
    ArrayList<Stream> snapshot() { return streams.valuesSnapshot(); }

    /** Whether no stream, live or provisional, remains. */
    boolean isEmpty() { return streams.isEmpty() && provisional.isEmpty() && !openPending(); }

    /** The local streams, provisional ones last. */
    List<Stream> locals() {
        List<Stream> r = new ArrayList<>();
        for (Stream st : streams.values()) if (st.local) r.add(st);
        r.addAll(provisional);
        return r;
    }

    /** The peer's stream limit of type t. */
    long localLimit(int t) { return loc[t].limit; }

    /** The limit of type t advertised to the peer. */
    long remoteLimit(int t) { return rem[t].limit; }

    /** Whether STREAMS_BLOCKED of type t still reports the current limit. */
    boolean streamsBlockedAtLimit(int t) { return loc[t].blocked == loc[t].limit + 1; }

    /** The local streams of type t holding stream-count credit. */
    long reserved(int t) { return loc[t].used.get() - loc[t].next; }

    /** Whether a local stream of type t may take an identifier now. */
    boolean idAvailable(int t) { return loc[t].next < loc[t].limit; }

    static boolean isLocalId(long id, boolean responder) {
        return ((id & 1) == 1) == responder;
    }

    // ---- buffer accounting ----

    static final long SESSION_WINDOW_CAP_FLOOR = 96L << 20;

    /** max(session window cap, S). */
    private long bufferCap() {
        long c = cfg.connWindowCap() > 0 ? cfg.connWindowCap() : SESSION_WINDOW_CAP_FLOOR;
        TransportParams l = cfg.local();
        long s = addWindows(0, rem[0].paid, l.maxStreamDataBidiRemote);
        s = addWindows(s, rem[1].paid, l.maxStreamDataUni);
        s = localWindowHigh == 0 ? addWindows(s, 1, localWindowLow) : Long.MAX_VALUE;
        return Math.max(c, s);
    }

    void changeWindow(Stream st, long window) {
        localWindowChanged(st, st.rcv.window(), window);
        StreamRecv.changeWindow(st, window);
    }

    private void localWindowChanged(Stream st, long old, long window) {
        if (!st.local || !st.bidi || !st.idSet || old == window) return;
        long delta = window - old;
        long sum = localWindowLow + delta;
        if (sum < 0) localWindowHigh += delta > 0 ? 1 : -1;
        localWindowLow = sum & Long.MAX_VALUE;
        conn.bufferCap(bufferCap());
    }

    private static long addWindows(long total, long count, long window) {
        return count > 0 && window > (Long.MAX_VALUE - total) / count ? Long.MAX_VALUE : total + count * window;
    }

    /** Accounts n bytes stored in a stream buffer; the only function that raises the buffered count. */
    void bufAdd(long n) {
        conn.buffer(n);
    }

    /** Discard bytes whose arrival history remains live. */
    void bufSub(long n) {
        conn.retire(0, n);
    }

    // ---- the read drain after the peer's close ----

    /** Streams still awaiting acceptance or reading. A negative count disables the drain. */
    private int drainUnread = -1;

    private static boolean unread(Stream st) {
        if (!st.local && !st.accepted) return st.offered;
        if (!st.hasRecv || st.rcv.stopped()) return false;
        StreamRecv.RecvPart r = st.rcv;
        return r.pushOff() > r.readOff() || r.contiguous() > r.pushOff()
                || r.state() == Stream.RECV_RESET_RECVD
                || (r.finKnown() && !r.reset() && r.state() != Stream.RECV_DATA_READ && r.contiguous() >= r.finalSize());
    }

    /** Starts the drain after the peer's close: counts each queued or unread stream once. */
    void startDrain() {
        if (drainUnread >= 0) return;
        drainUnread = 0;
        for (Stream st : streams.values()) {
            st.drainUnread = unread(st);
            if (st.drainUnread) drainUnread++;
        }
    }

    /** Re-counts st after its data or reads changed; O(1) outside a drain. */
    void drainUpdate(Stream st) {
        if (drainUnread < 0) return;
        boolean u = !st.discarded && unread(st);
        if (u == st.drainUnread) return;
        st.drainUnread = u;
        drainUnread += u ? 1 : -1;
        if (drainUnread == 0) port.unreadDrained();
    }

    /** Whether the drain still waits for the application's reads. */
    boolean unreadHeld() { return drainUnread > 0; }

    /**
     * The session closes: streams the application never accepted are dropped with their
     * buffers, so that accept fails with the session's error and nothing waits for them.
     */
    void dropUnaccepted() {
        for (int t = 0; t < 2; t++) {
            ArrayDeque<Stream> q = acceptQ(t);
            for (Stream st; (st = q.poll()) != null; ) {
                st.offered = false;
                port.stopRecv(st, 0);
                drainUpdate(st);
                dg.dropStream(st);
            }
        }
    }

    // ---- establishment ----

    /** Applies the peer's stream limits. */
    void peerLimits(long bidi, long uni) {
        loc[0].limit = bidi;
        loc[1].limit = uni;
    }

    /** Sets every live stream's initial credit and window once parameters are known. */
    void applyPeerParamsAll() {
        openingCreditChanged();
        for (Stream st : streams.values()) {
            applyPeerParams(st);
            if (port.features().preamble() && st.local && st.hasSend && !st.opened && st.snd.preLen() == 0)
                finishPreamble(st);
        }
    }

    /** Sets the initial credit from the peer's parameters and the receive window from the local ones. */
    void applyPeerParams(Stream st) {
        if ((!port.peerKnown() && !port.earlySending()) || !st.idSet) return;
        TransportParams peer = port.peer();
        if (st.hasSend) {
            if (StreamSend.raiseCredit(st, !st.bidi ? peer.maxStreamDataUni : st.local ? peer.maxStreamDataBidiRemote : peer.maxStreamDataBidiLocal))
                sched.ensure(st);
        }
        if (st.hasRecv && st.rcv.window() == 0) {
            StreamRecv.initWindow(st, configuredInitialWindow(st));
            localWindowChanged(st, 0, st.rcv.window());
        }
    }

    /** The initial receive window the session's configuration gives st's receiving part. */
    private long configuredInitialWindow(Stream st) {
        TransportParams l = cfg.local();
        return !st.bidi ? l.maxStreamDataUni : st.local ? l.maxStreamDataBidiLocal : l.maxStreamDataBidiRemote;
    }

    // ---- held runtime settings: readable from any thread, never waiting ----

    /**
     * The send buffer the sending part holds: what the application set last, else the session's configured send
     * buffer, which the part copied when it was created and does not follow afterwards.
     */
    public long heldSendBuffer(Stream st) {
        long v = st.snd.limit();
        return v == 0 ? cfg.sendBuffer() : v;
    }

    /** Publish immediately to the producer and the loop, including concurrent setters. */
    public void holdSendBuffer(Stream st, long bytes) {
        st.snd.limit(StreamSend.bufferLimit(bytes));
    }

    /**
     * The receive window the receiving part holds, read once: what the application set last, else the configured
     * initial window and cap (0: automatic).
     */
    public HeldWindow heldWindow(Stream st) {
        HeldWindow w = st.heldWindow;
        return w != null ? w : new HeldWindow(configuredInitialWindow(st), cfg.streamWindowCap());
    }

    /** The receive window the application set: the initial and the cap are one value, so a reader never sees two settings mixed. */
    public record HeldWindow(long initial, long max) {}

    /**
     * Records the receive window the receiving part holds, as {@link StreamRecv#setReceiveWindow} applies it; any
     * thread. The arguments are valid ({@link StreamRecv#checkReceiveWindow}).
     */
    public void holdReceiveWindow(Stream st, long initial, long max) {
        st.heldWindow = new HeldWindow(initial, max);
    }

    /** The receive window last set, one read; null: never set. */
    public HeldWindow heldWindowSet(Stream st) { return st.heldWindow; }

    // ---- opening local streams ----

    /**
     * Opens a local stream. Once established it reserves stream-count credit and fails
     * with STREAM_LIMIT without it; before establishment the stream is provisional. It fails with MEMORY_BUDGET
     * when the memory budget cannot fund the stream now.
     */
    public Stream openStream(boolean bidi) throws CoreException { return openStream(bidi, null); }

    public Stream openStream(boolean bidi, Waiter request) throws CoreException {
        return admit(bidi, request, null);
    }

    private volatile boolean openingStopped;

    boolean openPending() { return reserved(0) + reserved(1) > provisional.size(); }

    public void registerOpen(Stream stream) {
        if (!stream.idSet) provisional.add(stream);
    }

    private void reservationReturned() {
        wakeOpeners();
        life.streamGone();
    }

    public void abandonOpen(Stream stream) {
        conn.materialize(stream.bidi, true, -1);
        stream.snd.backing().close(() -> conn.releaseStreams(1, stream.bidi, true));
    }

    void stopOpening() { openingStopped = true; }

    /** The caller owns the new stream until admission publishes it in the provisional set. */
    public Stream prepare(boolean bidi) { return new Stream(bidi, true); }

    public void tryOpen(Stream prepared) throws CoreException {
        var account = conn.receiveAccount();
        if (account == null) {
            admit(prepared.bidi, null, prepared);
            return;
        }
        // The slot and its send floor must be claimed together before teardown can close the account.
        if (!account.tryBeginSettlement()) {
            openCheck();
            throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
        }
        try {
            admit(prepared.bidi, null, prepared);
        } finally {
            account.endSettlement(null);
        }
    }

    /** Only the credit reservation is shared. The owner alone updates the provisional set. */
    private Stream admit(boolean bidi, Waiter request, Stream prepared) throws CoreException {
        openCheck();
        int t = Stream.typeIndex(bidi);
        var count = loc[t];
        while (true) {
            long used = count.used.get();
            if ((port.established() || port.earlySending()) && used >= count.limit) {
                if (prepared == null) markStreamsBlocked(t);
                throw CoreException.of(CoreException.Reason.STREAM_LIMIT);
            }
            if (count.used.compareAndSet(used, used + 1)) break;
        }
        try {
            openCheck();
            if (conn.reserveOpen(bidi, request) == 0) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
        } catch (CoreException failure) {
            count.used.decrementAndGet();
            if (prepared != null) port.memoryCommand(this::reservationReturned);
            throw failure;
        }
        Stream st = materialize(prepared == null ? prepare(bidi) : prepared);
        if (prepared == null) registerOpen(st);
        return st;
    }

    private void openCheck() throws CoreException {
        SessionError err = port.error();
        if (err != null) throw CoreException.session(err);
        if (openingStopped || life.goAwayReceived() || life.closeWhenDone()) throw CoreException.stream(StreamError.of(StreamError.Kind.GOING_AWAY, 0));
    }

    public boolean openImpossible(boolean bidi) { return conn.openImpossible(bidi); }

    /** Registers sig until credit for an open of this type may exist. */
    public void waitOpen(boolean bidi, Waiter sig) {
        openW[Stream.typeIndex(bidi)].add(sig);
    }

    void waitOpenMemory(boolean bidi, Waiter waiter, Runnable retry) {
        if (memoryOpen == null) memoryOpen = new WaitList();
        waiter.registeredAgain();
        memoryOpen.add(waiter);
        conn.waitOpen(bidi, waiter, retry);
    }

    public boolean openersWaiting(boolean bidi) {
        return !openW[Stream.typeIndex(bidi)].isEmpty();
    }

    /** Withdraws sig; when it was due to open, the next opener is woken instead. */
    public void cancelOpenWait(boolean bidi, Waiter sig) {
        if (memoryOpen != null && memoryOpen.remove(sig)) conn.withdraw(sig);
        int t = Stream.typeIndex(bidi);
        if (openW[t].remove(sig) && openRoom(t) && !openW[t].isEmpty()) openW[t].wakeFirst(outbox);
    }

    void wakeOpeners() {
        openingCreditChanged();
        for (int t = 0; t < 2; t++) {
            if (openRoom(t) && !openW[t].isEmpty()) openW[t].wakeFirst(outbox);
        }
    }

    /**
     * Whether the peer's stream count admits one more reservation: the limit counts
     * identifiers ever opened, so the allocated ones and the reserved ones are both below it.
     */
    private boolean openRoom(int t) { return loc[t].used.get() < loc[t].limit; }

    /** Wakes every open waiter (GOAWAY, shutdown). */
    void wakeOpenWaiters() {
        if (memoryOpen != null) memoryOpen.wakeEvery(outbox);
        for (int t = 0; t < 2; t++) openW[t].wakeAll(outbox);
    }

    /** An application close rejects accepts even while the output is still flushing. */
    public void wakeAcceptWaiters() {
        for (WaitList waiters : acceptW) waiters.wakeAll(outbox);
    }

    /** Wakes every open and accept waiter (close). */
    void wakeWaiters() {
        if (memoryOpen != null) memoryOpen.wakeEvery(outbox);
        for (int i = 0; i < 2; i++) {
            acceptW[i].wakeAll(outbox);
            openW[i].wakeAll(outbox);
        }
    }

    /** Applies MAX_STREAMS; false when it did not raise the limit. */
    boolean onMaxStreams(boolean bidi, long v) {
        int t = Stream.typeIndex(bidi);
        if (v <= loc[t].limit) return false;
        loc[t].limit = v;
        wakeOpeners();
        port.wantWrite();
        return true;
    }

    /** Queues STREAMS_BLOCKED once per limit. */
    public void markStreamsBlocked(int t) {
        if (!port.established()) return;
        LocalCount lc = loc[t];
        if (lc.blocked != lc.limit + 1) {
            lc.blocked = lc.limit + 1;
            ctl.wantStreamsBlocked(t);
            port.wantWrite();
        }
    }

    /** The stream credit st will open with; 0 while the peer may not admit it. */
    long openingCredit(Stream st) {
        LocalCount count = loc[Stream.typeIndex(st.bidi)];
        if ((!port.peerKnown() && !port.earlySending()) || count.used.get() > count.limit) return 0;
        TransportParams peer = port.peer();
        long window = st.bidi ? peer.maxStreamDataBidiRemote : peer.maxStreamDataUni;
        if (!port.features().preamble()) return window;
        Preamble.Tlv grease = greaseFirst ? grease() : null;
        return Math.max(0, window - preamble(st, grease).encodedSize());
    }

    private void openingCreditChanged() {
        for (Stream st : provisional) {
            if (!st.hasSend || !st.snd.backing().hasWait()) continue;
            st.snd.credit(openingCredit(st));
            st.snd.backing().credited();
        }
    }

    private static Preamble preamble(Stream st, Preamble.Tlv grease) {
        return st.pre != null ? st.pre.toPreamble(grease) : new Preamble(0, null, -1, false, false, List.of(), grease);
    }

    private Stream newStream(boolean bidi, boolean local) {
        return materialize(new Stream(bidi, local));
    }

    private Stream materialize(Stream st) {
        conn.materialize(st.bidi, st.local, 1);
        if (st.hasSend) st.snd.backing(conn.newBacking(st.snd, st.local));
        return st;
    }

    /** The ID that the next pin would allocate, without opening the stream. */
    long candidateId(Stream st) {
        return st.idSet ? st.id : Stream.streamId(loc[Stream.typeIndex(st.bidi)].next, st.bidi, port.responder());
    }

    private void finishPreamble(Stream st) {
        prependPreamble(st);
        ctl.allocated(st);
    }

    void allocId(Stream st) {
        if (port.features().preamble()) prependPreamble(st);
        int t = Stream.typeIndex(st.bidi);
        st.id = candidateId(st);
        stats.streamOpened(true);
        loc[t].next = (st.id >>> 2) + 1;
        st.idSet = true;
        provisional.remove(st);
        if (st.bidi) localWindowChanged(st, 0, st.rcv.window());
        streams.put(st.id, st);
        port.opened(st);
        applyPeerParams(st);
        if (port.features().preamble()) ctl.allocated(st);
    }

    private void prependPreamble(Stream st) {
        Preamble.Tlv grease = greaseFirst ? grease() : null;
        Preamble pre = preamble(st, grease);
        java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(pre.encodedSize());
        pre.encode(b);

        StreamSend.prependPreamble(st, b.array());
        conn.preamble(b.capacity());
        greaseFirst = false;
        conn.refresh(st);
        st.pre = null;
    }

    /**
     * The local bound of a preamble, whatever the peer allows. It stays within the record floor bound
     * ({@link TransportParams#MAX_PREAMBLE_SIZE}), so a preamble within it fits every pipe, now or later.
     */
    static final int MAX_PREAMBLE = 4096;
    /** The preamble bound before the peer's parameters. */
    static final int FLOOR_PREAMBLE = 1024;
    /** The session's GREASE TLV, chosen once before its first use; it goes in the first preamble sent. */
    private static final java.util.concurrent.atomic.AtomicReferenceFieldUpdater<StreamTable, Preamble.Tlv> GREASE =
            java.util.concurrent.atomic.AtomicReferenceFieldUpdater.newUpdater(StreamTable.class, Preamble.Tlv.class, "grease");
    private volatile Preamble.Tlv grease;
    /** Whether {@link #grease} is chosen; a chosen null means none. */
    private volatile boolean greaseChosen;

    private Preamble.Tlv grease() {
        if (!greaseChosen) {
            GREASE.compareAndSet(this, null, cfg.test().enabled() ? cfg.test().greaseTlv()
                    : new Preamble.Tlv(0x21 + 0x1fL * cfg.random().nextInt(1000), new byte[0]));
            greaseChosen = true;
        }
        return grease;
    }

    /**
     * The largest preamble a stream may send now: the peer's Maximum Preamble Size once its
     * parameters arrived, the assumed one while sending early (the floor), the
     * floor before either, and never above {@link #MAX_PREAMBLE}.
     */
    int preambleLimit() {
        long peerMax = port.peerKnown() ? port.peer().maxPreambleSize : FLOOR_PREAMBLE;
        if (peerMax <= 0) peerMax = FLOOR_PREAMBLE;
        // The offset-0 STREAM frame carries the whole preamble: within the record floor it fits every pipe, now or later.
        return (int) Math.min(peerMax, MAX_PREAMBLE);
    }


    /** Whether st's preamble, with the GREASE TLV it may carry, fits the bound now. */
    private boolean preambleFits(Stream st) {
        PreambleSpec ps = st.pre;
        if (ps == null) return true;
        return ps.toPreamble(greaseFirst ? grease() : null).encodedSize() <= preambleLimit();
    }

    /** Throws PREAMBLE_TOO_LARGE after undo when st's preamble no longer fits. */
    private void checkPreamble(Stream st, Runnable undo) throws CoreException {
        if (preambleFits(st)) return;
        undo.run();
        throw CoreException.preambleTooLarge(preambleLimit());
    }

    /**
     * Before a local stream takes its identifier: false when its preamble outgrew the bound
     * that holds now (the peer's parameters arrived below what was assumed). The stream then
     * fails locally, sending nothing; the session is unaffected.
     */
    boolean preambleAllowed(Stream st, StreamSend send) {
        if (!port.features().preamble() || preambleFits(st)) return true;
        StreamError e = new StreamError(StreamError.Kind.PREAMBLE_TOO_LARGE, -1, preambleLimit(), 0, false);
        StreamSend.error(st, e, false);
        send.cancelUnopened(st);
        if (st.hasRecv) StreamRecv.failUnopened(st, e);
        return false;
    }

    /** Returns the identifier, pinning it before the first frame. */
    public long pinId(Stream st) throws CoreException {
        if (st.idSet) return st.id;
        if (st.snd.cancelled()) throw CoreException.stream(st.snd.errState());
        if (!port.established()) throw CoreException.of(CoreException.Reason.NOT_ESTABLISHED);
        if (port.features().preamble() && !preambleFits(st)) throw CoreException.preambleTooLarge(preambleLimit());
        int t = Stream.typeIndex(st.bidi);
        if (!idAvailable(t)) {
            // Opened before the peer's limit was known: it waits for credit.
            markStreamsBlocked(t);
            throw CoreException.of(CoreException.Reason.STREAM_LIMIT);
        }
        allocId(st);
        st.pinned = true;
        sched.ensure(st);
        port.wantWrite();
        return st.id;
    }

    /**
     * Makes st's opening frame owed and returns the send offset covering what is buffered now;
     * {@link StreamSend#flushDone} tells when it was sent. Once established it pins the
     * identifier; before, the opening frame goes as soon as the stream may open (in early data
     * when in use). Data written before goes in the opening frame.
     */
    public long flush(Stream st) throws CoreException {
        if (!st.hasSend) throw CoreException.of(CoreException.Reason.INVALID);
        if (st.snd.errState() != null) throw CoreException.stream(st.snd.errState());
        if (port.error() != null) throw CoreException.session(port.error());
        if (!st.idSet) {
            if (port.established() && idAvailable(Stream.typeIndex(st.bidi))) pinId(st);
            else st.openWant = true;
        }
        sched.ensure(st);
        port.wantWrite();
        return st.snd.queueEnd();
    }

    /** Whether st's sending part has nothing written, not even FIN, and the stream is not opening: a flush would open it. */
    public boolean untouched(Stream st) {
        return st.hasSend && !st.idSet && !st.openWant && !st.snd.finWritten() && st.snd.queueEnd() == 0;
    }

    private java.util.function.Consumer<Stream> onDiscard;

    /** Detaches driver indexes when a stream leaves the table. */
    public void onDiscard(java.util.function.Consumer<Stream> listener) { onDiscard = listener; }

    /** A provisional stream that never emitted a frame is gone. */
    void unopenedGone(Stream st) {
        provisional.remove(st);
        st.endDatagrams();
        if (onDiscard != null) onDiscard.accept(st);
        life.streamGone();
    }

    /** Returns the stream-count reservation of a stream that never took an identifier. */
    void unreserve(Stream st) {
        int t = Stream.typeIndex(st.bidi);
        loc[t].used.decrementAndGet();
        retireBacking(st, () -> {
            conn.releaseStreams(1, st.bidi, true);
            wakeOpeners();
        });
    }

    private void beforeFirstFrame(Stream st) throws CoreException {
        if (!st.local || st.idSet || st.openWant) throw CoreException.of(CoreException.Reason.TOO_LATE);
        if (port.peerKnown() && !port.features().preamble()) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
    }

    /** Sets OPEN_INFO before the first frame. */
    public void setOpenInfo(Stream st, byte[] b) throws CoreException {
        beforeFirstFrame(st);
        PreambleSpec ps = preSpec(st);
        byte[] was = ps.openInfo;
        ps.openInfo = b.clone();
        checkPreamble(st, () -> ps.openInfo = was);
    }

    /** Adds an application TLV before the first frame. */
    public void addPreambleTlv(Stream st, long type, byte[] v) throws CoreException {
        if (!Preamble.isApplication(type)) throw CoreException.of(CoreException.Reason.INVALID);
        beforeFirstFrame(st);
        List<Preamble.Tlv> app = preSpec(st).app;
        app.add(new Preamble.Tlv(type, v.clone()));
        checkPreamble(st, () -> Seq.removeLast(app));
    }

    /** Marks the stream as a carrier before the first frame. */
    public void setPipeCarrier(Stream st) throws CoreException {
        beforeFirstFrame(st);
        PreambleSpec ps = preSpec(st);
        boolean was = ps.pipeCarrier;
        ps.pipeCarrier = true;
        checkPreamble(st, () -> ps.pipeCarrier = was);
    }

    /** The sending part's urgency as the scheduler applies it, on the loop. */
    public int urgency(Stream st) { return st.urgency; }

    /** Whether the sending part is incremental as the scheduler applies it, on the loop. */
    public boolean incremental(Stream st) { return st.incremental; }

    /**
     * The priority the sending part holds, from any thread, without waiting: the last one set by the application
     * ({@link #holdPriority}) or signalled by the peer, whichever came last. Packed as urgency * 2 + incremental.
     */
    public int heldPriority(Stream st) { return st.held; }

    /**
     * Records the priority the sending part holds; any thread. The scheduler uses it once {@link #applyHeldPriority}
     * ran on the loop.
     */
    public void holdPriority(Stream st, int urgency, boolean incremental) {
        st.held = Num.clamp(urgency, 0, 7) << 1 | (incremental ? 1 : 0);
    }

    /** Gives the scheduler the held priority; on the loop. Whatever was held last is applied, however many holds came first. */
    public void applyHeldPriority(Stream st) {
        int h = st.held;
        st.urgency = h >> 1;
        st.incremental = (h & 1) != 0;
        sched.reprioritize(st);
    }

    /** Sets local scheduling priority: holds and applies it; on the loop. */
    public void setPriority(Stream st, int urgency, boolean incremental) {
        holdPriority(st, urgency, incremental);
        applyHeldPriority(st);
    }

    /**
     * Requests a priority for the peer's sending part: the PRIORITY TLV before a local
     * stream's first frame, PRIORITY_UPDATE otherwise.
     */
    public void setPeerPriority(Stream st, int urgency, boolean incremental) throws CoreException {
        if (urgency < 0 || urgency > 7) throw CoreException.of(CoreException.Reason.INVALID);
        if (st.local && !st.idSet) {
            StreamTable.PreambleSpec ps = preSpec(st);
            int u = ps.urgency;
            boolean inc = ps.incremental;
            ps.urgency = urgency;
            ps.incremental = incremental;
            checkPreamble(st, () -> { ps.urgency = u; ps.incremental = inc; });
            return;
        }
        if (!port.features().priority()) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
        if (!st.bidi && st.local) throw CoreException.of(CoreException.Reason.INVALID);
        if (st.discarded) return;
        StreamSend.requestPriority(st, urgency, incremental);
        ctl.stream(st, ControlQueue.PRIORITY);
    }

    // ---- peer streams ----

    /**
     * Resolves the stream a frame references, opening peer streams implicitly; null for a discarded stream (a frame crossing the stream's end).
     */
    Stream lookup(long id, boolean opens) throws WireException {
        Stream found = streams.get(id);
        if (found != null) return found;
        long idx = id >>> 2;
        int t = Stream.typeIndex(Stream.isBidiId(id));
        boolean responder = port.responder();
        if (isLocalId(id, responder)) {
            if (idx >= loc[t].next) {
                throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "frame for an unopened local stream", "stream", id);
            }
            return null;
        }
        RemoteCount rc = rem[t];
        if (idx < rc.opened) return null;
        if (!opens) throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "frame in the wrong direction", "stream", id);
        if (idx >= rc.limit) {
            throw WireException.withDetails(TransportError.STREAM_LIMIT_ERROR, "stream opened beyond the limit",
                    "stream", id, "limit", rc.limit);
        }
        Stream last = null;
        for (long i = rc.opened; i <= idx; i++) {
            long nid = Stream.streamId(i, t == 0, !responder);
            Stream st = newStream(t == 0, false);
            st.id = nid;
            st.idSet = true;
            st.opened = true;
            streams.put(nid, st);
            port.opened(st);
            applyPeerParams(st);
            stats.streamOpened(false);
            if (life.goAwaySent() && i >= life.sentWater(t)) {
                stackReject(st);
            } else if (!port.features().preamble()) {
                offer(st);
            }
            last = st;
        }
        rc.opened = idx + 1;
        publishIncoming(t);
        return last;
    }

    /** The stream a received datagram flow names, null to drop it. */
    Stream flow(long id) throws WireException {
        if (!Stream.isBidiId(id)) throw WireException.protocol("datagram flow names a unidirectional stream");
        if (isLocalId(id, port.responder())) {
            if ((id >>> 2) >= loc[0].next) throw WireException.protocol("datagram flow names an unopened local stream");
        } else if ((id >>> 2) >= rem[0].limit) {
            throw WireException.protocol("datagram flow beyond the stream limit");
        }
        return streams.get(id);
    }

    /** Whether id names a bidirectional peer stream within the limit that has not been opened yet. */
    boolean unopenedPeer(long id) {
        if (!Stream.isBidiId(id) || isLocalId(id, port.responder())) return false;
        long idx = id >>> 2;
        return idx >= rem[0].opened && idx < rem[0].limit;
    }

    /** Applies STREAMS_BLOCKED; false when it repeats a reported value. */
    boolean onStreamsBlocked(boolean bidi, long v) throws WireException {
        int t = Stream.typeIndex(bidi);
        RemoteCount rc = rem[t];
        if (v > rc.limit) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "STREAMS_BLOCKED above the advertised limit", "value", v);
        }
        boolean repeat = v <= rc.blockedSeen && rc.blockedSeen > 0;
        rc.blockedSeen = Math.max(rc.blockedSeen, v);
        return !repeat;
    }

    /** Queues a peer stream for accept. */
    void offer(Stream st) {
        if (st.offered || st.stackReject) return;
        st.offered = true;
        int t = Stream.typeIndex(st.bidi);
        long idx = (st.id >>> 2) + 1;
        life.offered(t, idx);
        acceptQ(t).add(st);
        acceptW[t].wakeFirst(outbox);
    }

    /** Rejects a peer stream with ZMUX_REJECTED on both parts without offering it. */
    private void stackReject(Stream st) {
        st.stackReject = true;
        if (st.hasSend) port.rejectSend(st);
        port.stopRecv(st, TransportError.REJECTED);
    }

    /** Rejects the peer streams above the final GOAWAY watermarks that were never offered. */
    void rejectAboveWater() {
        for (Stream st : streams.valuesSnapshot()) {
            if (!st.local && !st.offered && !st.stackReject && (st.id >>> 2) >= life.sentWater(Stream.typeIndex(st.bidi))) {
                stackReject(st);
            }
        }
    }

    /** Pops an offered peer stream, or null; the first call for unidirectional streams raises staged credit. */
    public Stream acceptStream(boolean bidi) {
        int t = Stream.typeIndex(bidi);
        if (port.error() != null && drainUnread < 0) return null;
        if (!bidi && port.error() == null) unstageUni();
        Stream st = acceptQ(t).poll();
        if (st == null) return null;
        st.accepted = true;
        if (st.drainUnread) {
            port.readAdvanced();
            drainUpdate(st);
        }
        if (!acceptW[t].isEmpty() && !acceptQ(t).isEmpty()) acceptW[t].wakeFirst(outbox);
        return st;
    }

    /** Returns an accepted stream that no application took (its accept was cancelled) to the front of the queue. */
    public void unaccept(Stream st) {
        int t = Stream.typeIndex(st.bidi);
        if (port.error() != null && drainUnread < 0) {
            release(st);
            return;
        }
        st.accepted = false;
        acceptQ(t).addFirst(st);
        drainUpdate(st);
        acceptW[t].wakeFirst(outbox);
    }

    public void waitAccept(boolean bidi, Waiter sig) {
        int t = Stream.typeIndex(bidi);
        if (!bidi) unstageUni();
        acceptW[t].add(sig);
    }

    public void cancelAcceptWait(boolean bidi, Waiter sig) {
        int t = Stream.typeIndex(bidi);
        acceptW[t].remove(sig);
        if (!acceptW[t].isEmpty() && !acceptQ(t).isEmpty()) acceptW[t].wakeFirst(outbox);
    }

    /**
     * Raises the concurrency of the peer's streams to bidi and uni: MAX_STREAMS only grows, so a
     * value at or below the current concurrency changes nothing for its type. The slots of both
     * raises are reserved first, and neither type changes when the budget cannot cover them
     * (false). The new concurrency is kept when its streams
     * drain. While unidirectional credit is staged, uni raises the target the first accept moves
     * it to, and its slots stay reserved until then. After GOAWAY no credit is sent.
     */
    boolean raiseIncoming(long bidi, long uni) {
        if (life.goAwaySent() || port.error() != null) return true;
        long[] wanted = {bidi, uni};
        long[] extra = new long[2];
        for (int t = 0; t < 2; t++) {
            RemoteCount rc = rem[t];
            if (wanted[t] <= (rc.staged ? uniTarget : rc.target)) {
                wanted[t] = 0;
                continue;
            }
            extra[t] = Math.max(0, wanted[t] - rc.charged);
        }
        if (!conn.raiseSlots(extra[0], extra[1])) return false;
        for (int t = 0; t < 2; t++) {
            RemoteCount rc = rem[t];
            if (wanted[t] == 0) continue;
            rc.charged += extra[t];
            rc.floor = wanted[t];
            if (rc.staged) {
                uniTarget = wanted[t];
            } else {
                rc.target = wanted[t];
                rc.activating = false;
                settleIncoming(t, wanted[t]);
            }
        }
        return true;
    }

    /** Publishes the effective cumulative credit after any change to the target or released count. */
    private void publishIncoming(int type) {
        RemoteCount count = rem[type];
        long promised = count.limit - count.discarded;
        long maximum = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT - count.discarded;
        if (life.goAwaySent() || port.error() != null) {
            settleIncoming(type, promised);
            return;
        }
        long desired = count.paid;
        if (count.activating) {
            desired = count.target;
        } else if (count.limit - count.opened <= count.paid / 2) {
            desired = Math.min(count.target, count.paid + batch(count.target,
                    type == 0 ? cfg.local().maxStreamDataBidiRemote : cfg.local().maxStreamDataUni, type == 0));
        }
        settleIncoming(type, Num.clamp(desired, promised, maximum));
        if (count.activating && count.paid == count.target) {
            count.activating = false;
            count.floor = count.target;
        }
    }

    private void settleIncoming(int type, long target) {
        RemoteCount count = rem[type];
        // An issued limit is cumulative and irrevocable. Reclaim only slots retired below it.
        if (target > count.charged) count.charged += conn.reserveStreams(target - count.charged, type == 0, false);
        long paid = Math.min(target, count.charged);
        if (paid != count.paid) {
            count.paid = paid;
            conn.bufferCap(bufferCap());
        }
        long retain = life.goAwaySent() || port.error() != null ? count.paid : Math.max(count.paid, count.floor);
        long needed = retain;
        if (count.charged > needed) {
            conn.releaseStreams(count.charged - needed, type == 0, false);
            count.charged = needed;
        }
        long limit = count.discarded + count.paid;
        if (limit <= count.limit) return;
        count.limit = limit;
        ctl.wantMaxStreams(type);
        port.wantWrite();
    }

    void receiveRoom() {
        publishIncoming(0);
        publishIncoming(1);
        wakeOpeners();
    }

    /** Raises staged unidirectional credit on the first accept. */
    private void unstageUni() {
        RemoteCount rc = rem[1];
        if (!rc.staged) return;
        rc.staged = false;
        rc.activating = true;
        rc.target = uniTarget;
        publishIncoming(1);
    }

    // ---- release and discard ----

    /** Abandons any unfinished directions and drops datagrams nobody can read anymore. */
    public void release(Stream st) {
        if (st.hasSend && !st.snd.finWritten() && !st.snd.reset()) port.reset(st, TransportError.CANCELLED);
        if (st.hasRecv) port.stopRecv(st, 0);
        dg.dropStream(st);
    }

    /** Declines an accepted stream before reading. */
    public void reject(Stream st) {
        if (st.discarded) return;
        if (st.hasSend && !st.snd.reset()) port.rejectSend(st);
        if (st.hasRecv) port.stopRecv(st, TransportError.REJECTED);
    }

    /** Discards the stream's state when delivery and acknowledgement are complete, independently of handle lifetime. */
    void maybeDiscard(Stream st) {
        if (st.discarded) return;
        boolean sendDone = !st.hasSend || st.snd.state() == Stream.SEND_DATA_RECVD || st.snd.state() == Stream.SEND_RESET_RECVD;
        boolean recvDone = !st.hasRecv || st.rcv.state() == Stream.RECV_DATA_READ || st.rcv.state() == Stream.RECV_RESET_READ;
        // A flow stops admitting datagrams when the application ends both parts, even while FIN awaits its ACK.
        if ((recvDone || st.rcv.stopped()) && (sendDone || st.snd.finWritten() || st.snd.reset())) st.endDatagrams();
        if (!st.idSet || !sendDone || !recvDone) return;
        if (!st.local && !st.accepted && !st.stackReject && (st.offered || port.error() == null)) return;
        st.released(st.stats());
        st.discarded = true;
        drainUpdate(st);
        streams.remove(st.id);
        sched.remove(st);
        ctl.remove(st);
        port.discarded(st);
        if (onDiscard != null) onDiscard.accept(st);
        if (st.hasRecv) {
            long d = st.rcv.clearBuffer();
            if (d > 0) bufSub(d);
            st.rcv.discardHistory(conn);
        }
        if (st.hasRecv) localWindowChanged(st, st.rcv.window(), 0);
        int t = Stream.typeIndex(st.bidi);
        if (!st.local) {
            RemoteCount rc = rem[t];
            retireBacking(st, () -> {
                rc.discarded++;
                long promised = rc.limit - rc.discarded;
                long keep = rc.paid;
                if (rc.staged || life.goAwaySent() || port.error() != null) {
                    keep = promised;
                } else if (!rc.activating && keep > rc.floor && rc.opened - rc.discarded < (keep + 1) / 2) {
                    keep--;
                }
                settleIncoming(t, Num.clamp(keep, promised, io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT - rc.discarded));
            });
        } else {
            retireBacking(st, () -> {
                conn.releaseStreams(1, st.bidi, true);
                wakeOpeners();
            });
        }
        dg.endStream(st);
        life.streamGone();
    }

    private void retireBacking(Stream st, Runnable released) {
        if (st.hasRecv) StreamRecv.stopTuning(st);
        conn.materialize(st.bidi, st.local, -1);
        if (st.hasSend) st.snd.backing().close(() -> port.memoryCommand(released));
        else released.run();
    }

    // ---- session end ----

    /** Wakes every stream handle's waiters, provisional ones included (they can wait before their first frame). */
    void wakeObservers() {
        for (Stream st : streams.values()) wakeObservers(st);
        for (Stream st : provisional) wakeObservers(st);
    }

    void wakeObservers(Stream st) {
        outbox.wake(st.rcv.rsig());
        StreamSend.wakeAll(outbox, st);
        dg.wakeStream(st);
    }

    /** Drops every stream buffer (CLOSED). */
    void releaseBuffers() {
        drainUnread = -1;
        for (Stream st : streams.valuesSnapshot()) {
            releaseBuffers(st);
            if (!st.local && !st.accepted) streams.remove(st.id);
        }
        for (Stream st : provisional) releaseBuffers(st);
    }

    private void releaseBuffers(Stream st) {
        st.drainUnread = false;
        if (st.released() == null) st.released(st.stats());
        if (st.hasRecv) StreamRecv.releaseBuffer(st);
        if (st.hasSend) {
            st.snd.dropQueue();
            st.snd.backing().close(() -> {});
            conn.refresh(st);
        }
    }

    /** The local preamble of a stream opened with one; written only here. */
    static final class PreambleSpec {
        private byte[] openInfo;
        private int urgency = -1;
        private boolean incremental;
        private boolean pipeCarrier;
        private final List<Preamble.Tlv> app = new ArrayList<>(0);

        Preamble toPreamble(Preamble.Tlv grease) {
            return new Preamble(0, openInfo, urgency, incremental, pipeCarrier, List.copyOf(app), grease);
        }
    }

    /** st's local preamble, created on first use. */
    private static PreambleSpec preSpec(Stream st) {
        if (st.pre == null) st.pre = new PreambleSpec();
        return st.pre;
    }

    /** The stream became known to the peer: peer-opened, or its first frame went out. */
    void markOpened(Stream st) {
        if (st.opened) return;
        st.opened = true;
    }

    /** The carrier discarded the opening frame; the stream keeps its identifier. */
    void reopenAfterEarlyData(Stream st) {
        st.openWant |= st.opened;
        st.opened = false;
    }

    /** The priority the peer put in st's preamble. */
    void preamblePriority(Stream st, int urgency, boolean incremental) {
        holdPriority(st, urgency, incremental);
        st.urgency = urgency;
        st.incremental = incremental;
    }

    /** Applies the peer's PRIORITY_UPDATE unless an equal or newer one was applied; false for a stale one. */
    boolean applyPeerPriority(Stream st, long seq, int urgency, boolean incremental) {
        if (seq <= st.prioSeqApplied && (seq > 0 || st.prioApplied)) return false;
        st.prioSeqApplied = seq;
        st.prioApplied = true;
        setPriority(st, urgency, incremental);
        return true;
    }

    private ArrayDeque<Stream> acceptQ(int t) { return t == 0 ? acceptQ0 : acceptQ1; }
}
