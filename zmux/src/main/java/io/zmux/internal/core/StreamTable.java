package io.zmux.internal.core;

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

        /** Whether the peer's parameters arrived. */
        boolean established();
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
    }

    private static final class LocalCount {
        private long next;
        private long reserved;
        private long limit;
        private long blocked;
    }

    private static final class RemoteCount {
        private long opened;
        private long limit;
        private long initial;
        private long paid;
        private long discarded;
        private boolean staged;
        private long blockedSeen;
    }

    /** Keep idle prepaid bidirectional slots within one MiB per bounded session. */
    static long initialBatch(boolean multipath) {
        return (1L << 20) / (ReceiveLayout.STREAM_CHARGE + ConnFlow.sendFloor(multipath));
    }
    private final boolean incrementalCredit;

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

    private final LongMap<Stream> streams = new LongMap<>();
    private final LocalCount[] loc = {new LocalCount(), new LocalCount()};
    private final RemoteCount[] rem = {new RemoteCount(), new RemoteCount()};
    @SuppressWarnings("unchecked") // Java has no generic array creation; both elements are ArrayDeque<Stream>
    private final ArrayDeque<Stream>[] acceptQ = (ArrayDeque<Stream>[]) new ArrayDeque<?>[] {new ArrayDeque<Stream>(0), new ArrayDeque<Stream>(0)};
    private final WaitList[] acceptW = {new WaitList(), new WaitList()};
    private final WaitList[] openW = {new WaitList(), new WaitList()};
    private final java.util.LinkedHashSet<Stream> provisional = new java.util.LinkedHashSet<>();
    private long openLocalBidiRecv;
    private boolean greaseFirst;

    StreamTable(CoreConfig cfg, SessionStats stats, Outbox outbox, Lifecycle life, Datagrams dg,
                ConnFlow conn, StreamScheduler sched, ControlQueue ctl, Port port,
                long desiredBidi, long desiredUni, boolean incrementalCredit) {
        this.cfg = cfg;
        this.incrementalCredit = incrementalCredit;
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
        rem[0].initial = desiredBidi;
        rem[0].paid = l.maxStreamsBidi;
        rem[1].limit = l.maxStreamsUni;
        rem[1].initial = desiredUni;
        rem[1].paid = l.maxStreamsUni;
        rem[1].staged = cfg.stagedUni();
        uniTarget = cfg.uniTarget();
        greaseFirst = !cfg.test().enabled() || cfg.test().greaseTlv() != null;
    }

    // ---- queries ----

    Stream get(long id) { return streams.get(id); }

    Iterable<Stream> live() { return streams.values(); }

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
    boolean isEmpty() { return streams.isEmpty() && provisional.isEmpty(); }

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
    long reserved(int t) { return loc[t].reserved; }

    /** Whether a local stream of type t may take an identifier now. */
    boolean idAvailable(int t) { return loc[t].next < loc[t].limit; }

    static boolean isLocalId(long id, boolean responder) {
        return ((id & 1) == 1) == responder;
    }

    // ---- buffer accounting ----

    static final long SESSION_WINDOW_CAP_FLOOR = 96L << 20;

    /** max(session window cap, S). */
    long bufferCap() {
        long c = cfg.connWindowCap() > 0 ? cfg.connWindowCap() : SESSION_WINDOW_CAP_FLOOR;
        TransportParams l = cfg.local();
        long s = rem[0].paid * l.maxStreamDataBidiRemote + rem[1].paid * l.maxStreamDataUni
                + openLocalBidiRecv * l.maxStreamDataBidiLocal;
        return Math.max(c, s);
    }

    /** Accounts n bytes stored in a stream buffer; the only function that raises the buffered count. */
    void bufAdd(long n) {
        if (n != 0) conn.buffer(n, bufferCap(), conn.underPressure());
    }

    /** Accounts n buffered bytes consumed; the only function that lowers the buffered count. */
    void bufSub(long n) {
        if (n == 0) return;
        conn.unbuffer(n, bufferCap(), conn.underPressure());
    }

    // ---- the read drain after the peer's close ----

    /** Streams the application holds with unread data while the session drains them; -1: no drain. */
    private int drainUnread = -1;

    /**
     * Whether st, which the application holds (opened or accepted), has data or an end it has not
     * read: readable in the buffer, pushed to its receive lane and not yet consumed there, or its
     * finish or reset, received and not yet reported to the application (the read drain runs up to
     * the end of stream, SPEC.md Section 6.5).
     */
    private static boolean unread(Stream st) {
        if (!st.hasRecv || st.rcv.stopped() || (!st.local && !st.tab.accepted)) return false;
        StreamRecv.RecvPart r = st.rcv;
        return r.pushOff() > r.readOff() || r.buf().contiguous(r.pushOff()) > r.pushOff()
                || r.state() == Stream.RECV_RESET_RECVD
                || (r.finKnown() && !r.reset() && r.state() != Stream.RECV_DATA_READ && r.buf().contiguous(r.pushOff()) >= r.finalSize());
    }

    /** Starts the drain after the peer's close: counts the held streams with unread data, once. */
    void startDrain() {
        if (drainUnread >= 0) return;
        drainUnread = 0;
        for (Stream st : streams.values()) {
            st.tab.drainUnread = unread(st);
            if (st.tab.drainUnread) drainUnread++;
        }
    }

    /** Re-counts st after its data or reads changed; O(1) outside a drain. */
    void drainUpdate(Stream st) {
        if (drainUnread < 0) return;
        boolean u = !st.tab.discarded && unread(st);
        if (u == st.tab.drainUnread) return;
        st.tab.drainUnread = u;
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
        for (ArrayDeque<Stream> q : acceptQ) {
            for (Stream st; (st = q.poll()) != null; ) {
                if (st.hasRecv) {
                    long d = st.rcv.buf().clear() + (st.rcv.pushOff() - st.rcv.readOff());
                    if (d > 0) bufSub(d);
                    StreamRecv.releaseBuffer(st);
                }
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
        for (Stream st : streams.values()) {
            applyPeerParams(st);
            if (port.features().preamble() && st.local && st.hasSend && !st.tab.opened && st.snd.preLen() == 0)
                prependPreamble(st);
        }
    }

    /** Sets the initial credit from the peer's parameters and the receive window from the local ones. */
    void applyPeerParams(Stream st) {
        if ((!port.established() && !port.earlySending()) || !st.tab.idSet) return;
        TransportParams peer = port.peer();
        if (st.hasSend) {
            if (StreamSend.raiseCredit(st, !st.bidi ? peer.maxStreamDataUni : st.local ? peer.maxStreamDataBidiRemote : peer.maxStreamDataBidiLocal))
                sched.ensure(st);
        }
        if (st.hasRecv && st.rcv.window() == 0) {
            StreamRecv.initWindow(st, configuredInitialWindow(st));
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
        long v = st.tab.heldSendBuffer;
        return v < 0 ? cfg.sendBuffer() : v;
    }

    /**
     * Records the send buffer the sending part holds; any thread. {@link Session#applyHeldSendBuffer} then applies
     * on the loop whatever was held last.
     */
    public void holdSendBuffer(Stream st, long bytes) {
        st.tab.heldSendBuffer = StreamSend.bufferLimit(bytes);
    }

    /** The send buffer last set, one read; negative: never set. */
    public long heldSendBufferSet(Stream st) { return st.tab.heldSendBuffer; }

    /**
     * The receive window the receiving part holds, read once: what the application set last, else the configured
     * initial window and cap (0: automatic).
     */
    public HeldWindow heldWindow(Stream st) {
        HeldWindow w = st.tab.heldWindow;
        return w != null ? w : new HeldWindow(configuredInitialWindow(st), cfg.streamWindowCap());
    }

    /** The receive window the application set: the initial and the cap are one value, so a reader never sees two settings mixed. */
    public record HeldWindow(long initial, long max) {}

    /**
     * Records the receive window the receiving part holds, as {@link StreamRecv#setReceiveWindow} applies it; any
     * thread. The arguments are valid ({@link StreamRecv#checkReceiveWindow}).
     */
    public void holdReceiveWindow(Stream st, long initial, long max) {
        st.tab.heldWindow = new HeldWindow(initial, max);
    }

    /** The receive window last set, one read; null: never set. */
    public HeldWindow heldWindowSet(Stream st) { return st.tab.heldWindow; }

    // ---- opening local streams ----

    /**
     * Opens a local stream. Once established it reserves stream-count credit and fails
     * with STREAM_LIMIT without it; before establishment the stream is provisional. It fails with MEMORY_BUDGET
     * when the memory budget cannot fund the stream now.
     */
    public Stream openStream(boolean bidi) throws CoreException {
        openCheck();
        int t = Stream.typeIndex(bidi);
        if ((port.established() || port.earlySending()) && !openRoom(t)) {
            markStreamsBlocked(t);
            throw CoreException.of(CoreException.Reason.STREAM_LIMIT);
        }
        // The budget's next release wakes a waiting opener (receiveRoom).
        if (conn.reserveStreams(1, bidi, true) == 0) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
        loc[t].reserved++;
        Stream st = newStream(bidi, true);
        provisional.add(st);
        stats.streamOpened(true);
        return st;
    }

    private void openCheck() throws CoreException {
        SessionError err = port.error();
        if (err != null) throw CoreException.session(err);
        if (life.goAwayReceived() || life.closeWhenDone()) throw CoreException.stream(StreamError.of(StreamError.Kind.GOING_AWAY, 0));
    }

    /** Registers sig until credit for an open of this type may exist. */
    public void waitOpen(boolean bidi, Waiter sig) {
        openW[Stream.typeIndex(bidi)].add(sig);
    }

    public boolean openersWaiting(boolean bidi) {
        return !openW[Stream.typeIndex(bidi)].isEmpty();
    }

    /** Withdraws sig; when it was due to open, the next opener is woken instead. */
    public void cancelOpenWait(boolean bidi, Waiter sig) {
        int t = Stream.typeIndex(bidi);
        if (openW[t].remove(sig) && openRoom(t) && !openW[t].isEmpty()) openW[t].wakeFirst(outbox);
    }

    void wakeOpeners() {
        for (int t = 0; t < 2; t++) {
            if (openRoom(t) && !openW[t].isEmpty()) openW[t].wakeFirst(outbox);
        }
    }

    /**
     * Whether the peer's stream count admits one more reservation: the limit counts
     * identifiers ever opened, so the allocated ones and the reserved ones are both below it.
     */
    private boolean openRoom(int t) { return loc[t].next + loc[t].reserved < loc[t].limit; }

    /** Wakes every open waiter (GOAWAY, shutdown). */
    void wakeOpenWaiters() {
        for (int t = 0; t < 2; t++) openW[t].wakeAll(outbox);
    }

    /** Wakes every open and accept waiter (close). */
    void wakeWaiters() {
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
    void markStreamsBlocked(int t) {
        if (!port.established()) return;
        LocalCount lc = loc[t];
        if (lc.blocked != lc.limit + 1) {
            lc.blocked = lc.limit + 1;
            ctl.wantStreamsBlocked(t);
            port.wantWrite();
        }
    }

    private Stream newStream(boolean bidi, boolean local) {
        var st = new Stream(bidi, local);
        if (st.hasSend) st.snd.q().backing(conn.newBacking());
        return st;
    }

    /** The ID that the next pin would allocate, without opening the stream. */
    long candidateId(Stream st) {
        return st.tab.idSet ? st.tab.id : Stream.streamId(loc[Stream.typeIndex(st.bidi)].next, st.bidi, port.responder());
    }

    /** Gives a local stream its identifier. */
    void allocId(Stream st) {
        int t = Stream.typeIndex(st.bidi);
        st.tab.id = candidateId(st);
        loc[t].next++;
        st.tab.idSet = true;
        if (provisional.remove(st) && loc[t].reserved > 0) loc[t].reserved--;
        if (st.bidi) openLocalBidiRecv++;
        streams.put(st.tab.id, st);
        port.opened(st);
        applyPeerParams(st);
        if (port.features().preamble()) prependPreamble(st);
    }

    private void prependPreamble(Stream st) {
        Preamble.Tlv grease = null;
        if (greaseFirst) {
            greaseFirst = false;
            grease = grease();
        }
        Preamble pre = st.tab.pre != null ? st.tab.pre.toPreamble(grease) : new Preamble(0, null, -1, false, false, List.of(), grease);
        java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(pre.encodedSize());
        pre.encode(b);
        long h = st.heldClass();
        StreamSend.prependPreamble(st, b.array());
        conn.held(h, st.heldAfter());
        st.tab.pre = null;
        ctl.allocated(st);
    }

    /**
     * The local bound of a preamble, whatever the peer allows. It stays within the record floor bound
     * ({@link TransportParams#MAX_PREAMBLE_SIZE}), so a preamble within it fits every pipe, now or later.
     */
    static final int MAX_PREAMBLE = 4096;
    /** The preamble bound before the peer's parameters. */
    static final int FLOOR_PREAMBLE = 1024;
    /** The session's GREASE TLV, chosen once before its first use; it goes in the first preamble sent. */
    private Preamble.Tlv grease;

    @SuppressWarnings("ReferenceEquality") // NO_GREASE is a sentinel
    private Preamble.Tlv grease() {
        if (grease == null) {
            if (cfg.test().enabled()) {
                grease = cfg.test().greaseTlv();
                if (grease == null) grease = NO_GREASE;
            } else {
                grease = new Preamble.Tlv(0x21 + 0x1fL * cfg.random().nextLong(1000L), new byte[0]);
            }
        }
        return grease == NO_GREASE ? null : grease;
    }

    private static final Preamble.Tlv NO_GREASE = new Preamble.Tlv(0x21, new byte[0]);

    /**
     * The largest preamble a stream may send now: the peer's Maximum Preamble Size once its
     * parameters arrived, the assumed one while sending early (the floor), the
     * floor before either, and never above {@link #MAX_PREAMBLE}.
     */
    int preambleLimit() {
        long peerMax = port.established() ? port.peer().maxPreambleSize : FLOOR_PREAMBLE;
        if (peerMax <= 0) peerMax = FLOOR_PREAMBLE;
        // The offset-0 STREAM frame carries the whole preamble: within the record floor it fits every pipe, now or later.
        return (int) Math.min(peerMax, MAX_PREAMBLE);
    }


    /** Whether st's preamble, with the GREASE TLV it may carry, fits the bound now. */
    private boolean preambleFits(Stream st) {
        PreambleSpec ps = st.tab.pre;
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
        if (st.tab.idSet) return st.tab.id;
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
        st.tab.pinned = true;
        sched.ensure(st);
        port.wantWrite();
        return st.tab.id;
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
        if (!st.tab.idSet) {
            if (port.established() && idAvailable(Stream.typeIndex(st.bidi))) pinId(st);
            else st.tab.openWant = true;
        }
        sched.ensure(st);
        port.wantWrite();
        return st.snd.q().end();
    }

    /** Whether st's sending part has nothing written, not even FIN, and the stream is not opening: a flush would open it. */
    public boolean untouched(Stream st) {
        return st.hasSend && !st.tab.idSet && !st.tab.openWant && !st.snd.finWritten() && st.snd.q().end() == 0;
    }

    /** A provisional stream that never emitted a frame is gone. */
    void unopenedGone(Stream st) {
        provisional.remove(st);
        life.streamGone();
    }

    /** Returns the stream-count reservation of a stream that never took an identifier. */
    void unreserve(Stream st) {
        int t = Stream.typeIndex(st.bidi);
        if (loc[t].reserved > 0) loc[t].reserved--;
        retireBacking(st, () -> {
            conn.releaseStreams(1, st.bidi, true);
            wakeOpeners();
        });
    }

    private void beforeFirstFrame(Stream st) throws CoreException {
        if (!st.local || st.tab.idSet || st.tab.openWant) throw CoreException.of(CoreException.Reason.TOO_LATE);
        if (port.established() && !port.features().preamble()) throw CoreException.of(CoreException.Reason.NOT_NEGOTIATED);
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
        checkPreamble(st, app::removeLast);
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
    public int urgency(Stream st) { return st.tab.urgency; }

    /** Whether the sending part is incremental as the scheduler applies it, on the loop. */
    public boolean incremental(Stream st) { return st.tab.incremental; }

    /**
     * The priority the sending part holds, from any thread, without waiting: the last one set by the application
     * ({@link #holdPriority}) or signalled by the peer, whichever came last. Packed as urgency * 2 + incremental.
     */
    public int heldPriority(Stream st) { return st.tab.held; }

    /**
     * Records the priority the sending part holds; any thread. The scheduler uses it once {@link #applyHeldPriority}
     * ran on the loop.
     */
    public void holdPriority(Stream st, int urgency, boolean incremental) {
        st.tab.held = Math.clamp(urgency, 0, 7) << 1 | (incremental ? 1 : 0);
    }

    /** Gives the scheduler the held priority; on the loop. Whatever was held last is applied, however many holds came first. */
    public void applyHeldPriority(Stream st) {
        int h = st.tab.held;
        st.tab.urgency = h >> 1;
        st.tab.incremental = (h & 1) != 0;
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
        if (st.local && !st.tab.idSet) {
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
            st.tab.id = nid;
            st.tab.idSet = true;
            st.tab.opened = true;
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
        if (incrementalCredit) publishIncoming(t);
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
        if (st.tab.offered || st.tab.stackReject) return;
        st.tab.offered = true;
        int t = Stream.typeIndex(st.bidi);
        long idx = (st.tab.id >>> 2) + 1;
        life.offered(t, idx);
        acceptQ[t].add(st);
        acceptW[t].wakeFirst(outbox);
    }

    /** Rejects a peer stream with ZMUX_REJECTED on both parts without offering it. */
    private void stackReject(Stream st) {
        st.tab.stackReject = true;
        st.tab.releasedRecv = true;
        st.tab.releasedSend = true;
        if (st.hasSend) port.rejectSend(st);
        port.stopRecv(st, TransportError.REJECTED);
    }

    /** Rejects the peer streams above the final GOAWAY watermarks that were never offered. */
    void rejectAboveWater() {
        for (Stream st : streams.valuesSnapshot()) {
            if (!st.local && !st.tab.offered && !st.tab.stackReject && (st.tab.id >>> 2) >= life.sentWater(Stream.typeIndex(st.bidi))) {
                stackReject(st);
            }
        }
    }

    /** Pops an offered peer stream, or null; the first call for unidirectional streams raises staged credit. */
    public Stream acceptStream(boolean bidi) {
        int t = Stream.typeIndex(bidi);
        if (!bidi) unstageUni();
        Stream st = acceptQ[t].poll();
        if (st == null) return null;
        st.tab.accepted = true;
        if (!acceptW[t].isEmpty() && !acceptQ[t].isEmpty()) acceptW[t].wakeFirst(outbox);
        return st;
    }

    /** Returns an accepted stream that no application took (its accept was cancelled) to the front of the queue. */
    public void unaccept(Stream st) {
        int t = Stream.typeIndex(st.bidi);
        st.tab.accepted = false;
        acceptQ[t].addFirst(st);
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
        if (!acceptW[t].isEmpty() && !acceptQ[t].isEmpty()) acceptW[t].wakeFirst(outbox);
    }

    /**
     * Raises the concurrency of the peer's streams of one type to n: MAX_STREAMS only grows, so n
     * at or below the current concurrency changes nothing. While unidirectional credit is staged,
     * n raises the target the first accept moves it to. After GOAWAY no credit is sent.
     */
    void raiseIncoming(boolean bidi, long n) {
        RemoteCount rc = rem[bidi ? 0 : 1];
        if (!bidi && rc.staged) {
            if (n > uniTarget) uniTarget = n;
            return;
        }
        if (n <= rc.initial) return;
        rc.initial = n;
        publishIncoming(bidi ? 0 : 1);
    }

    /** Publishes the effective cumulative credit after any change to the target or released count. */
    private void publishIncoming(int type) {
        RemoteCount count = rem[type];
        long promised = count.limit - count.discarded;
        long maximum = io.zmux.internal.wire.VarInt.MAX_STREAM_COUNT - count.discarded;
        long desired = count.initial;
        if (incrementalCredit) {
            long active = count.opened - count.discarded;
            desired = Math.min(desired, active + initialBatch(type == 0 && cfg.local().has(TransportParams.MULTIPATH)));
        }
        if (count.staged || life.goAwaySent() || port.error() != null) desired = promised;
        // An issued limit is cumulative and irrevocable. Reclaim only slots retired below it.
        long target = Math.clamp(desired, promised, maximum);
        if (count.paid > target) {
            conn.releaseStreams(count.paid - target, type == 0, false);
            count.paid = target;
        } else if (count.paid < target) {
            count.paid += conn.reserveStreams(target - count.paid, type == 0, false);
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
        rc.initial = uniTarget;
        publishIncoming(1);
    }

    // ---- release and discard ----

    /** Drops every handle: an unfinished sending part is reset with ZMUX_CANCELLED and an unread receiving part stopped with code 0 (EXTENSIONS.md 7.4). */
    public void release(Stream st) {
        release(st, false);
        // The handle is gone: nothing reads the datagrams a stream kept after it ended.
        dg.dropStream(st);
    }

    /**
     * The application is done with both parts of st (the end read, its own end finished): released as if the
     * handle were closed, except that the datagrams that reached it before its end stay readable until the
     * handle is released ({@link #release}); later ones are dropped, as for any ended stream.
     */
    public void releaseEnded(Stream st) {
        release(st, true);
    }

    private void release(Stream st, boolean ended) {
        st.tab.keepDatagrams = ended;
        // A sending part the application did not finish: abandoned, never a clean end (EXTENSIONS.md 7.4).
        if (st.hasSend && !st.snd.finWritten() && !st.snd.reset()) port.reset(st, TransportError.CANCELLED);
        st.tab.releasedSend = true;
        if (st.hasRecv && st.rcv.state() != Stream.RECV_DATA_READ && st.rcv.state() != Stream.RECV_RESET_READ) {
            port.stopRecv(st, 0);
            maybeDiscard(st);
        }
        st.tab.releasedRecv = true;
        maybeDiscard(st);
    }

    /** Declines an accepted stream before reading. */
    public void reject(Stream st) {
        if (st.hasSend && !st.snd.reset()) port.rejectSend(st);
        st.tab.releasedSend = true;
        if (st.hasRecv) {
            st.tab.releasedRecv = true;
            port.stopRecv(st, TransportError.REJECTED);
        }
        maybeDiscard(st);
    }

    /** Discards the stream's state once both parts are terminal and it was released. */
    void maybeDiscard(Stream st) {
        if (st.tab.discarded || !st.tab.idSet) return;
        boolean sendDone = !st.hasSend || st.snd.state() == Stream.SEND_DATA_RECVD || st.snd.state() == Stream.SEND_RESET_RECVD;
        boolean recvDone = !st.hasRecv || st.rcv.state() == Stream.RECV_DATA_READ || st.rcv.state() == Stream.RECV_RESET_READ;
        boolean released = (st.tab.releasedSend && st.tab.releasedRecv) || st.tab.stackReject;
        if (!st.local && !st.tab.offered && !st.tab.stackReject) released = false;
        if (!sendDone || !recvDone || !released) return;
        st.released(st.stats());
        st.tab.discarded = true;
        drainUpdate(st);
        streams.remove(st.tab.id);
        sched.remove(st);
        ctl.remove(st);
        port.discarded(st);
        if (st.hasRecv) {
            long d = st.rcv.buf().clear();
            if (d > 0) bufSub(d);
            st.rcv.discardHistory(conn);
        }
        if (st.local && st.bidi && st.hasRecv) openLocalBidiRecv--;
        int t = Stream.typeIndex(st.bidi);
        if (!st.local) {
            RemoteCount rc = rem[t];
            retireBacking(st, () -> {
                rc.discarded++;
                publishIncoming(t);
            });
        } else {
            retireBacking(st, () -> {
                conn.releaseStreams(1, st.bidi, true);
                wakeOpeners();
            });
        }
        if (st.tab.keepDatagrams) dg.endStream(st); else dg.dropStream(st);
        life.streamGone();
    }

    private void retireBacking(Stream st, Runnable released) {
        if (st.hasSend) st.snd.q().backing().close(() -> port.memoryCommand(released));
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
        for (Stream st : streams.values()) releaseBuffers(st);
        for (Stream st : provisional) releaseBuffers(st);
    }

    private static void releaseBuffers(Stream st) {
        if (st.released() == null) st.released(st.stats());
        if (st.hasRecv) StreamRecv.releaseBuffer(st);
        if (st.hasSend) {
            st.snd.dropQueue();
            st.snd.q().backing().close(() -> {});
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
        if (st.tab.pre == null) st.tab.pre = new PreambleSpec();
        return st.tab.pre;
    }

    /** The stream became known to the peer: peer-opened, or its first frame went out. */
    void markOpened(Stream st) {
        if (st.tab.opened) return;
        st.tab.opened = true;
    }

    /** The carrier discarded the opening frame; the stream keeps its identifier. */
    void reopenAfterEarlyData(Stream st) {
        st.tab.openWant |= st.tab.opened;
        st.tab.opened = false;
    }

    /** The priority the peer put in st's preamble. */
    void preamblePriority(Stream st, int urgency, boolean incremental) {
        holdPriority(st, urgency, incremental);
        st.tab.urgency = urgency;
        st.tab.incremental = incremental;
    }

    /** Applies the peer's PRIORITY_UPDATE unless an equal or newer one was applied; false for a stale one. */
    boolean applyPeerPriority(Stream st, long seq, int urgency, boolean incremental) {
        Ident t = st.tab;
        if (seq <= t.prioSeqApplied && (seq > 0 || t.prioApplied)) return false;
        t.prioSeqApplied = seq;
        t.prioApplied = true;
        setPriority(st, urgency, incremental);
        return true;
    }

    /** The identity, lifecycle marks and priority of a stream; written only here. */
    static final class Ident {
        private long id;
        private boolean idSet;
        private boolean offered;
        private boolean accepted;
        private boolean releasedSend;
        private boolean releasedRecv;
        private boolean stackReject;
        private boolean discarded;
        /** Released by the application finishing both parts: the queued datagrams outlive the discard. */
        private boolean keepDatagrams;
        /** Counted by the read drain as holding unread data. */
        private boolean drainUnread;
        private boolean pinned;
        /** Flush before establishment: the opening frame is owed once the stream may open. */
        private boolean openWant;
        private boolean opened;
        /** The scheduler's copy of the priority, on the loop; see {@link #held}. */
        private int urgency = 3;
        private boolean incremental = true;
        /** The held priority, urgency * 2 + incremental: any thread writes it, the loop applies it to the two fields above. */
        private volatile int held = 3 << 1 | 1;
        /** The send buffer last set (any thread writes it); negative: never set. */
        private volatile long heldSendBuffer = -1;
        /** The receive window last set (any thread writes it); null: never set. The cap is 0 when set automatic. */
        private volatile HeldWindow heldWindow;
        private PreambleSpec pre;
        private long prioSeqApplied;
        private boolean prioApplied;

        Ident() {
        }

        long id() {
            return id;
        }

        boolean idSet() {
            return idSet;
        }

        boolean offered() {
            return offered;
        }

        boolean accepted() {
            return accepted;
        }

        boolean releasedSend() {
            return releasedSend;
        }

        boolean releasedRecv() {
            return releasedRecv;
        }

        boolean stackReject() {
            return stackReject;
        }

        boolean discarded() {
            return discarded;
        }

        boolean openWant() {
            return openWant;
        }

        boolean pinned() {
            return pinned;
        }

        boolean opened() {
            return opened;
        }

        int urgency() {
            return urgency;
        }

        boolean incremental() {
            return incremental;
        }

        PreambleSpec pre() {
            return pre;
        }

        long prioSeqApplied() {
            return prioSeqApplied;
        }

        boolean prioApplied() {
            return prioApplied;
        }
    }
}
