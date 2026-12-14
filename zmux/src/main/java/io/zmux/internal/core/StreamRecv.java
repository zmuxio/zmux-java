package io.zmux.internal.core;

import io.zmux.internal.buffer.OffsetCoverage;

import io.zmux.internal.memory.SharedMemory;

import io.zmux.internal.buffer.ReceiveLoans;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveSpans;

import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.Preamble;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.WireException;
import java.nio.ByteBuffer;

/**
 * The receiving parts of a session's streams: STREAM and reset frames, the receive buffer and its
 * session accounting, the opener's preamble, application reads, STOP_SENDING and
 * stream credit. Effects on the session go through {@link Port}.
 */
public final class StreamRecv {
    /** What the receiving parts ask of the session. */
    interface Port {
        long now();

        /** The session's terminal error, or null. */
        SessionError error();

        Features features();

        /** n stream bytes received again in a multipath session, on the pipe being read. */
        void duplicateReceived(long n);

        void memoryCommand(Runnable command);
    }

    /** Result of a read: bytes copied and whether the end of the stream was reached. */
    public record ReadResult(int n, boolean fin) {
        public static final ReadResult WAIT = new ReadResult(0, false);
    }

    /** A chunk taken without copying; buf, when not null, holds a reference the caller releases. */
    public record Chunk(ByteBuffer data, ReadBuf buf, boolean fin) {}

    private final CoreConfig cfg;
    private final SessionStats stats;
    private final Outbox outbox;
    private final ConnFlow conn;
    private final WindowTuner tuner;
    private final ControlQueue ctl;
    private final StreamTable table;
    private final Port port;
    private final RecvBuffer.Storage storage;
    private final ReceiveLoans loans;
    private final SharedMemory.Receive budget;
    private java.util.LinkedHashSet<Runnable> loanW;
    private volatile boolean loanWaiting;

    StreamRecv(CoreConfig cfg, SessionStats stats, Outbox outbox, ConnFlow conn, WindowTuner tuner, ControlQueue ctl,
               StreamTable table, Port port, RecvBuffer.Storage storage, SharedMemory.Receive budget) {
        this.cfg = cfg;
        this.stats = stats;
        this.outbox = outbox;
        this.conn = conn;
        this.tuner = tuner;
        this.ctl = ctl;
        this.table = table;
        this.port = port;
        this.storage = storage;
        this.budget = budget;
        loans = new ReceiveLoans(ReceiveLoans.DEFAULT_BYTES, ReceiveLoans.DEFAULT_SLOTS, budget, this::loanReleased);
    }

    private void loanReleased() {
        if (loanWaiting) port.memoryCommand(this::loanRoom);
    }

    public void waitLoan(Runnable waiter) {
        loanWaiting = true;
        if (loanW == null) loanW = new java.util.LinkedHashSet<>();
        loanW.add(waiter);
    }

    public ReadBuf hostLoan(ReadBuf root, boolean whole, Runnable reader) {
        return loans.take(root, whole, reader, () -> port.memoryCommand(reader));
    }

    public void cancelLoanWait(Runnable waiter) {
        if (budget != null && waiter != null) budget.withdraw(waiter);
        if (loanW == null) return;
        loanW.remove(waiter);
        loanWaiting = !loanW.isEmpty();
    }

    void loanRoom() {
        if (loanW == null || loanW.isEmpty()) return;
        var ready = java.util.List.copyOf(loanW);
        loanW.clear();
        loanWaiting = false;
        ready.forEach(Runnable::run);
    }

    void closeLoanWaits() {
        loanWaiting = false;
        loanW = null;
        loans.stopNotifications();
    }

    public ReceiveLoans loans() {
        return loans;
    }

    long queuePayloadCopies() {
        return storage.copied();
    }

    // ---- input ----

    /** Processes a STREAM frame; returns whether it had an effect (NE-5). */
    boolean onStream(Frame f, ReadBuf buf) throws WireException {
        Stream st = table.lookup(f.streamId, true);
        if (st == null) return true;
        if (!st.hasRecv) throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "STREAM on a send-only stream", "stream", st.id);
        Features feat = port.features();
        StreamRecv.RecvPart r = st.rcv;
        long off = f.offset;
        long end = off + f.dataLen;
        if (r.finKnown && (end > r.finalSize || (f.fin && end != r.finalSize))) {
            throw WireException.withDetails(TransportError.FINAL_SIZE_ERROR, "data beyond the final size", "stream", st.id,
                    "offset", off, "length", f.dataLen, "limit", r.finalSize);
        }
        if (f.fin && end < r.highest) {
            throw WireException.withDetails(TransportError.FINAL_SIZE_ERROR, "final size below received data", "stream", st.id);
        }
        if (end > r.adv) {
            throw WireException.withDetails(TransportError.FLOW_CONTROL_ERROR, "stream data beyond the limit", "stream", st.id,
                    "offset", off, "length", f.dataLen, "limit", r.adv);
        }
        if (!feat.multipath() && off != r.highest && (!r.reset || off < r.highest)) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "out-of-order stream data", "stream", st.id,
                    "offset", off, "length", f.dataLen);
        }
        long top = r.finKnown ? Math.max(r.highest, r.finalSize) : r.highest;
        if (end > top) {
            if (!conn.received(end - top)) {
                throw WireException.withDetails(TransportError.FLOW_CONTROL_ERROR, "session data beyond the limit",
                        "stream", st.id, "limit", conn.advertised());
            }
        }
        long previous = r.highest, sessionPrevious = conn.received() - Math.max(0, end - top);
        long covered = 0;
        boolean effect = end > r.highest || (f.fin && !r.finKnown);
        r.highest = Math.max(r.highest, end);
        if (f.fin && !r.finKnown) {
            r.finKnown = true;
            r.finalSize = end;
            if (r.state == Stream.RECV_RECV) r.state = Stream.RECV_SIZE_KNOWN;
        }
        int dataPos = f.dataPos;
        int dataLen = f.dataLen;
        if (!st.local && feat.preamble() && !r.preDone && off == 0) {
            Preamble pre = Preamble.parse(f.src, f.spans(), dataPos, dataLen, cfg.local().maxPreambleSize);
            effect = true;
            r.preDone = true;
            r.preSize = pre.size();
            st.rcv.peerPre = pre.openInfo() == null && !pre.hasPriority() && !pre.pipeCarrier()
                    && pre.applicationTlvs().isEmpty() ? null : pre;
            if (pre.hasPriority() && st.hasSend && st.bidi) {
                table.preamblePriority(st, pre.urgency(), pre.incremental());
            }
            checkPreambleReset(st, feat);
            long d = r.buf == null ? 0 : r.buf.discard(r.preSize);
            if (d > 0) table.bufSub(d);
            long newPre = pre.size() - r.arrived().covered(0, pre.size());
            r.arrived().add(0, pre.size());
            covered += newPre;
            conn.releaseUnbuffered(newPre);
            r.readOff = Math.max(r.readOff, r.preSize);
            r.pushOff = Math.max(r.pushOff, r.preSize);
            if (!r.stopped) r.retireThrough(conn, r.readOff, 0);
            dataPos += pre.size();
            dataLen -= pre.size();
            off = pre.size();
            if (!r.stopped) table.offer(st);
        }
        if (dataLen > 0) {
            long lo = Math.max(off, r.pushOff);
            long hi = end;
            if (r.reset) hi = Math.min(hi, r.resetRel);
            long dup = Math.max(0, Math.min(end, r.pushOff) - off);
            if (lo < hi) {
                long nb = r.arrived().add(lo, hi);
                covered += nb;
                dup += hi - lo - nb;
                if (nb > 0) effect = true;
                if (r.stopped || st.stackReject) {
                    conn.releaseUnbuffered(nb);
                } else if (nb > 0) {
                    long stored = insert(r.buf(), f, buf, lo, dataPos + (int) (lo - off), (int) (hi - lo));
                    table.bufAdd(stored);
                    if (stored < nb) conn.releaseUnbuffered(nb - stored);
                }
            }
            if (end > hi && r.reset) r.arrived().add(Math.max(hi, off), end);
            if (dup > 0 && feat.multipath()) port.duplicateReceived(dup);
        }
        if (covered > 0) tuner.data(st, previous, r.highest, sessionPrevious, covered, port.now());
        if (f.fin && !r.preDone && feat.preamble() && !st.local && end == 0 && !r.stopped) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "opener's sending part has final size 0", "stream", st.id);
        }
        progress(st);
        if (!effect && (f.dataLen > 0 || !f.fin) && !feat.multipath()) return false;
        return effect || st.opened;
    }

    private long insert(RecvBuffer queue, Frame frame, ReadBuf owner, long off, int pos, int length) {
        ReceiveSpans spans = frame.spans();
        if (spans == null) return queue.insert(storage, off, frame.src, pos, length, owner);
        long stored = 0;
        while (length > 0) {
            ReceiveSpans.Span span = spans.span(pos);
            int start = spans.position(span, pos);
            int count = Math.min(length, span.to() - start);
            stored += queue.insert(storage, off, span.data(), start, count, span.owner());
            pos += count;
            off += count;
            length -= count;
        }
        return stored;
    }

    /** The check of a reset against the preamble once both the preamble size and a reset are known. */
    private static void checkPreambleReset(Stream st, Features feat) throws WireException {
        StreamRecv.RecvPart r = st.rcv;
        if (st.local || !feat.preamble() || r.stopSent || r.stopped || !r.reset) return;
        if (r.preDone && r.resetRel < r.preSize) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "reset below the preamble", "stream", st.id);
        }
    }

    /** Updates the receiving state after input and wakes the reader. */
    private void progress(Stream st) {
        StreamRecv.RecvPart r = st.rcv;
        if (r.finKnown && r.state == Stream.RECV_SIZE_KNOWN && (r.finalSize == 0 || r.arrived().prefix() >= r.finalSize)) {
            r.state = Stream.RECV_DATA_RECVD;
        }
        if ((r.stopped || st.releasedRecv) && (r.state == Stream.RECV_DATA_RECVD || r.state == Stream.RECV_RESET_RECVD)) {
            r.state = r.state == Stream.RECV_DATA_RECVD ? Stream.RECV_DATA_READ : Stream.RECV_RESET_READ;
            table.maybeDiscard(st);
        }
        outbox.wake(st.rcv.rsig);
        creditChanged(st);
        table.drainUpdate(st);
    }

    /** Processes RESET_STREAM (at false) or RESET_STREAM_AT; returns whether it had an effect. */
    boolean onReset(Frame f, boolean at) throws WireException {
        Stream st = table.lookup(f.streamId, true);
        if (st == null) return true;
        if (!st.hasRecv) throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "reset of a send-only stream", "stream", st.id);
        Features feat = port.features();
        StreamRecv.RecvPart r = st.rcv;
        long rel = at ? f.reliableSize : 0;
        if ((r.finKnown && f.finalSize != r.finalSize) || f.finalSize < r.highest) {
            throw WireException.withDetails(TransportError.FINAL_SIZE_ERROR, "final size changed", "stream", st.id);
        }
        if (f.finalSize > r.adv) {
            throw WireException.withDetails(TransportError.FLOW_CONTROL_ERROR, "final size beyond the limit", "stream", st.id);
        }
        if (r.reset && f.code != r.resetCode) {
            throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "reset changes the error code", "stream", st.id);
        }
        long top = r.finKnown ? r.finalSize : r.highest; // a known final size is at least highest (checked above)
        if (f.finalSize > top) {
            if (!conn.received(f.finalSize - top)) {
                throw WireException.withDetails(TransportError.FLOW_CONTROL_ERROR, "session data beyond the limit", "stream", st.id);
            }
        }
        if (!st.local && feat.preamble() && !r.stopSent && !r.stopped && (!at || f.finalSize == 0)) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "opener reset without the preamble", "stream", st.id);
        }
        boolean effect = !r.reset || rel < r.resetRel;
        if (!effect) return false;
        if (!r.reset) {
            r.reset = true;
            r.resetCode = f.code;
        }
        r.resetRel = rel; // an effective repeat only lowers it
        if (!r.finKnown) {
            r.finKnown = true;
            r.finalSize = f.finalSize;
        }
        checkPreambleReset(st, feat);
        long lo = r.resetRel, hi = Math.min(r.relLo, r.finalSize);
        if (lo < hi) {
            long gap = (hi - lo) - r.arrived().covered(lo, hi);
            r.relLo = lo;
            conn.releaseUnbuffered(gap);
        }
        long d = r.buf == null ? 0 : r.buf.discardFrom(Math.max(r.resetRel, r.pushOff));
        if (d > 0) table.bufSub(d);
        if (r.state != Stream.RECV_DATA_READ) {
            r.state = Stream.RECV_RESET_RECVD;
            boolean rejected = r.resetCode == TransportError.REJECTED && st.local;
            r.errState = new StreamError(rejected ? StreamError.Kind.REJECTED : StreamError.Kind.RESET, st.id,
                    r.resetCode, r.resetRel, true);
        }
        progress(st);
        return true;
    }

    /** Applies STREAM_DATA_BLOCKED; returns false when it repeats a reported limit of a receiving part (no effect). */
    boolean onDataBlocked(Frame f) throws WireException {
        Stream st = table.lookup(f.streamId, true);
        if (st == null) return true;
        if (!st.hasRecv) {
            throw WireException.withDetails(TransportError.STREAM_STATE_ERROR, "STREAM_DATA_BLOCKED for a send-only stream", "stream", st.id);
        }
        StreamRecv.RecvPart r = st.rcv;
        if (f.value > r.adv) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "STREAM_DATA_BLOCKED above the advertised limit",
                    "stream", st.id, "value", f.value);
        }
        boolean repeat = f.value <= r.blockSeen && r.blockSeen > 0 && r.state == Stream.RECV_RECV;
        r.blockSeen = Math.max(r.blockSeen, f.value);
        creditChanged(st);
        return !repeat;
    }

    // ---- reads ----

    /**
     * Copies contiguous data into dst. Returns WAIT when the caller must wait; throws the
     * stream's or the session's outcome when the part ended otherwise.
     */
    public ReadResult read(Stream st, ByteBuffer dst) throws CoreException {
        RecvPart r = readPart(st);
        if (r.state == Stream.RECV_DATA_READ) return new ReadResult(0, true);
        int n = r.buf == null ? 0 : r.buf.read(r.pushOff, dst, readLimit(r, dst.remaining()));
        boolean fin = finishRead(st, n);
        return n == 0 && !fin ? ReadResult.WAIT : new ReadResult(n, fin);
    }

    private static RecvPart readPart(Stream st) throws CoreException {
        if (!st.hasRecv) throw CoreException.of(CoreException.Reason.INVALID);
        RecvPart r = st.rcv;
        if (r.stopped) throw CoreException.stream(new StreamError(StreamError.Kind.CLOSED_LOCALLY, st.id, r.stopCode, 0, false));
        return r;
    }

    private static int readLimit(RecvPart r, int max) {
        return !r.reset ? max : (int) Math.min(max, r.resetRel - Math.min(r.resetRel, r.pushOff));
    }

    private void readBytes(Stream st, int n) {
        if (n > 0) {
            st.rcv.pushOff += n;
            consumed(st, n);
        }
    }

    private boolean finishRead(Stream st, int n) throws CoreException {
        readBytes(st, n);
        RecvPart r = st.rcv;
        if (r.reset && r.readOff >= r.resetRel && r.contiguous() == r.pushOff) {
            if (n > 0) return false;
            r.state = Stream.RECV_RESET_READ;
            table.maybeDiscard(st);
            table.drainUpdate(st);
            throw CoreException.stream(r.errState);
        }
        if (r.finKnown && r.readOff == r.finalSize && !r.reset) {
            r.state = Stream.RECV_DATA_READ;
            table.maybeDiscard(st);
            table.drainUpdate(st);
            return true;
        }
        SessionError err = port.error();
        if (n == 0 && err != null) throw CoreException.session(err);
        return false;
    }

    private void consumed(Stream st, long n) {
        st.rcv.readOff += n;
        st.rcv.retireThrough(conn, st.rcv.readOff, n);
        stats.appRead(n);
        st.read(n);
        creditChanged(st);
        table.drainUpdate(st);
    }

    /** Consumes up to max contiguous bytes without copying; null when the caller must wait. */
    public Chunk readChunk(Stream st, int max) throws CoreException {
        return readChunk(st, max, loans);
    }

    Chunk readChunk(Stream st, int max, ReceiveLoans budget) throws CoreException {
        RecvPart r = readPart(st);
        if (r.state == Stream.RECV_DATA_READ) return new Chunk(ByteBuffer.allocate(0), null, true);
        Chunk c = r.buf == null ? null : r.buf.borrow(r.pushOff, readLimit(r, max), budget);
        if (c != null) {
            readBytes(st, c.data().remaining());
            return c;
        }
        return finishRead(st, 0) ? new Chunk(ByteBuffer.allocate(0), null, true) : null;
    }

    // ---- the receive lane: in-order data handed to the application ahead of reads ----

    /**
     * Moves the next contiguous piece past the pushed offset out of the buffer, without
     * copying: the caller owns the returned reference. Null when nothing is deliverable.
     * The bytes stay counted (window, session buffer) until {@link #laneConsumed}.
     */
    public Chunk push(Stream st, int max) {
        if (!st.hasRecv) return null;
        StreamRecv.RecvPart r = st.rcv;
        if (r.stopped || r.state == Stream.RECV_DATA_READ || r.state == Stream.RECV_RESET_READ) return null;
        Chunk c = r.buf == null ? null : r.buf.take(r.pushOff, readLimit(r, max));
        if (c == null) return null;
        r.pushOff += c.data().remaining();
        return c;
    }

    /**
     * What follows the pushed data, once everything deliverable was pushed: null while the
     * part may receive more, {@link #FIN}, or the part's or the session's error.
     */
    public Object pushEnd(Stream st) {
        if (!st.hasRecv) return CoreException.of(CoreException.Reason.INVALID);
        StreamRecv.RecvPart r = st.rcv;
        if (r.stopped) return CoreException.stream(new StreamError(StreamError.Kind.CLOSED_LOCALLY, st.id, r.stopCode, 0, false));
        if (r.state == Stream.RECV_DATA_READ) return FIN;
        if (r.reset && r.pushOff >= r.resetRel) return CoreException.stream(r.errState);
        if (r.finKnown && r.pushOff == r.finalSize && !r.reset) return FIN;
        SessionError err = port.error();
        return err != null ? CoreException.session(err) : null;
    }

    /** The offset up to which data was pushed. */
    public long pushed(Stream st) {
        return st.rcv.pushOff;
    }

    public boolean packed(Stream st) { return st.rcv.buf != null && st.rcv.buf.packed(); }

    public boolean hasQueued(Stream st) { return st.rcv.buf != null && !st.rcv.buf.isEmpty(); }

    public boolean pushOutstanding(Stream st) { return st.rcv.pushOff > st.rcv.readOff; }

    /** A descriptor crossing into a receive lane stays paid until that lane consumes it. */
    public boolean reserveLaneView() { return budget == null || budget.reserveReceiveView(ReceiveLayout.VIEW_PIECE); }

    public void releaseLaneView() { if (budget != null) budget.releaseView(ReceiveLayout.VIEW_PIECE); }

    /** The end marker of a finished part. */
    public static final Object FIN = new Object() { @Override public String toString() { return "FIN"; } };

    /** Whether FIN announced a final offset for this receiving part. */
    public boolean finKnown(Stream st) { return st.hasRecv && st.rcv.finKnown && !st.rcv.reset; }

    /** Where the application must stop delivering pushed bytes: the Reliable Size of a reset, else none. */
    public long pushCut(Stream st) {
        return st.hasRecv && st.rcv.reset ? st.rcv.resetRel : Long.MAX_VALUE;
    }

    /**
     * The application consumed read bytes and discarded dropped pushed bytes (beyond a
     * reset's Reliable Size); the window and the buffer count follow.
     */
    public void laneConsumed(Stream st, long read, long dropped) {
        if (!st.hasRecv || read + dropped == 0) return;
        StreamRecv.RecvPart r = st.rcv;
        if (r.stopped) return;
        long n = Math.min(read + dropped, r.pushOff - r.readOff);
        long counted = Math.min(read, n);
        if (counted > 0) {
            stats.appRead(counted);
            st.read(counted);
        }
        r.readOff += n;
        r.retireThrough(conn, r.readOff, n);
        creditChanged(st);
        table.drainUpdate(st);
    }

    /** The application saw the part's end (FIN or reset): the part is read. */
    public void laneEnded(Stream st) {
        if (!st.hasRecv) return;
        StreamRecv.RecvPart r = st.rcv;
        if (r.reset && r.readOff >= r.resetRel && r.state == Stream.RECV_RESET_RECVD) r.state = Stream.RECV_RESET_READ;
        else if (r.finKnown && r.readOff == r.finalSize && !r.reset && r.state != Stream.RECV_DATA_READ) r.state = Stream.RECV_DATA_READ;
        else return;
        table.maybeDiscard(st);
        table.drainUpdate(st); // an end the application saw no longer holds the read drain
    }

    /** Where window updates become due: the application reports consumption at least this often. */
    public long laneReportBytes(Stream st) {
        return Math.max(1, ConnFlow.updateThreshold(st.rcv.window));
    }

    /** Bytes a read returns now; with none, whether the next read returns the part's end at once. */
    public long readable(Stream st) {
        if (!st.hasRecv) return 0;
        StreamRecv.RecvPart r = st.rcv;
        long n = r.contiguous() - r.pushOff;
        if (r.reset) n = Math.min(n, r.resetRel - Math.min(r.resetRel, r.pushOff));
        return n;
    }

    public void waitRead(Stream st, Waiter sig) { st.rcv.rsig = sig; }

    /** Removes only this operation's receiving wake-up slot. */
    public void cancelReadWait(Stream st, Waiter sig) { if (st.rcv.rsig == sig) st.rcv.rsig = null; }

    /** Abandons the receiving part with code (STOP_SENDING). */
    public void stop(Stream st, long code) {
        if (!st.hasRecv) return;
        stopRecv(st, code);
        table.maybeDiscard(st);
    }

    void stopRecv(Stream st, long code) {
        StreamRecv.RecvPart r = st.rcv;
        if (r.stopped || r.state == Stream.RECV_DATA_READ || r.state == Stream.RECV_RESET_READ) return;
        r.stopped = true;
        r.stopCode = code;
        // Pushed bytes the application did not consume leave the buffer count with the rest;
        // the lane was closed first, so it never reports them.
        long d = r.clearBuffer() + (r.pushOff - r.readOff);
        if (d > 0) table.bufSub(d);
        r.readOff = r.finKnown ? r.finalSize : r.highest;
        r.pushOff = r.readOff;
        if (!st.snd.cancelled() && (r.state == Stream.RECV_RECV || r.state == Stream.RECV_SIZE_KNOWN)) ctl.stream(st, ControlQueue.STOP);
        progress(st);
    }

    // ---- stream credit ----

    /** The cap an application set explicitly as automatic: {@code maxWin} holds it, the session's cap does not apply. */
    public static final long AUTOMATIC = Long.MAX_VALUE;

    /** The held form of a requested cap: 0 (automatic) is {@link #AUTOMATIC}. */
    static long windowCap(long max) { return max == 0 ? AUTOMATIC : max; }

    /**
     * Checks the arguments of {@link #setReceiveWindow}.
     *
     * @throws IllegalArgumentException a negative value, an initial of 0, or a nonzero max
     *     below initial
     */
    public static void checkReceiveWindow(long initial, long max) {
        if (initial < 0 || max < 0) throw new IllegalArgumentException("negative receive window");
        if (initial == 0) throw new IllegalArgumentException("receive window initial 0");
        if (max != 0 && max < initial) throw new IllegalArgumentException("receive window max " + max + " below initial " + initial);
    }

    /**
     * Sets a receiving part's window: initial is advertised at once when it is above the window in
     * force, max caps auto-tuning (0: automatic, whatever the session's cap is). The arguments are valid ({@link StreamRecv#checkReceiveWindow}).
     * Credit already advertised is never withdrawn.
     */
    public void setReceiveWindow(Stream st, long initial, long max) {
        StreamRecv.RecvPart r = st.rcv;
        long w = initial;
        if (r.tune != null) r.tune.resetScope();
        r.maxWin = StreamRecv.windowCap(max);
        if (w > r.window) {
            r.window = w;
            ctl.stream(st, ControlQueue.MAX_STREAM_DATA);
        }
    }

    private void creditChanged(Stream st) {
        StreamRecv.RecvPart r = st.rcv;
        if (r.finKnown || r.stopped || r.reset) return;
        if (ConnFlow.creditDue(r.readOff + r.window, r.adv, r.window, r.highest, r.blockSeen == r.adv && r.blockSeen > 0)) {
            ctl.stream(st, ControlQueue.MAX_STREAM_DATA);
        }
    }

    // ---- writing ----

    /** Writes MAX_STREAM_DATA for st when its window moved (or a copy is forced); false when the batch is full. */
    boolean writeMaxStreamData(RecordWriter w, Stream st, PathLayer path, long now) {
        StreamRecv.RecvPart r = st.rcv;
        tuner.streamUpdate(st);
        long v = r.readOff + r.window;
        if (r.finKnown || r.stopped || !(v > r.adv || st.rcv.forceMaxStreamData)) return true;
        long id = st.id;
        if (!w.trackedFrame(1 + io.zmux.internal.wire.VarInt.length(id) + io.zmux.internal.wire.VarInt.length(v), v <= r.adv,
                bb -> io.zmux.internal.wire.FrameEncoder.maxStreamData(bb, id, v),
                FrameDesc.id(FrameDesc.Kind.MAX_STREAM_DATA, id))) return false;
        path.maxStreamDataSent(st, r.highest >= r.adv || (r.blockSeen == r.adv && r.blockSeen > 0));
        if (r.tune != null && v > r.adv) {
            long old = r.adv;
            Tuner scope = r.tune;
            long generation = scope.generation();
            w.atDispatch(at -> {
                if (r.tune != null && generation == r.tune.generation() && !r.finKnown && !r.stopped)
                    r.tune.sent(old, r.highest, r.blockSeen, at);
            });
        }
        r.adv = Math.max(r.adv, v);
        st.rcv.forceMaxStreamData = false;
        return true;
    }

    /** Writes STOP_SENDING for st; false when the batch is full. */
    boolean writeStop(RecordWriter w, Stream st) {
        long id = st.id, c = st.rcv.stopCode;
        if (!w.trackedFrame(1 + io.zmux.internal.wire.VarInt.length(id) + io.zmux.internal.wire.VarInt.length(c), st.rcv.stopSent,
                bb -> io.zmux.internal.wire.FrameEncoder.stopSending(bb, id, c), FrameDesc.id(FrameDesc.Kind.STOP, id))) return false;
        st.rcv.stopSent = true;
        w.wroteTraffic();
        return true;
    }

    /** Sets the error the receiving part reports; with keep an earlier error stays. */
    static void error(Stream st, StreamError e, boolean keep) {
        if (!keep || st.rcv.errState == null) st.rcv.errState = e;
    }

    /** The initial receive window, advertised as such. */
    static void initWindow(Stream st, long w) {
        st.rcv.window = w;
        st.rcv.adv = w;
    }

    /** Window auto-tuning starts for st. */
    static void startTuning(Stream st, WindowTuner owner) {
        st.rcv.tune = Tuner.create(owner);
    }

    static void stopTuning(Stream st) {
        if (st.rcv.tune != null) st.rcv.tune.close();
        st.rcv.tune = null;
    }

    /** Auto-tuning grew st's receive window. */
    static void growWindow(Stream st, long w) {
        st.rcv.window = w;
    }

    /** The receiving half of a local stream that failed before its first frame: reads report e. */
    static void failUnopened(Stream st, StreamError e) {
        RecvPart r = st.rcv;
        r.state = Stream.RECV_RESET_RECVD;
        r.reset = true;
        r.resetRel = 0;
        r.errState = e;
    }

    static void neverOpened(Stream st) {
        st.rcv.state = Stream.RECV_DATA_READ;
    }

    /** A lost MAX_STREAM_DATA must be resent even without a window change. */
    static void forceMaxStreamData(Stream st) {
        st.rcv.forceMaxStreamData = true;
    }

    /** CLOSED: the buffer is dropped and pushed bytes no longer count (the session's count is cleared). */
    static void releaseBuffer(Stream st) {
        stopTuning(st);
        st.rcv.clearBuffer();
        if (st.rcv.arrived != null) st.rcv.arrived.discardTail();
        st.rcv.readOff = st.rcv.pushOff;
    }

    /** The application's read waiter of st. */
    static void waiter(Stream st, Waiter w) {
        st.rcv.rsig = w;
    }

    /** The receiving part of a stream (RFC 9000 Section 3.2); written only here. */
    static final class RecvPart {
        // Session loop only, including the final snapshot before publication.
        private long bytesRead;
        void readPayload(long delta) { bytesRead += delta; }
        long payloadRead() { return bytesRead; }

        private io.zmux.internal.wire.Preamble peerPre;
        private Waiter rsig;
        private boolean forceMaxStreamData;
        private RecvBuffer buf;
        private OffsetCoverage arrived;
        private long highest;
        private long finalSize;
        private long readOff;
        private long retired;
        /** The offset up to which data left the buffer for the receive lane; readOff <= pushOff. */
        private long pushOff;
        private long window;
        private long adv;
        private long stopCode;
        private long resetCode;
        private long resetRel;
        private long relLo;
        private StreamError errState;
        private long preSize;
        private long blockSeen;
        private Tuner tune;
        private long maxWin;
        private int state = Stream.RECV_RECV;
        private boolean finKnown;
        private boolean stopped;
        private boolean stopSent;
        private boolean reset;
        private boolean preDone;
    
        RecvPart(boolean hasRecv) {
            if (hasRecv) relLo = io.zmux.internal.wire.VarInt.MAX;
        }

        long contiguous() { return buf == null ? pushOff : buf.contiguous(pushOff); }
        long clearBuffer() { return buf == null ? 0 : buf.clear(); }
        long queuedBytes() { return buf == null ? 0 : buf.bytes(); }
        long receivedBytes() { return arrived == null ? 0 : arrived.total(); }

        RecvBuffer buf() {
            if (buf == null) buf = new RecvBuffer();
            return buf;
        }
        OffsetCoverage arrived() {
            if (arrived == null) arrived = new OffsetCoverage();
            return arrived;
        }

        void retireThrough(ConnFlow conn, long end, long consumed) {
            long delta = end - retired;
            retired = end;
            conn.retire(delta, consumed);
        }

        void discardHistory(ConnFlow conn) {
            if (arrived != null) arrived.discardTail();
            retireThrough(conn, finKnown ? finalSize : highest, 0);
        }
        long highest() {
            return highest;
        }
        long finalSize() {
            return finalSize;
        }
        long readOff() {
            return readOff;
        }
        long pushOff() {
            return pushOff;
        }
        long window() {
            return window;
        }
        long adv() {
            return adv;
        }
        long stopCode() {
            return stopCode;
        }
        long resetCode() {
            return resetCode;
        }
        long resetRel() {
            return resetRel;
        }
        long relLo() {
            return relLo;
        }
        StreamError errState() {
            return errState;
        }
        long preSize() {
            return preSize;
        }
        long blockSeen() {
            return blockSeen;
        }
        Tuner tune() {
            return tune;
        }
        long maxWin() {
            return maxWin;
        }
        int state() {
            return state;
        }
        boolean finKnown() {
            return finKnown;
        }
        boolean stopped() {
            return stopped;
        }
        boolean stopSent() {
            return stopSent;
        }
        boolean reset() {
            return reset;
        }
        boolean preDone() {
            return preDone;
        }

        io.zmux.internal.wire.Preamble peerPre() {
            return peerPre;
        }

        Waiter rsig() {
            return rsig;
        }

        boolean forceMaxStreamData() {
            return forceMaxStreamData;
        }
    }
}
