package io.zmux.internal.loop;

import io.zmux.internal.core.CoreException;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.Stream;
import io.zmux.internal.core.StreamError;
import io.zmux.internal.core.StreamRecv;
import io.zmux.internal.util.Bufs;
import java.io.InterruptedIOException;
import java.io.Serial;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * The receiving direction of one stream between the session's loop and its readers. The
 * loop pushes in-order data as soon as the core has it, without copying (views of read
 * buffers, each holding a reference), followed by the part's end; the holder of the
 * direction's {@link Turn} copies into the caller's buffer (or hands a piece over as a
 * chunk) without involving the loop. The loop never touches a caller's buffer.
 *
 * <p>Pushed bytes stay in the stream window and the session's buffer count until the reader
 * reports them consumed: at least every window-update threshold, and before it waits.
 * A reset's Reliable Size is published as {@link #cut}; pushed bytes beyond it are dropped
 * by the reader. A local stop closes the lane and releases what was pushed.
 */
public final class RecvLane extends Turn implements Mailbox.Command {
    private static final int PIECE = 1 << 20;
    private static final AtomicReferenceFieldUpdater<RecvLane, SendLane.Resumable> WAITER =
            AtomicReferenceFieldUpdater.newUpdater(RecvLane.class, SendLane.Resumable.class, "waiter");

    /** Pushed data [off, off + data.remaining()) or the part's end. */
    private static final class Piece {
        ByteBuffer data;
        ReadBuf buf;
        long off;
        final Object end;
        final boolean paid;
        volatile Piece next;

        Piece(ByteBuffer data, ReadBuf buf, long off, Object end, boolean paid) {
            this.data = data;
            this.buf = buf;
            this.off = off;
            this.end = end;
            this.paid = paid;
        }
    }

    private final SessionRuntime driver;
    private final Session core;
    private final Stream st;
    @Override String asyncOperations() { return "read (readAsync or readChunkAsync)"; }
    private volatile long cut = Long.MAX_VALUE;
    private volatile boolean finKnown;
    private static final AtomicLongFieldUpdater<RecvLane> READ =
            AtomicLongFieldUpdater.newUpdater(RecvLane.class, "read");
    private volatile long read;
    private static final AtomicLongFieldUpdater<RecvLane> DROPPED =
            AtomicLongFieldUpdater.newUpdater(RecvLane.class, "dropped");
    private volatile long dropped;
    private volatile long reportBytes;
    private volatile boolean endSeen;
    // The readiness state, readable from any thread without the turn: how far data was pushed (loop), how far the
    // reader consumed (turn holder), and whether the end was pushed (loop).
    private volatile long pushedTo;
    private volatile long applicationOrigin;
    private volatile long consumedTo;
    private volatile boolean endPushed;
    /** The waits for something to read, any number at once; each is woken once and checks again. */
    private static final class ReadyWaiters extends java.util.concurrent.ConcurrentLinkedQueue<Ready> {
        @Serial
        private static final long serialVersionUID = 1L;
    }
    private static final AtomicReferenceFieldUpdater<RecvLane, ReadyWaiters> WAITERS =
            AtomicReferenceFieldUpdater.newUpdater(RecvLane.class, ReadyWaiters.class, "readyWaiters");
    private volatile ReadyWaiters readyWaiters;

    private void enqueueReady(Ready ready) {
        if (readyWaiters == null) WAITERS.compareAndSet(this, null, new ReadyWaiters());
        readyWaiters.add(ready);
    }

    /** Withdraws a cancelled or expired readiness wait from the waiters. */
    private void withdrawReady(Operation<?> op) {
        if (readyWaiters != null && op instanceof Ready r) readyWaiters.remove(r);
    }
    private interface Ready { void ready(); }
    /** Set on the loop when the part was stopped or released: nothing more is reported or kept. */
    private volatile boolean closed;
    /** What reads report once closed; null: the part was stopped or released locally. */
    private volatile CoreException closedWith;
    /** Set by the application's stop: reads fail at once, before the loop closes the lane. */
    private volatile boolean stopped;
    /** Set plainly by the waiting thread; taken out only through {@link #WAITER}. */
    private volatile SendLane.Resumable waiter;
    private static final AtomicIntegerFieldUpdater<RecvLane> DIRTY =
            AtomicIntegerFieldUpdater.newUpdater(RecvLane.class, "dirty");
    private volatile int dirty;
    @Override public void run() { reported(); }
    // Turn holder only.
    // The lane itself is the initial SPSC link, before any real node exists.
    private volatile Piece first;
    private Piece head;

    private Piece nextPiece() { return head == null ? first : head.next; }
    private long unreported;
    // Loop only.
    private Piece tail;
    private boolean ended;
    /** Whether {@link #consumedTo} started at the first pushed offset; loop only. */
    private boolean based;
    private boolean endReported;
    private Runnable hostReader;
    /** Told a failed end (reset, local stop, session end) once it is pushed; loop only. */
    private java.util.function.Consumer<CoreException> endWatcher;
    @Override public void wake() { pump(); }

    RecvLane(SessionRuntime driver, Stream st) {
        this.driver = driver;
        this.core = driver.core;
        this.st = st;
    }

    // ---- reader side (the turn holder) ----

    /** The next piece or end, or null when nothing is pushed yet; drops what lies beyond the cut. */
    private Piece peek() {
        while (true) {
            Piece p = nextPiece();
            if (p == null || p.end != null) return p;
            long c = cut;
            int rem = p.data.remaining();
            if (rem > 0 && p.off < c) return p;
            if (rem > 0) {
                DROPPED.addAndGet(this, rem);
                unreported += rem;
                p.data.position(p.data.limit());
            }
            release(p);
        }
    }

    private void release(Piece p) {
        finishPiece(p, false);
    }

    private void finishPiece(Piece p, boolean moved) {
        if (head == null) first = null;
        head = p;
        ReadBuf buf = p.buf;
        p.buf = null;
        p.data = null;
        try {
            if (buf != null && !moved) buf.unref();
        } finally {
            if (p.paid) core.receiving().releaseLaneView();
        }
    }

    /** The end outcome once the reader reached it: StreamRecv.FIN or a CoreException. */
    private Object reachEnd(Piece p) {
        if (!endSeen) {
            endSeen = true;
            report();
        }
        return p.end;
    }

    private void consumed(int n) {
        READ.addAndGet(this, n);
        // The loop sets the origin before publishing the first piece. Only the turn holder advances it.
        long next = consumedTo + n;
        consumedTo = next;
        unreported += n;
        if (unreported >= reportBytes) report();
    }

    private void report() {
        unreported = 0;
        if (dirty == 0 && DIRTY.compareAndSet(this, 0, 1) && !driver.mailbox().offer(this)) dirty = 0;
    }

    /**
     * Copies available data into dst: the count, StreamRecv.FIN at the end, a CoreException
     * at a failed end, or null when nothing is available (the caller waits).
     */
    private Object take(ByteBuffer dst) {
        if (closed || stopped) return closedOutcome();
        Piece p = peek();
        if (p == null) return null;
        if (p.end != null) return reachEnd(p);
        int n = 0;
        while (p != null && p.end == null && dst.hasRemaining()) {
            long room = cut - p.off; // One read of cut: a reset may lower it after peek took the piece.
            if (room <= 0) { p = peek(); continue; }
            long lim = Math.min(p.data.remaining(), room);
            int c = (int) Math.min(lim, dst.remaining());
            Bufs.put(dst, dst.position(), p.data, p.data.position(), c);
            dst.position(dst.position() + c);
            p.data.position(p.data.position() + c);
            p.off += c;
            n += c;
            if (p.data.hasRemaining() && p.off < cut) break;
            p = peek();
        }
        if (n == 0 && p != null && p.end != null) return reachEnd(p); // The cut dropped the rest.
        consumed(n);
        return n;
    }

    // A direct relay retains the read turn until its destination settles.
    // The lane itself keeps an unlendable view alive for a copying write.
    private volatile AsyncRead pinned;

    private Object pin(AsyncRead request) {
        if (closed || stopped) return closedOutcome();
        for (;;) {
            Piece p = peek();
            if (p == null) return null;
            if (p.end != null) return reachEnd(p);
            int n = (int) Math.min(Math.min(request.max, p.data.remaining()), cut - p.off);
            if (n <= 0) continue;
            ByteBuffer view = Bufs.slice(p.data, p.data.position(), n);
            ReadBuf loan = core.receiving().loans().acquire(p.buf, false);
            pinned = request;
            return new StreamRecv.Chunk(view, loan, false);
        }
    }

    public void settleRelay(Operation<?> request, int accepted, boolean last) {
        if (request == null || pinned != request) return;
        if (last) pinned = null;
        try {
            if (accepted == 0) return;
            Piece p = nextPiece();
            if (p == null || p.off != consumedTo || accepted < 0 || accepted > p.data.remaining())
                throw new IllegalStateException("stale relay range");
            p.data.position(p.data.position() + accepted);
            p.off += accepted;
            if (!p.data.hasRemaining()) release(p);
            consumed(accepted);
        } finally {
            if (last) leave();
        }
    }

    /** Takes up to max bytes without copying: a chunk (data, owned reference), FIN, an outcome, or null. */
    private Object takeChunk(int max) { return takeChunk(max, null); }

    private Object takeChunk(int max, java.util.function.Predicate<ReadBuf> fits) {
        if (closed || stopped) return closedOutcome();
        Piece p = peek();
        if (p == null) return null;
        if (p.end != null) return reachEnd(p);
        long room = cut - p.off; // One read of cut: a reset may lower it after peek took the piece.
        if (room <= 0) return takeChunk(max, fits); // The next peek drops the piece.
        int c = (int) Math.min(Math.min(p.data.remaining(), room), max);
        boolean whole = c == p.data.remaining();
        ByteBuffer d = whole ? p.data : Bufs.slice(p.data, p.data.position(), c);
        var loans = core.receiving().loans();
        ReadBuf buf = fits != null ? loans.transfer(p.buf, whole, fits)
                : hostReader != null ? core.receiving().hostLoan(p.buf, whole, hostReader) : loans.acquire(p.buf, whole);
        if (buf == null) return CoreException.of(CoreException.Reason.CHUNK_BUDGET);
        if (whole) {
            finishPiece(p, true);
        } else {
            p.data.position(p.data.position() + c);
            p.off += c;
            if (p.off >= cut) release(p);
        }
        consumed(c);
        return new StreamRecv.Chunk(d, buf, false);
    }

    private CoreException closedOutcome() {
        CoreException c = closedWith;
        return c != null ? c : CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, -1));
    }

    private boolean available() {
        return closed || stopped || peek() != null;
    }

    /** Releases the turn; a lane closed meanwhile is emptied by whoever holds the turn last. */
    private void leave() {
        releaseTurn();
        if (closed && tryEnter()) {
            discard();
            releaseTurn();
        }
    }

    private void discard() {
        for (Piece p; (p = nextPiece()) != null; ) release(p);
    }

    /** Asks for more data; false when r was resumed already. */
    private boolean awaitData(SendLane.Resumable r) {
        waiter = r;
        if (r instanceof Operation<?> op) op.pause();
        if (unreported > 0 || read + dropped > 0) report();
        return !(available() && WAITER.compareAndSet(this, r, null));
    }

    /** Reads at least one byte into dst, waiting until deadline: the count, -1 at FIN; throws the part's failure. */
    public int read(ByteBuffer dst, long deadline) throws CoreException, InterruptedIOException {
        if (!tryEnter()) SendLane.waitTurn(driver, this, deadline, 0);
        try {
            SendLane.Blocked self = null;
            while (true) {
                Object r = take(dst);
                if (r != null) return result(r);
                if (self == null) self = new SendLane.Blocked();
                if (!awaitData(self)) continue;
                while (waiter == self) {
                    if (Thread.currentThread().isInterrupted() || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) {
                        if (WAITER.compareAndSet(this, self, null)) throw SendLane.interrupted(0);
                        break;
                    }
                    self.park(deadline);
                }
            }
        } finally {
            leave();
        }
    }

    /**
     * Reads what is available into dst without waiting for data: the count, 0 when nothing is readable now, -1 at FIN;
     * throws the part's failure. A busy direction also returns zero, even on the completion thread.
     */
    public int tryRead(ByteBuffer dst) throws CoreException {
        if (!tryEnter()) return 0;
        try {
            Object r = take(dst);
            return r == null ? 0 : result(r);
        } finally {
            leave();
        }
    }

    /**
     * The readiness now: the bytes readable, -1 when the next read reports the part's end (FIN, a reset, a local stop,
     * the session's end), 0 when nothing is readable. Without the turn: the bytes are counted from the offsets.
     */
    public long readableNow() {
        if (closed || stopped) return -1;
        long n = Math.min(pushedTo, cut) - consumedTo;
        if (n > 0) return n;
        return endPushed ? -1 : 0;
    }

    /** Application read position in the core's stream coordinate system. */
    public long readOffset() { return consumedTo; }
    /** Removes the opening preamble from a position in the stream's wire coordinates. */
    public long applicationOffset(long wireOffset) { return wireOffset - applicationOrigin; }
    /** Reliable Size of the latest reset, or MAX_VALUE while there is no reset. */
    public long reliableCut() { return cut; }
    /** Whether the source announced a final offset with FIN. */
    public boolean finKnown() { return finKnown; }

    private void wakeReady() {
        if (readyWaiters == null) return;
        for (Ready r; (r = readyWaiters.poll()) != null; ) r.ready();
    }

    /** A thread waiting for readiness. */
    private static final class ReadyThread implements Ready {
        private final Thread thread = Thread.currentThread();
        volatile boolean fired;
        @Override public void ready() { fired = true; java.util.concurrent.locks.LockSupport.unpark(thread); }
    }

    /**
     * Waits until deadline for something to read, without taking it and without the turn, so it never queues behind a
     * read and any number of waits proceed at once: the bytes readable now, or -1 when the next read reports the
     * part's end, which that read then reports in its own form, once. Fails only with its own bound.
     */
    public long awaitReadable(long deadline) throws InterruptedIOException {
        while (true) {
            long r = readableNow();
            if (r != 0) return r;
            ReadyThread w = new ReadyThread();
            enqueueReady(w);
            r = readableNow(); // after registering: a push between the two checks wakes w
            if (r != 0) { readyWaiters.remove(w); return r; }
            while (!w.fired) {
                if (Thread.currentThread().isInterrupted() || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) {
                    readyWaiters.remove(w);
                    throw SendLane.interrupted(0);
                }
                if (deadline == Long.MAX_VALUE) java.util.concurrent.locks.LockSupport.park(w);
                else java.util.concurrent.locks.LockSupport.parkNanos(w, deadline - System.nanoTime());
            }
        }
    }

    /** Takes up to max bytes without copying, waiting until deadline; null at FIN. */
    public StreamRecv.Chunk readChunk(int max, long deadline) throws CoreException, InterruptedIOException {
        if (!tryEnter()) SendLane.waitTurn(driver, this, deadline, 0);
        try {
            SendLane.Blocked self = null;
            while (true) {
                Object r = takeChunk(max);
                if (r != null) return chunkResult(r);
                if (self == null) self = new SendLane.Blocked();
                if (!awaitData(self)) continue;
                while (waiter == self) {
                    if (Thread.currentThread().isInterrupted() || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) {
                        if (WAITER.compareAndSet(this, self, null)) throw SendLane.interrupted(0);
                        break;
                    }
                    self.park(deadline);
                }
            }
        } finally {
            leave();
        }
    }

    private static int result(Object r) throws CoreException {
        if (r instanceof Integer n) return n;
        if (r == StreamRecv.FIN) return -1;
        throw (CoreException) r;
    }

    private static StreamRecv.Chunk chunkResult(Object r) throws CoreException {
        if (r instanceof StreamRecv.Chunk c) return c;
        if (r == StreamRecv.FIN) return null;
        throw (CoreException) r;
    }

    /** The application stopped the part: reads fail from now on. */
    public void stopLocally() {
        stopped = true;
        wakeReady();
    }

    /** Waits until operations that hold or wait for the direction have ended. */
    public void quiesce() throws InterruptedIOException {
        if (!tryEnter()) SendLane.waitTurn(driver, this, Long.MAX_VALUE, 0);
        leave();
    }

    // ---- asynchronous reads ----

    /** A read run by its turn holder: first the caller, later the completion context. */
    private final class AsyncRead extends Operation<Object> implements SendLane.Resumable, Turn.Waiting {
        private final ByteBuffer dst;
        /** The chunk limit of a chunk read (no dst). */
        private final int max;
        private final boolean relay;

        private final java.util.function.Predicate<ReadBuf> fits;

        AsyncRead(ByteBuffer dst, int max, long deadline, java.util.function.Predicate<ReadBuf> fits, boolean relay) {
            super(RecvLane.this.driver, self -> ((AsyncRead) self).withdraw(), deadline);
            this.relay = relay;
            this.fits = fits;
            this.dst = dst;
            this.max = max;
        }

        private void withdraw() {
            if (WAITER.compareAndSet(RecvLane.this, this, null)) leave();
            else RecvLane.this.remove(this);
        }

        @Override public boolean take() {
            if (!grant()) return false;
            resume();
            return true;
        }

        @Override public void resume() {
            driver.completions().execute(this::step);
        }

        void step() {
            if (!begin()) { leave(); return; }
            while (true) {
                Object r = relay ? pin(this) : dst != null ? RecvLane.this.take(dst) : takeChunk(max, fits);
                if (r != null) {
                    finish(dst != null ? asRead(r) : r); // a chunk read reports FIN itself
                    if (!relay || !(r instanceof StreamRecv.Chunk)) leave();
                    return;
                }
                if (awaitData(this)) return;
                if (!begin()) { leave(); return; }
            }
        }

        private static Object asRead(Object r) { return r == StreamRecv.FIN ? Integer.valueOf(-1) : r; }
    }

    /**
     * Starts an asynchronous read into dst (or, when dst is null, a chunk read of up to max).
     * The outcome is the count (-1 at FIN), a StreamRecv.Chunk, StreamRecv.FIN, or a core outcome.
     */
    public Operation<Object> readAsync(ByteBuffer dst, int max, long deadline,
                                       java.util.function.Predicate<ReadBuf> fits, boolean relay) {
        AsyncRead op = new AsyncRead(dst, max, deadline, fits, relay);
        op.armDeadline();
        if (tryEnterAsync()) {
            if (op.grant()) op.step();
            else leave();
        } else {
            enqueue(op);
        }
        return op;
    }

    /** An asynchronous wait for readiness: it holds no turn, and the loop's pushes wake it. */
    private final class ReadyWait extends Operation<Object> implements Ready {
        /** The wait's report: the bytes readable, -1 at the end. */
        volatile long readable;

        ReadyWait(long deadline) {
            super(RecvLane.this.driver, RecvLane.this::withdrawReady, deadline);
        }

        @Override public void ready() { driver.completions().execute(this::step); }

        void step() {
            if (!begin()) return;
            long r = readableNow();
            if (r != 0) { readable = r; finish(true); return; }
            enqueueReady(this);
            pause();
            r = readableNow(); // after registering: a push between the two checks wakes this
            if (r != 0 && readyWaiters.remove(this)) ready();
        }
    }

    /**
     * Starts an asynchronous {@link #awaitReadable}: completes TRUE once something can be read
     * ({@link #readable(Operation)} then tells how much, -1 for the end of any kind). Takes nothing, holds no turn.
     */
    public Operation<Object> awaitReadableAsync(long deadline) {
        ReadyWait op = new ReadyWait(deadline);
        op.armDeadline();
        if (op.grant()) op.step();
        return op;
    }

    /** What a completed {@link #awaitReadableAsync} reported: the bytes readable, -1 at the end. */
    public static long readable(Operation<?> op) {
        return op instanceof ReadyWait r ? r.readable : 0;
    }

    // ---- loop side ----

    /** Pushes what the core can deliver and the end, wakes the waiting reader, re-registers. */
    void pump() {
        if (closed || ended) return;
        long c = core.receiving().pushCut(st);
        boolean f = core.receiving().finKnown(st);
        boolean changed = c != cut || f != finKnown;
        cut = c;
        finKnown = f;
        if (changed && endWatcher != null) endWatcher.accept(null);
        boolean pushed = false;
        reportBytes = core.receiving().laneReportBytes(st);
        while (core.receiving().hasQueued(st)) {
            boolean paid = !core.receiving().packed(st) && core.receiving().reserveLaneView();
            if (!paid) {
                reportBytes = 1;
                applyReport();
                if (core.receiving().pushOutstanding(st)) break;
            }
            long off = core.receiving().pushed(st);
            StreamRecv.Chunk ch = core.receiving().push(st, PIECE);
            if (ch == null) {
                if (paid) core.receiving().releaseLaneView();
                break;
            }
            long to = off + ch.data().remaining(); // before the reader may take from the piece
            if (!based) {
                based = true;
                applicationOrigin = off;
                consumedTo = off;
            } // offsets need not start at 0; nothing was pushed to consume yet
            append(new Piece(ch.data(), ch.buf(), off, null, paid));
            pushedTo = to;
            pushed = true;
        }
        Object end = core.receiving().pushEnd(st);
        if (end != null) {
            ended = true;
            append(new Piece(null, null, 0, end, false));
            endPushed = true;
            pushed = true;
            if (end instanceof CoreException failure && endWatcher != null) endWatcher.accept(failure);
            core.receiving().cancelReadWait(st, this);
        } else {
            core.receiving().waitRead(st, this);
        }
        if (pushed) {
            SendLane.Resumable w = waiter;
            if (w != null && WAITER.compareAndSet(this, w, null)) w.resume();
            if (hostReader != null) hostReader.run();
            wakeReady();
        }
    }

    private void append(Piece p) {
        if (tail == null) first = p;
        else tail.next = p;
        tail = p;
    }

    /** Applies the reader's consumption report, then pushes what the window now admits. */
    private void reported() {
        dirty = 0;
        if (closed) return;
        applyReport();
        pump();
    }

    private void applyReport() {
        long r = READ.getAndSet(this, 0), d = DROPPED.getAndSet(this, 0);
        core.receiving().laneConsumed(st, r, d);
        if (endSeen && !endReported) {
            endReported = true;
            core.receiving().laneEnded(st);
        }
    }

    /** Stops the lane before a local stop or release: takes the last report, then releases what was pushed. */
    void close() {
        if (closed) return;
        if (closedWith == null) applyReport();
        closed = true;
        if (hostReader != null) core.receiving().cancelLoanWait(hostReader);
        core.receiving().cancelReadWait(st, this);
        SendLane.Resumable w = WAITER.getAndSet(this, null);
        if (w != null) w.resume();
        wakeReady();
        if (tryEnter()) {
            discard();
            releaseTurn();
        }
        // An end the reader already took is no failure for the watcher, however the stream is released after it.
        if (endWatcher != null && !endReported) endWatcher.accept(closedOutcome());
    }

    /** Calls the watcher with a failed end once pushed, or with null when the source final offset changes. */
    void watchEnd(java.util.function.Consumer<CoreException> watcher) {
        endWatcher = watcher;
        if (watcher == null) return;
        if (closed) { if (!endReported) watcher.accept(closedOutcome()); }
        else if (ended && tail.end instanceof CoreException failure) watcher.accept(failure);
        else if (finKnown || cut != Long.MAX_VALUE) watcher.accept(null);
    }

    /** The session ended: like the core, which drops every buffer, the lane releases what it holds; reads report outcome. */
    void sessionEnded(CoreException outcome) {
        if (closed || endSeen) return;
        closedWith = outcome;
        close();
        if (hostReader != null) hostReader.run();
    }

    // ---- a loop-run reader (a nested-session carrier) ----

    /** Makes the loop this direction's only reader; reader runs after each push. */
    public void hostReader(Runnable reader) {
        if (hostReader != null) core.receiving().cancelLoanWait(hostReader);
        hostReader = reader;
    }

    /** A loop-run reader's take: like a chunk read, never waiting; its consumption applies at once. */
    public Object hostTake(int max) {
        Object r = takeChunk(max);
        if (r instanceof CoreException error && error.reason() == CoreException.Reason.CHUNK_BUDGET) {
            core.receiving().waitLoan(hostReader);
            r = takeChunk(max);
            if (r instanceof CoreException retry && retry.reason() == CoreException.Reason.CHUNK_BUDGET) return null;
        }
        core.receiving().cancelLoanWait(hostReader);
        unreported = 0;
        if (!closed) applyReport();
        return r;
    }
}
