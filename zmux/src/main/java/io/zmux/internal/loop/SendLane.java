package io.zmux.internal.loop;

import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.SendBacking;
import io.zmux.internal.core.Stream;
import io.zmux.internal.core.StreamError;
import io.zmux.internal.core.StreamRecv;
import io.zmux.internal.util.Bufs;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * The sending direction of one stream between its writers and the session's loop
 * (the send buffer). The turn holder reserves a maximal prefix and
 * publishes prepaid ranges on an SPSC ring. The loop makes those ranges
 * schedulable without copying or charging a second time.
 *
 * <p>A write returns once its bytes are in the lane. A STOP_SENDING, reset or session end
 * that races it can drop them; the error is reported by the next write or by
 * {@link #finish}, which waits for the loop (as TCP reports an RST).
 *
 * <p>Ownership:
 * the ring's tail and {@code finished} belong to the turn holder. The producer and loop
 * claim the appendable entry exclusively for extension or retirement. The
 * ring's head and everything the core sees belong to the loop.
 */
public final class SendLane extends Turn implements Mailbox.Command {
    private static final int BLOCK = SendBacking.BLOCK_BYTES;
    private static final AtomicReferenceFieldUpdater<SendLane, Resumable> WAITER =
            AtomicReferenceFieldUpdater.newUpdater(SendLane.class, Resumable.class, "waiter");
    private static final AtomicReferenceFieldUpdater<SendLane, BackingNeed> BACKING_NEEDED =
            AtomicReferenceFieldUpdater.newUpdater(SendLane.class, BackingNeed.class, "backingNeeded");

    /** Something that waits for room: resumed by whoever takes it out of {@link #waiter}. */
    interface Resumable {
        void resume();
    }

    /** A ring entry: a block range the holder may still extend, a chunk, or FIN. */
    private static final class Entry {
        private static final AtomicReferenceFieldUpdater<Entry, CarrierCharge.Slice> CHARGE =
                AtomicReferenceFieldUpdater.newUpdater(Entry.class, CarrierCharge.Slice.class, "charge");

        private volatile ReadBuf buf;
        private ByteBuffer view;
        private final boolean paidView;
        private final boolean block;
        private volatile boolean sealed;
        final int from;
        volatile int to;
        final Operation<?> fin;
        // CHARGE atomically detaches the charge so only one caller can claim it. Final would make CHARGE read-only.
        @SuppressWarnings("FieldMayBeFinal")
        private volatile CarrierCharge.Slice charge;
        volatile Entry next;

        Entry(ReadBuf buf, ByteBuffer view, int from, int to, Operation<?> fin) {
            this(buf, view, from, to, fin, null, false);
        }

        Entry(ReadBuf buf, ByteBuffer view, int from, int to, Operation<?> fin, CarrierCharge.Slice charge, boolean paidView) {
            this.buf = buf;
            this.view = view;
            this.from = from;
            this.to = to;
            this.fin = fin;
            this.charge = charge;
            this.paidView = paidView;
            this.block = view == null && fin == null && buf != null;
        }

        boolean block() { return block; }

        void release() {
            ReadBuf owner = buf;
            buf = null;
            view = null;
            if (owner != null) owner.unref();
        }

        CarrierCharge.Slice takeCharge() {
            return charge == null ? null : CHARGE.getAndSet(this, null);
        }
    }

    private final SessionRuntime driver;
    private final Session core;
    private final Stream st;
    private final SendBacking backing;
    private volatile BackingNeed backingNeeded;
    private volatile boolean producerClosed;
    private volatile boolean consumerClosed;
    private static final AtomicIntegerFieldUpdater<SendLane> DISCARDED =
            AtomicIntegerFieldUpdater.newUpdater(SendLane.class, "discarded");
    private volatile int discarded;
    @Override String asyncOperations() { return "write (writeAsync, writeChunkAsync or finishAsync)"; }
    /**
     * The core outcome every later write reports: a published copy, never a state of the lane's
     * own. Only {@link #terminate} writes it, on the loop, with an outcome the core produced (its
     * push through LaneTable, or an exception a core call threw); application threads read it
     * without a loop round trip on the write fast path, which is why the copy exists.
     */
    private volatile CoreException terminal;
    /** Set plainly by the waiting thread; taken out only through {@link #WAITER}. */
    private volatile Resumable waiter;
    private volatile int waitingBytes;
    private static final AtomicIntegerFieldUpdater<SendLane> DIRTY =
            AtomicIntegerFieldUpdater.newUpdater(SendLane.class, "dirty");
    private volatile int dirty;
    @Override public void run() { drain(); }

    @Override public void abandon(Throwable outcome) {
        sessionEnded(CoreException.session(driver.terminal()));
    }

    // Only the turn holder links entries or finishes. Both sides may claim the idle tail.
    private Entry tail;
    private static final AtomicReferenceFieldUpdater<SendLane, Entry> APPENDABLE =
            AtomicReferenceFieldUpdater.newUpdater(SendLane.class, Entry.class, "appendable");
    private volatile Entry appendable;
    private boolean finished;
    // Loop only.
    // The lane publishes the first entry. Subsequent links belong to the
    // preceding entry, with the same single-producer/single-consumer ordering.
    private volatile Entry first;
    private Entry head;
    private int headPos;
    private volatile boolean limitedTry;
    private boolean hostOwned;
    @Override public void wake() {
        drain();
        backing.wakeObservers();
    }

    @Override void releaseTurn() {
        super.releaseTurn();
        backing.wakeObservers();
    }
    /** Told the lane's outcome once it ends; loop only. */
    private java.util.function.Consumer<CoreException> endWatcher;

    SendLane(SessionRuntime driver, Stream st) {
        this.driver = driver;
        this.core = driver.core;
        this.st = st;
        backing = core.sending().backing(st);
    }

    // ---- writer side (application threads, completion context) ----

    /** The outcome a write reports now, or null. */
    private CoreException ended() {
        CoreException t = terminal;
        if (t != null) return t;
        if (finished) return CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, -1));
        return null;
    }

    private int fill(ByteBuffer src) { return fillChunk(src, null); }

    private void sealBlock() {
        Entry current = APPENDABLE.getAndSet(this, null);
        if (current != null) current.sealed = true;
    }

    private int fillChunk(ByteBuffer data, ReadBuf buf) {
        return fillChunk(data, buf, null, 0);
    }

    /** Claim the tail before pricing it. Nothing in the loop can retire it
     * between reservation and publication. A receipt carries its own range. */
    private int fillChunk(ByteBuffer data, ReadBuf buf, CarrierCharge charge, long offset) {
        int want = data.remaining();
        if (want == 0) return 0;
        if (charge != null && core.sending().logicalRoom(st) == 0) return 0;
        if (charge != null && !backing.prepareReceipt(charge)) {
            backingNeeded = new BackingNeed(SendBacking.Need.receipt(charge.backingBytes()));
            return 0;
        }
        Entry current = appendable == null ? null : APPENDABLE.getAndSet(this, null);
        int tailRoom = current == null || charge != null ? 0 : BLOCK - current.to;
        int left = 0;
        try {
            int grant = core.sending().reservePrefix(st, want, 1, tailRoom, buf);
            left = grant;
            if (grant == 0) {
                if (core.sending().logicalRoom(st) > 0)
                    backingNeeded = new BackingNeed(backing.minimum(buf, 1, 0, charge == null ? 0 : charge.heldBytes()));
                return 0;
            }
            boolean paid = backing.sliceGranted();
            if ((paid || charge != null || backing.freshGranted()) && current != null) {
                current.sealed = true;
                current = null;
            }
            while (left > 0) {
                int from = current == null ? 0 : current.to;
                int n = paid ? left : Math.min(left, BLOCK - from);
                ReadBuf owner = paid ? buf : current == null ? backing.grantedBlock() : current.buf;
                ByteBuffer view = null;
                if (paid) {
                    owner.ref();
                    view = Bufs.slice(data, data.position(), n);
                    data.position(data.position() + n);
                } else {
                    data.get(owner.data().array(), from, n);
                    if (charge != null) view = Bufs.slice(owner.data(), from, n);
                }
                CarrierCharge.Slice receipt = null;
                if (charge != null) {
                    charge.retain();
                    charge.enqueued(n);
                    receipt = new CarrierCharge.Slice(charge, offset);
                    offset += n;
                }
                core.sending().settle(st, n, 0, false);
                left -= n;
                if (view != null) link(new Entry(owner, view, from, from + n, null, receipt, paid));
                else {
                    if (current == null) {
                        current = new Entry(owner, null, from, from + n, null);
                        link(current);
                    } else current.to = from + n;
                    if (current.to == BLOCK) {
                        current.sealed = true;
                        current = null;
                    }
                }
            }
            return grant;
        } finally {
            if (left > 0) {
                core.sending().settle(st, 0, left, false);
            }
            if (current != null) appendable = current;
            if (current != null || data.remaining() != want || backingNeeded != null) markDirty();
        }
    }

    private void link(Entry e) {
        if (tail == null) first = e;
        else tail.next = e;
        tail = e;
    }

    /** A queued release belongs to the write that requested it. */
    private final class BackingNeed implements Runnable {
        private final SendBacking.Need plan;
        private volatile boolean delivered;

        BackingNeed(SendBacking.Need plan) { this.plan = plan; }

        @Override public void run() {
            delivered = true;
            if (BACKING_NEEDED.compareAndSet(SendLane.this, this, null)) markDirty();
            else backing.cancelWait(this);
        }
    }

    private void cancelBackingWait() {
        backingNeeded = null;
        backing.cancelWait(null);
    }

    private boolean impossible() {
        BackingNeed need = backingNeeded;
        if (need == null || !backing.impossible(need.plan)) return false;
        cancelBackingWait();
        return true;
    }

    private boolean hasRoom() { return backingNeeded == null && core.sending().logicalRoom(st) > 0; }

    private void closeProducer() {
        if (producerClosed) return;
        sealBlock();
        producerClosed = true;
        if (!markDirty()) consumerClosed = true;
        discardAbandoned();
    }

    private void discardAbandoned() {
        if (!consumerClosed || !producerClosed || !DISCARDED.compareAndSet(this, 0, 1)) return;
        for (Entry e = head == null ? first : head; e != null; e = e.next) {
            if (e.paidView && e.buf != null) backing.releaseSlice();
            releaseCharge(e.takeCharge());
            e.release();
            if (e.fin != null) e.fin.settle(terminal);
        }
    }

    private void closeIdleProducer() {
        if (!producerClosed && tryEnter()) {
            try { closeProducer(); }
            finally { releaseTurn(); }
        }
    }

    private void leaveTurn() {
        cancelBackingWait();
        if (terminal != null) closeProducer();
        releaseTurn();
        if (terminal != null) closeIdleProducer();
    }

    // Retiring a drained tail must never take the writer's turn between
    // awaitWritable and tryWrite. An append may have completed since consume.
    private void retireTail(Entry e) {
        if (e == null || !e.block() || e.buf == null || !APPENDABLE.compareAndSet(this, e, null)) return;
        consume(e);
        e.release();
    }

    private boolean markDirty() {
        if (dirty != 0 || !DIRTY.compareAndSet(this, 0, 1) || driver.mailbox().offer(this)) return true;
        dirty = 0;
        return false;
    }

    /** Asks the loop for more room and parks r until it is resumed; false when r was resumed already. */
    private boolean awaitRoom(Resumable r, int remaining) {
        waitingBytes = remaining;
        waiter = r;
        if (r instanceof Operation<?> op) op.pause(); // After publishing: a cancel then finds it.
        if (dirty == 0 && DIRTY.compareAndSet(this, 0, 1) && !driver.mailbox().offer(this)) dirty = 0;
        // The loop may have granted (or ended the lane) before seeing the waiter.
        return !((hasRoom() || terminal != null) && WAITER.compareAndSet(this, r, null));
    }

    /** Writes without waiting: what room admits now; 0 while another write holds the direction. */
    public int tryWrite(ByteBuffer src) throws CoreException {
        CoreException e = ended();
        if (e != null) throw e;
        if (!tryEnter()) return 0;
        try {
            e = ended();
            if (e != null) throw e;
            int n = fill(src);
            if (n == 0 && impossible()) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
            if (src.hasRemaining() && backingNeeded == null && core.sending().logicalRoom(st) == 0) {
                limitedTry = true;
                markDirty();
            }
            return n;
        } finally {
            leaveTurn();
        }
    }

    /** Writes all of src (data is null) or all of chunk's data, waiting until deadline for the turn and room. */
    public void write(ByteBuffer src, ByteBuffer data, ReadBuf buf, long deadline) throws CoreException, InterruptedIOException {
        ByteBuffer from = data != null ? data : src;
        int start = from.position();
        CoreException e = ended();
        if (e != null) throw e;
        if (!tryEnter()) waitTurn(deadline, 0);
        try {
            Blocked self = null;
            while (true) {
                e = ended();
                if (e != null) throw e;
                if (data != null) fillChunk(data, buf); else fill(src);
                if (!from.hasRemaining()) return;
                if (impossible()) throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
                if (self == null) self = new Blocked();
                parkForRoom(self, deadline, from.position() - start, from.remaining());
            }
        } finally {
            leaveTurn();
        }
    }

    private long quoteCopy() throws CoreException {
        CoreException error = ended();
        if (error != null) throw error;
        if (!turnAvailable()) return 0;
        Entry current = appendable;
        long room = core.sending().writable(st, current == null ? 0 : BLOCK - current.to);
        if (room == 0 && current == null && backing.impossible(backing.minimum(null, 1, 0, 0)))
            throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
        return turnAvailable() ? room : 0;
    }

    /** Publish local interest before checking the budget. Each sleep has its own identity. */
    public long awaitWritable(long deadline) throws CoreException, InterruptedIOException {
        for (;;) {
            long room = quoteCopy();
            if (room > 0) return room;
            if (Thread.currentThread().isInterrupted()
                    || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) throw interrupted(0);
            if (driver.onCompletionContext() && asyncPending())
                throw new io.zmux.CompletionThreadBlockedException("pending asynchronous write needs this thread");
            Blocked self = new Blocked();
            var signalled = new java.util.concurrent.atomic.AtomicBoolean();
            Runnable wake = () -> {
                signalled.set(true);
                self.resume();
            };
            backing.watch(wake);
            try {
                markDirty();
                room = quoteCopy();
                if (room > 0) return room;
                if (turnAvailable() && core.sending().logicalRoom(st) > 0) backing.observeCopy(wake);
                if (!signalled.get()) self.park(deadline);
            } finally {
                backing.unwatch(wake);
                markDirty();
            }
        }
    }

    /** Parks the turn holder until the loop resumes it with room or an end; bytes is what it wrote so far. */
    private void parkForRoom(Blocked self, long deadline, int bytes, int remaining) throws InterruptedIOException {
        if (!awaitRoom(self, remaining)) return;
        while (waiter == self) {
            if (Thread.currentThread().isInterrupted() || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) {
                if (WAITER.compareAndSet(this, self, null)) {
                    cancelBackingWait();
                    markDirty();
                    throw interrupted(bytes);
                }
                return; // Resumed meanwhile: take room.
            }
            self.park(deadline);
        }
    }

    static InterruptedIOException interrupted(int bytes) {
        InterruptedIOException x = Thread.currentThread().isInterrupted()
                ? new InterruptedIOException("interrupted") : new SocketTimeoutException("timed out");
        x.bytesTransferred = bytes;
        return x;
    }

    /** A blocked writer: one parked thread. */
    static final class Blocked implements Resumable, Turn.Waiting {
        private final Thread thread = Thread.currentThread();
        private final java.util.concurrent.atomic.AtomicInteger state = new java.util.concurrent.atomic.AtomicInteger();

        @Override public void resume() { java.util.concurrent.locks.LockSupport.unpark(thread); }

        @Override public boolean take() {
            if (!state.compareAndSet(0, 1)) return false;
            java.util.concurrent.locks.LockSupport.unpark(thread);
            return true;
        }

        boolean cancel() { return state.compareAndSet(0, 2); }

        boolean granted() { return state.get() == 1; }

        void park(long deadline) {
            if (deadline == Long.MAX_VALUE) java.util.concurrent.locks.LockSupport.park(this);
            else java.util.concurrent.locks.LockSupport.parkNanos(this, deadline - System.nanoTime());
        }
    }

    /** Waits for the turn behind earlier operations; on timeout nothing was written. */
    static void waitTurn(SessionRuntime driver, Turn turn, long deadline, int bytes) throws InterruptedIOException {
        Blocked w = new Blocked();
        turn.enqueue(w);
        // Checked once queued: nothing gets ahead of w afterwards.
        if (!w.granted() && driver.onCompletionContext() && turn.asyncAhead(w) && w.cancel()) {
            turn.remove(w);
            throw new io.zmux.CompletionThreadBlockedException("a blocking stream call on the session's completion thread would wait"
                    + " behind this stream's pending asynchronous " + turn.asyncOperations() + ", which needs that thread to complete");
        }
        while (!w.granted()) {
            if (Thread.currentThread().isInterrupted() || (deadline != Long.MAX_VALUE && deadline - System.nanoTime() <= 0)) {
                if (w.cancel()) { turn.remove(w); throw interrupted(bytes); }
                break;
            }
            w.park(deadline);
        }
    }

    private void waitTurn(long deadline, int bytes) throws InterruptedIOException {
        waitTurn(driver, this, deadline, bytes);
    }

    /**
     * Queues FIN behind every earlier write; the returned operation completes when the core
     * took it, with the part's error if the stream can no longer finish.
     */
    public Operation<Void> finish(long deadline) throws CoreException, InterruptedIOException {
        CoreException e = terminal;
        if (e != null) throw e;
        if (!tryEnter()) waitTurn(deadline, 0);
        Operation<Void> op = new Operation<>(driver, self -> {}, Long.MAX_VALUE);
        try {
            queueFin(op);
        } finally {
            leaveTurn();
        }
        return op;
    }

    /** Like {@link #finish} without waiting for the turn. */
    public Operation<Void> finishAsync(long deadline) {
        final class Fin extends Operation<Void> implements Turn.Waiting {
            Fin() { super(SendLane.this.driver, self -> SendLane.this.remove((Turn.Waiting) self), deadline); }
            @Override public boolean take() {
                if (!grant()) return false;
                driver.completions().execute(() -> { try { queueFin(this); } finally { leaveTurn(); } });
                return true;
            }
        }
        Fin op = new Fin();
        if (tryEnterAsync()) {
            try {
                if (op.grant()) queueFin(op);
            } finally {
                leaveTurn();
            }
        } else {
            op.armDeadline();
            enqueue(op);
        }
        return op;
    }

    /** Links FIN behind the written data; the turn holder only. The loop settles op. */
    private void queueFin(Operation<Void> op) {
        CoreException e = terminal;
        if (e != null) { op.settle(e); return; }
        if (finished) { op.settle(true); return; }
        finished = true;
        sealBlock();
        link(new Entry(null, null, 0, 0, op));
        markDirty();
    }

    /** Waits until operations that hold or wait for the direction have ended. */
    public void quiesce() throws InterruptedIOException {
        if (!tryEnter()) waitTurn(Long.MAX_VALUE, 0);
        leaveTurn();
    }

    // ---- asynchronous writes ----

    /** A write run by its turn holder: first the caller, later the completion context. */
    private final class AsyncWrite extends Operation<Void> implements Resumable, Turn.Waiting {
        private final ByteBuffer from, data;
        private final ByteBuffer src;
        private final ReadBuf buf;
        private final int start;
        private final CarrierCharge charge;
        private final long chargeOffset;
        private final java.util.function.BooleanSupplier startAllowed;
        private volatile boolean pauseRequested;
        private volatile StreamRecv.Chunk paused;

        AsyncWrite(ByteBuffer src, ByteBuffer data, ReadBuf buf, long deadline, CarrierCharge charge, long chargeOffset,
                   java.util.function.BooleanSupplier startAllowed) {
            super(SendLane.this.driver, self -> ((AsyncWrite) self).withdraw(), deadline);
            this.src = src;
            this.data = data;
            this.buf = buf;
            this.from = data != null ? data : src;
            this.start = from.position();
            this.charge = charge;
            this.chargeOffset = chargeOffset;
            this.startAllowed = startAllowed;
        }

        private void withdraw() {
            if (WAITER.compareAndSet(SendLane.this, this, null)) {
                cancelBackingWait();
                markDirty();
                leaveTurn();
            } else SendLane.this.remove(this);
            if (isCancelled() && pauseRequested && data != null && data.hasRemaining()) {
                paused = new StreamRecv.Chunk(data, buf, false);
            } else dropChunk();
        }

        /** The operation owned one reference of a chunk's buffer until it ended. */
        void dropChunk() {
            if (buf != null) buf.unref();
        }

        @Override public boolean take() {
            if (!grant()) return false;
            resume();
            return true;
        }

        @Override public void resume() {
            driver.completions().execute(this::step);
        }

        /** One attempt by the turn holder. */
        void step() {
            if (!begin()) { leaveTurn(); return; }
            while (true) {
                CoreException e = ended();
                if (e != null) { dropChunk(); finish(e); leaveTurn(); return; }
                if (startAllowed != null && written() == 0 && !startAllowed.getAsBoolean()) {
                    dropChunk();
                    finish(false);
                    leaveTurn();
                    return;
                }
                if (data != null) fillChunk(data, buf, charge, chargeOffset + written()); else fill(src);
                if (!from.hasRemaining()) { dropChunk(); finish(true); leaveTurn(); return; }
                if (impossible()) {
                    dropChunk();
                    finish(CoreException.of(CoreException.Reason.MEMORY_BUDGET));
                    leaveTurn();
                    return;
                }
                if (awaitRoom(this, from.remaining())) return;
                if (!begin()) { leaveTurn(); return; }
            }
        }

        int written() { return from.position() - start; }
    }

    /**
     * Starts an asynchronous write of src, or of a chunk's data whose buffer reference the
     * operation takes over. The outcome is TRUE or a core outcome.
     */
    public Operation<Void> writeAsync(ByteBuffer src, ByteBuffer data, ReadBuf buf, long deadline) {
        return writeAsync(src, data, buf, deadline, null, 0);
    }

    public Operation<Void> writeAsync(ByteBuffer src, ByteBuffer data, ReadBuf buf, long deadline,
                                      CarrierCharge charge, long chargeOffset) {
        return writeAsync(src, data, buf, deadline, charge, chargeOffset, null);
    }

    /** Checks the optional start condition on the turn holder before committing the first range. */
    public Operation<Void> writeAsync(ByteBuffer src, ByteBuffer data, ReadBuf buf, long deadline,
                                      CarrierCharge charge, long chargeOffset, java.util.function.BooleanSupplier startAllowed) {
        AsyncWrite op = new AsyncWrite(src, data, buf, deadline, charge, chargeOffset, startAllowed);
        CoreException e = ended();
        if (e != null) { op.settle(e); return op; }
        op.armDeadline();
        if (tryEnterAsync()) {
            if (op.grant()) op.step();
            else leaveTurn();
        } else {
            enqueue(op);
        }
        return op;
    }

    /** Interrupts a splice byte write and transfers its unwritten range back to the caller. */
    public static StreamRecv.Chunk pauseChunkWrite(Operation<?> operation) {
        if (!(operation instanceof AsyncWrite write)) throw new IllegalArgumentException("not a send-lane write");
        write.pauseRequested = true;
        if (!write.cancel()) return null;
        StreamRecv.Chunk remainder = write.paused;
        write.paused = null;
        return remainder;
    }

    /** Bytes an asynchronous write moved before it ended. */
    public static int written(Operation<?> op) {
        return op instanceof SendLane.AsyncWrite w ? w.written() : 0;
    }

    // ---- loop side ----

    /** Moves the ring into the queue and resumes a writer with room. */
    void drain() {
        dirty = 0;
        Entry e = head;
        while (true) {
            if (e != null && e.block() && e.buf != null) {
                boolean sealed = e.sealed;
                consume(e);
                if (sealed) e.release();
            }
            Entry n = e == null ? first : e.next;
            if (n == null) break;
            if (e != null && e.block() && e.buf != null) { consume(e); e.release(); }
            e = n;
            headPos = e.from;
            if (e.fin != null) {
                CoreException t = terminal;
                if (t == null) {
                    try { core.sending().finish(st); } catch (CoreException x) { t = x; terminate(x); }
                }
                e.fin.settle(t == null ? true : t);
            } else if (!e.block()) {
                var charge = e.takeCharge();
                try { put(e.buf, e.view, e.paidView, charge); }
                finally {
                    releaseCharge(charge);
                    e.release();
                }
            }
        }
        if (head == null && e != null) first = null;
        head = e;
        retireTail(e);
        if (hostOwned) return;
        if (limitedTry) {
            limitedTry = false;
            if (terminal == null && !finished() && backingNeeded == null) core.sending().limited(st);
        }
        boolean open = terminal == null && !finished();
        if (open) {
            CoreException err = core.sending().writeError(st);
            if (err != null) {
                terminate(err);
                open = false;
            }
        }
        boolean observed = open && backing.observed();
        core.sending().watchRoom(st, observed);
        if (observed) core.sending().expectCredit(st);
        if (observed && turnAvailable() && core.sending().writable(st, 0) > 0)
            backing.wakeObservers();
        Resumable w = waiter;
        BackingNeed needed = backingNeeded;
        if (open && w != null && (needed != null || backing.hasWait())) {
            if (core.sending().logicalRoom(st) == 0) {
                if (needed == null || BACKING_NEEDED.compareAndSet(this, needed, null)) backing.cancelWait(null);
            } else if (needed != null) {
                core.sending().expectCredit(st);
                backing.waitForBacking(needed.plan, needed);
                if (waiter != w && !needed.delivered) backing.cancelWait(needed);
            }
        }
        if (open) {
            if (w != null) {
                core.sending().waitWrite(st, this, backingNeeded == null ? waitingBytes : 0);
            } else {
                core.sending().cancelWriteWait(st, this);
                core.sending().waitWriteState(st, this);
            }
        }
        if (w != null && (hasRoom() || terminal != null) && WAITER.compareAndSet(this, w, null)) w.resume();
    }

    /** Whether FIN was taken by the core (loop view). */
    boolean finished() {
        return head != null && head.fin != null;
    }

    private void consume(Entry e) {
        int to = e.to;
        if (headPos < to) {
            put(e.buf, ByteBuffer.wrap(e.buf.data().array(), headPos, to - headPos), false, null);
            headPos = to;
        }
    }

    private void put(ReadBuf buf, ByteBuffer view, boolean paidView, CarrierCharge.Slice charge) {
        if (terminal != null) {
            if (paidView) backing.releaseSlice();
            return;
        }
        try {
            core.sending().writeLeased(st, view, buf, paidView, charge);
        } catch (CoreException x) {
            terminate(x);
        }
    }

    private static void releaseCharge(CarrierCharge.Slice charge) {
        if (charge != null) charge.charge().release();
    }

    /** Ends the lane with outcome: returns room, fails a waiting writer; later writes report it. */
    void terminate(CoreException outcome) { terminate(outcome, true); }

    void sessionEnded(CoreException outcome) {
        if (finished()) return;
        terminate(outcome);
        consumerClosed = true;
        discardAbandoned();
    }

    /** As {@link #terminate(CoreException)}; the end watcher hears of it only when notify, never for a finish the part's owner already saw complete. */
    void terminate(CoreException outcome, boolean notify) {
        if (terminal != null) return;
        terminal = outcome;
        core.sending().watchRoom(st, false);
        backing.wakeObservers();
        cancelBackingWait();
        closeIdleProducer();
        core.sending().endAdmission(st);
        core.sending().cancelWriteWait(st, this);
        Resumable w = WAITER.getAndSet(this, null);
        if (w != null) w.resume();
        if (notify && endWatcher != null) endWatcher.accept(outcome);
    }

    /**
     * Completes with TRUE once the core transmitted everything written before, or with the
     * stream's error: a flush of the part (the core's one rule of what was sent, and its one
     * list of waiters), and the one wait for it, of {@code flush()} and of a splice. Written
     * bytes reach the core first: the lane drains at the attempt. With open, a stream that has
     * not opened yet opens now and the wait includes its opening frame; without, a stream with
     * nothing written and no identifier stays unopened and completes at once.
     */
    public Operation<Void> awaitSent(boolean open, long deadline) {
        return awaitSent(open, deadline, 0);
    }

    /** Waits for the written prefix, excluding a trailing region. */
    public Operation<Void> awaitSent(boolean open, long deadline, long trailing) {
        long[] target = {-1};
        return new Operation<Void>(driver, self -> {
            drain();
            // No early return on the lane's terminal: the core is the authority on the outcome. Every
            // terminal but one mirrors a core error flushDone throws as well (the part's errState, set
            // by a local reset or abort, a STOP_SENDING, a rejection or a failed write; the session's
            // error). The one that does not, the CLOSED_LOCALLY endSending gives a part that finished
            // cleanly, must not fail a flush whose bytes all left, which an early return would.
            if (target[0] < 0) {
                if (!open && core.streams().untouched(st)) return true;
                target[0] = Math.max(0, core.streams().flush(st) - trailing);
            }
            return core.sending().flushDone(st, target[0], self) ? (Object) true : Operation.PENDING;
        }, op -> core.sending().cancelFlushWait(st, op), null, deadline).submit();
    }

    /** Calls watcher (on the loop) with the lane's outcome when it ends; null removes it. */
    void watchEnd(java.util.function.Consumer<CoreException> watcher) {
        endWatcher = watcher;
        if (watcher != null && terminal != null) watcher.accept(terminal);
    }

    /** Drain published data before transferring ownership to a loop-run carrier. */
    void hostTakeover() {
        drain();
        hostOwned = true;
        core.sending().cancelWriteWait(st, this);
    }
}
