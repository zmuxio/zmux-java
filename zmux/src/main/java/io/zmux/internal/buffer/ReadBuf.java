package io.zmux.internal.buffer;

import io.zmux.internal.memory.SharedMemory;
import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Consumer;

/**
 * A read buffer of a pipe. Pieces of received stream data may reference it; the
 * count is atomic because a reader on another thread can drop the last reference.
 * When the count reaches zero the buffer goes back to its pool.
 *
 * <p>With the system property {@code zmux.bufferTracking} set to true (tests only), every
 * buffer records the stack of its creation and of each reference change: a double release
 * carries them as suppressed exceptions, and a leak check can print them ({@link #trace}).
 */
public final class ReadBuf {
    /** A source of send blocks. The host owns recycling and cache selection. */
    public interface SendPool {
        ReadBuf encoderBlock(int capacity, SharedMemory.Receive account);
        ReadBuf sendBlock(int size, SharedMemory.Receive account, Runnable released);
    }

    /** All prepaid blocks of one direction share the same pin count and reservation. */
    public static final class Managed implements Account {
        private final SharedMemory.Receive account;
        private final long floor;
        private int pins;

        public Managed(SharedMemory.Receive account, long floor) {
            this.account = account;
            this.floor = floor;
        }

        @Override public synchronized void pinned(long delta) {
            if (delta > 0 ? pins++ == 0 : --pins == 0) account.pinned(delta > 0 ? floor : -floor);
        }
        @Override public Object domain() { return account.domain(); }
        @Override public boolean reserve(long bytes) { throw new AssertionError("managed backing was prepaid"); }
        @Override public void release(long bytes) {} // Its allocation callback returns the direction's slot.
    }

    /** Whether buffers record their reference history; read once, tests only. */
    public static final boolean TRACKING = Boolean.getBoolean("zmux.bufferTracking");

    private static final AtomicIntegerFieldUpdater<ReadBuf> REFS = AtomicIntegerFieldUpdater.newUpdater(ReadBuf.class, "refs");
    private static final AtomicReferenceFieldUpdater<ReadBuf, Account> ACCOUNT =
            AtomicReferenceFieldUpdater.newUpdater(ReadBuf.class, Account.class, "account");

    private final ByteBuffer data;
    private final int capacity;
    // REFS updates the count atomically without allocating a separate counter. Final would make REFS read-only.
    @SuppressWarnings("FieldMayBeFinal")
    private volatile int refs = 1;
    private final Consumer<ReadBuf> free;
    private final ReadBuf origin;
    private final ReadBuf parent;
    private Consumer<ReadBuf> movedLoan;
    private volatile ReceiveLoans transferable;
    // Pin transitions run under the root monitor. An exclusive move owns the
    // sole reference and must never nest the root monitor inside a ledger cut.
    private volatile int externalPins;
    private final int attachedBytes;

    // A single root can be present in several batches and retained views.
    // Only the outer edges of that interval change the close projection.
    public void external(boolean acquire) {
        ReadBuf root = root();
        synchronized (root) {
            if (acquire ? root.externalPins++ == 0 : --root.externalPins == 0) {
                Account owner = root.account;
                if (owner != null && !root.receiveCredit)
                    owner.pinned((acquire ? 1L : -1L) * (root.capacity + (long) root.attachedBytes));
            }
            if (root.externalPins < 0) throw new IllegalStateException("missing root pin");
        }
    }

    // Only a whole piece moved out of the receive lane may change domains.
    // A borrowed application view, an alias or a shared allocation must copy.
    boolean mayMove() { return transferable != null || refs < 0; }
    void allowTransfer(ReceiveLoans lender) { transferable = lender; }

    /** The ledger that must join a possible exclusive transfer. */
    public SharedMemory.Receive transferSource() {
        Account owner = account;
        return transferable == null || owner == null ? null : owner.source();
    }

    /** Freezes the only live view. Aliases and new loans must lose this race
     * or take a reference first, in which case the sender copies instead. */
    public Move exclusive() {
        ReceiveLoans lender = transferable;
        if (lender == null || !REFS.compareAndSet(this, 1, -1)) return null;
        Account from = account;
        if (from == null || movedLoan == null || externalPins != 1 || attachedBytes != 0
                || from.source() == null || !lender.owns(from.source())) {
            REFS.set(this, 1);
            return null;
        }
        return new Move(lender, from);
    }

    /** Exclusive claim on a loaned root. Closing an uncommitted move restores the original ownership. */
    public final class Move implements AutoCloseable {
        private final ReceiveLoans lender;
        private final Account from;
        private boolean done;

        private Move(ReceiveLoans lender, Account from) {
            this.lender = lender;
            this.from = from;
        }

        public boolean commit(Account target, long view) {
            synchronized (this) {
                if (done || target.recipient() == null) return false;
                done = true;
            }
            if (from.source().transfer(this, target, view)) return true;
            publish();
            return false;
        }

        public int bytes() { return capacity; }
        public boolean packed() { return receiveCredit; }
        public boolean packet() { return from == from.source(); }

        /** Called only after validation, with both ledger cuts sealed. No
         * notification or user code may run until all fields have switched. */
        public void install(Account target) {
            from.moved(capacity);
            account = target;
            movedLoan = null;
            transferable = null;
            receiveCredit = false;
            externalPins = 0;
        }

        public void complete() {
            lender.detach(ReadBuf.this);
            publish();
            lender.returned();
        }

        @Override public synchronized void close() {
            if (done) return;
            done = true;
            REFS.set(ReadBuf.this, 1);
        }

        private void publish() { REFS.set(ReadBuf.this, 1); }
    }

    private volatile Account account;
    /** Set before publishing the root and kept through its final loan notification. */
    private volatile boolean receiveCredit;
    /** The reference history when tracking, else null. */
    private final ConcurrentLinkedQueue<Throwable> history;

    /** A buffer holding one reference (the creator's). */
    public ReadBuf(ByteBuffer data, Consumer<ReadBuf> free) {
        this(data, data.capacity(), free);
    }

    /** A view of a root that retains the given capacity. */
    public ReadBuf(ByteBuffer data, int capacity, Consumer<ReadBuf> free) {
        this(data, capacity, free, null, null, 0);
    }

    /** An allocation whose metadata remains charged for the lifetime of the root. */
    public ReadBuf(ByteBuffer data, Consumer<ReadBuf> free, int attachedBytes) {
        this(data, data.capacity(), free, null, null, attachedBytes);
    }

    private ReadBuf(ByteBuffer data, int capacity, Consumer<ReadBuf> free, ReadBuf origin, ReadBuf parent,
                    int attachedBytes) {
        this.attachedBytes = attachedBytes;
        this.data = data;
        this.capacity = capacity;
        this.free = free;
        this.origin = origin;
        this.parent = parent;
        history = TRACKING ? new ConcurrentLinkedQueue<>() : null;
        if (history != null) history.add(new Throwable("created, refs 1"));
    }

    /** An independently released lease which preserves this allocation's root identity. */
    ReadBuf alias(Consumer<ReadBuf> released, boolean move) {
        if (!move) ref();
        try {
            return new ReadBuf(data, capacity, released, root(), this, 0);
        } catch (RuntimeException | Error failure) {
            if (!move) unref();
            throw failure;
        }
    }

    /** Installs the lease on the caller's sole root reference. Shared roots need an alias. */
    boolean moveIntoLoan(Consumer<ReadBuf> released) {
        if (origin != null || refs != 1 || movedLoan != null) return false;
        movedLoan = released;
        return true;
    }

    /** Physical root admission and release in one budget domain. */
    public interface Account {
        Object domain();
        default void pinned(long delta) {}
        default SharedMemory.Receive recipient() { return null; }
        default SharedMemory.Receive source() { return null; }
        default void moved(long bytes) {}
        boolean reserve(long bytes);
        void release(long bytes);
    }

    /** Increment to retain this entire allocation, or an unavailable foreign domain. */
    public long coverCost(Account payer) {
        ReadBuf owner = root();
        Account current = owner.account;
        if (current == null) return owner.capacity;
        if (current.domain() == payer.domain()) return 0;
        return transferSource() != null ? owner.capacity : Long.MAX_VALUE;
    }

    /** A quote never assigns a previously uncharged root. */
    public boolean coveredBy(Account payer) {
        Account current = root().account;
        return root().refs > 0 && current != null && current.domain() == payer.domain();
    }

    /** Called while the holder owns a reference, before retaining the backing in another queue. */
    public boolean cover(Account candidate) {
        ReadBuf root = root();
        Account current = root.account;
        if (current != null) {
            return root.refs > 0 && current.domain() == candidate.domain();
        }
        if (!candidate.reserve(root.capacity)) {
            current = root.account;
            return current != null && current.domain() == candidate.domain();
        }
        if (ACCOUNT.compareAndSet(root, null, candidate)) return true;
        candidate.release(root.capacity);
        return root.account.domain() == candidate.domain();
    }

    /** Records a new allocation whose capacity was reserved before construction. */
    public void prepaid(Account payer, boolean claimsReceiveCredit) {
        if (origin != null || !ACCOUNT.compareAndSet(this, null, payer)) throw new IllegalStateException("backing already covered");
        receiveCredit = claimsReceiveCredit;
    }

    boolean claimsReceiveCredit() { return root().receiveCredit; }

    /** Stable identity shared by all leases of this allocation. */
    public ReadBuf root() { return origin == null ? this : origin; }

    public ByteBuffer data() {
        if (refs < 0) throw new IllegalStateException("ownership in transit");
        return data;
    }

    public void ref() {
        if (!tryRef()) throw new IllegalStateException("read buffer already released");
    }

    public boolean tryRef() {
        int previous;
        do {
            previous = refs;
            if (previous <= 0) return false;
        } while (!REFS.compareAndSet(this, previous, previous + 1));
        if (history != null) history.add(new Throwable("ref, refs " + (previous + 1)));
        return true;
    }

    public void unref() {
        int previous;
        do {
            previous = refs;
            if (previous <= 0) throw alreadyReleased();
        } while (!REFS.compareAndSet(this, previous, previous - 1));
        if (history != null) history.add(new Throwable("unref, refs " + (previous - 1)));
        if (previous == 1) {
            Account charge = account;
            Consumer<ReadBuf> loan = movedLoan;
            movedLoan = null;
            try {
                if (free != null) free.accept(this);
            } finally {
                try {
                    if (parent != null) parent.unref();
                } finally {
                    try {
                        if (charge != null) charge.release(capacity);
                    } finally {
                        if (loan != null) loan.accept(this);
                        account = null;
                    }
                }
            }
        }
    }

    private IllegalStateException alreadyReleased() {
        var e = new IllegalStateException("read buffer released twice");
        if (history != null) history.forEach(e::addSuppressed);
        return e;
    }

    public int refs() { return refs; }

    public int capacity() { return capacity; }

    /** The recorded reference history, one stack per change; empty unless tracking. */
    public String trace() {
        if (history == null) return "";
        var out = new StringBuilder();
        for (Throwable t : history) {
            out.append(t.getMessage()).append('\n');
            for (StackTraceElement e : t.getStackTrace()) out.append("\tat ").append(e).append('\n');
        }
        return out.toString();
    }
}
