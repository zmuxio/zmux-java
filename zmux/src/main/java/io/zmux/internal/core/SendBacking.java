package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget.SendLedger;
import io.zmux.internal.memory.SharedMemory;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/** Physical backing for one admitted sending direction. Releases may run off the owner. */
public final class SendBacking implements ReadBuf.Account, SendLedger.Backing {
    /** Direction state, lane, send queue and indexes, excluding payload and history. */
    static final int REPLY_METADATA = 1024;
    public static final int BLOCK_BYTES = 16 << 10;
    /** Buffer owner, byte view, bridge entry, send segment and their array headers. */
    static final int BLOCK_CHARGE = BLOCK_BYTES + 512;
    static final int VIEW_CHARGE = 512;
    static final int PREAMBLE_CHARGE = StreamTable.MAX_PREAMBLE + VIEW_CHARGE;
    /** The blocks a session prepays for all its directions together: one full small direction. */
    static final long SPACE = Stream.SMALL_HELD / BLOCK_BYTES * BLOCK_CHARGE;

    /** Peak for the next minimum, including the copy alternative when available. */
    public record Need(long bytes, long dependent, int blocks) {
        public static Need receipt(long bytes) { return new Need(bytes, 0, 0); }
    }

    private static final class BackingWait {
        final Need need;
        final Runnable wake;
        final java.util.concurrent.atomic.AtomicBoolean notified = new java.util.concurrent.atomic.AtomicBoolean();
        /** Waits for credit or for room in the budget, and takes no turn from bytes that can leave. */
        private volatile boolean beyond;

        BackingWait(Need need, Runnable wake) {
            this.need = need;
            this.wake = wake;
            beyond = need.blocks != 0;
        }
    }

    private static final int CLOSED = Integer.MIN_VALUE;
    private static final int PREAMBLE = 1;
    private volatile ConnFlow conn;
    private final SharedMemory.Receive account;
    private final SendLedger.Direction direction;
    /** What this direction prepaid besides its slot: the preamble of a stream opened here. */
    private final long prepaid;

    record Layout(int bytes, int charge, int descriptor) {}
    private static final Layout STANDARD = new Layout(BLOCK_BYTES, BLOCK_CHARGE, VIEW_CHARGE);
    private final Layout layout;
    private static final Need BLOCK_NEED = new Need(BLOCK_CHARGE, 0, 1);

    /** Storage that is already paid when a buffer takes it. */
    private final class Paid implements ReadBuf.Account {
        private final long charge;
        Paid(long charge) { this.charge = charge; }
        @Override public Object domain() { return account.domain(); }
        @Override public boolean reserve(long bytes) { throw new AssertionError("already paid"); }
        @Override public void release(long bytes) {}
        @Override public void pinned(long delta) { account.pinned(delta > 0 ? charge : -charge); }
    }

    // One grant is live per direction. It pins neither the caller's
    // input nor the turn. Materializing a block transfers its paid slot.
    private final class Grant {
        private final Paid block = new Paid(layout.charge);
        // Leases outlive this turn.
        private final Runnable returned = () -> releaseBlocks(layout.charge, false);
        private final Runnable returnedWithin = () -> releaseBlocks(layout.charge, true);
        private int blocks;
        /** Who pays for these blocks, and for the last one taken: the send space first, or the budget alone. */
        private boolean within, tailWithin;
        private boolean slice, fresh;
    }
    private volatile Grant grant;

    private static final AtomicIntegerFieldUpdater<SendBacking> LIVE =
            AtomicIntegerFieldUpdater.newUpdater(SendBacking.class, "live");
    private static final AtomicReferenceFieldUpdater<SendBacking, BackingWait> WAITING =
            AtomicReferenceFieldUpdater.newUpdater(SendBacking.class, BackingWait.class, "waiting");
    private volatile int live;
    private volatile BackingWait waiting;
    private volatile Runnable retired;
    private static final class Observers {
        final java.util.concurrent.ConcurrentLinkedQueue<Runnable> queue = new java.util.concurrent.ConcurrentLinkedQueue<>();
    }
    private static final AtomicReferenceFieldUpdater<SendBacking, Observers> OBSERVERS =
            AtomicReferenceFieldUpdater.newUpdater(SendBacking.class, Observers.class, "observers");
    private volatile Observers observers;

    public void watch(Runnable wake) {
        if (observers == null) OBSERVERS.compareAndSet(this, null, new Observers());
        observers.queue.add(wake);
    }

    public void observeCopy(Runnable wake) {
        if (account != null) {
            long own = own(layout.charge);
            account.register(wake, layout.charge, own == 0 ? layout.charge : 0, prepaid, true, wake);
            if (own != 0 && creditLeft() > 0) account.offerSendSpace(wake, own, true);
        }
        if (blockReady()) wake.run();
    }

    public void unwatch(Runnable wake) {
        observers.queue.remove(wake);
        if (account != null) account.withdraw(wake);
    }

    public boolean observed() {
        return observers != null && !observers.queue.isEmpty();
    }

    public void wakeObservers() {
        var current = observers;
        if (current != null && !current.queue.isEmpty())
            for (Runnable observer : current.queue) observer.run();
    }

    @Override public SharedMemory.Receive recipient() { return account; }
    @Override public Object domain() { return account == null ? null : account.domain(); }
    @Override public boolean reserve(long bytes) {
        return live >= 0 && (account == null || account.reserveForeign(bytes));
    }
    @Override public void release(long bytes) { if (account != null) account.releaseForeign(bytes); }

    /** A null conn leaves only the budget, and a null account nothing to pay. */
    SendBacking(ConnFlow conn, SharedMemory.Receive account, SendLedger.Direction direction, boolean local) {
        this(conn, account, direction, local, STANDARD);
    }

    SendBacking(ConnFlow conn, SharedMemory.Receive account, SendLedger.Direction direction, boolean local, Layout layout) {
        this.layout = layout;
        this.conn = conn;
        this.account = account;
        this.direction = direction;
        prepaid = local ? PREAMBLE_CHARGE : 0;
        if (account != null && local) account.claimPreamble(prepaid);
    }

    SendHistory newHistory() { return new SendHistory(conn); }

    private long creditLeft() {
        var owner = conn;
        return owner == null ? 0 : owner.creditLeft(direction);
    }

    /** What the session's send space can give toward copies of this price, or 0. */
    private long own(long price) { return price <= account.sendSpace().blocks() ? price : 0; }

    public ReadBuf block() {
        return reservePrefix(layout.bytes, 1, 0, null) == 0 ? null : grantedBlock();
    }

    int blockBytes() { return layout.bytes; }

    public boolean sliceGranted() { return grant.slice; }

    private int blocks(int bytes, int tail) {
        return bytes <= tail ? 0 : 1 + (bytes - tail - 1) / layout.bytes;
    }

    /** Whether the granted copy must leave the open tail alone: the send space pays for it, not for these bytes. */
    public boolean freshGranted() { return grant != null && grant.fresh; }

    /**
     * The logical limit has already been applied. The bytes choose who pays for them, for good: the send space for a
     * prefix within the stream's credit, else the budget. Without room there the prefix ends at the credit. A covered
     * view wins ties; the budget alone pays for it, since its owner may keep it. A failed minimum consumes neither a
     * ticket nor any optional capacity.
     */
    @Override public int reservePrefix(int max, int min, int tail, ReadBuf input) {
        if (max < min || live < 0) return 0;
        if (grant == null) grant = new Grant();
        grant.fresh = false;
        grant.slice = input != null && reserveSlice(input);
        if (grant.slice) return max;
        long credit = creditLeft();
        if (max > credit) {
            int n = (int) copyPrefix(max, (int) Math.max(min, credit + 1), sharedTail(tail), false, false);
            if (n > 0) {
                grant.fresh = grant.tailWithin;
                return n;
            }
        }
        return (int) copyPrefix(Math.min(max, credit), min, tail, true, false);
    }

    /** What of the open tail bytes beyond the credit may take. */
    private int sharedTail(int tail) { return grant != null && grant.tailWithin ? 0 : tail; }

    /** Within: max is within the stream's credit, and the send space pays first. */
    private long copyPrefix(long max, int min, int tail, boolean within, boolean quote) {
        if (max < min) return 0;
        if (max <= tail) {
            if (!quote && waiting != null) cancelWait(null);
            return max;
        }
        long wanted = 1 + (max - tail - 1) / layout.bytes;
        BackingWait w = quote ? null : waiting;
        int required = blocks(min, tail);
        long got = account == null ? wanted : account.sendBlocks(w, wanted, required, layout.charge, within && own(layout.charge) != 0, quote);
        if (got < required) return 0;
        if (!quote) {
            grant.blocks = (int) got;
            grant.within = within && account != null;
            if (w != null) cancelWait(null);
        }
        return got == wanted ? max : tail + got * layout.bytes;
    }

    public void refundBlocks() {
        if (grant == null || grant.blocks == 0) return;
        long charge = (long) grant.blocks * layout.charge;
        grant.blocks = 0;
        releaseBlocks(charge, grant.within);
    }

    public ReadBuf grantedBlock() {
        if (grant.blocks == 0) throw new IllegalStateException("no granted block");
        grant.blocks--;
        boolean within = grant.within;
        grant.tailWithin = within;
        Runnable returned = within ? grant.returnedWithin : grant.returned;
        try {
            var owner = conn;
            var pool = owner == null ? null : owner.pool();
            if (pool == null && account != null && layout == STANDARD)
                pool = io.zmux.internal.memory.MemoryBudget.DEFAULT_SEND_POOL;
            var root = pool == null ? new ReadBuf(ByteBuffer.allocate(layout.bytes), ignored -> returned.run())
                    : pool.sendBlock(layout.bytes, account, returned);
            if (account != null) root.prepaid(grant.block, false);
            return root;
        } catch (RuntimeException | Error failure) {
            releaseBlocks(layout.charge, within);
            throw failure;
        }
    }

    ReadBuf preamble(byte[] data) {
        if (data.length + VIEW_CHARGE > prepaid || !LIVE.compareAndSet(this, 0, PREAMBLE)) {
            throw new IllegalStateException("preamble outside its reserved backing");
        }
        if (account != null) account.workspace(prepaid);
        try {
            var root = new ReadBuf(ByteBuffer.wrap(data), ignored -> retirePreamble());
            if (account != null) root.prepaid(new Paid(prepaid), false);
            return root;
        } catch (RuntimeException | Error failure) {
            retirePreamble();
            throw failure;
        }
    }

    private void retirePreamble() {
        if (account != null) account.workspace(-prepaid);
        if (LIVE.addAndGet(this, -PREAMBLE) == CLOSED) notifyRetired();
    }

    private boolean reserveView(long charge) {
        return live >= 0 && (account == null || account.reserveView(charge));
    }

    private void releaseBlocks(long charge, boolean within) {
        if (account != null) {
            if (within) account.releaseSend(charge);
            else account.releaseView(charge);
        }
        ready(waiting);
    }

    private void releaseView(long charge) {
        if (account != null) account.releaseView(charge);
        ready(waiting);
    }

    public Need minimum(ReadBuf source, int min, int tail, long dependent) {
        if (source == null && layout == STANDARD && dependent == 0 && min == 1 && tail == 0)
            return BLOCK_NEED;
        int count = blocks(min, tail);
        long price = (long) count * layout.charge;
        if (source != null) {
            long root = source.coverCost(this);
            if (root < price - layout.descriptor) price = root + layout.descriptor;
        }
        return new Need(price, dependent, count);
    }

    /** Roots are billed through their last reference. Each slice pays its own descriptor. */
    boolean reserveSlice(ReadBuf source) {
        if (live < 0 || source.refs() <= 0) return false;
        if (account == null) return true;
        // The enclosing settlement keeps the offer available while pricing
        // the actual root, including an exclusive ownership transfer.
        BackingWait w = waiting;
        if (w != null) cancelWait(null);
        try (var move = source.exclusive()) {
            if (move != null) return move.commit(this, layout.descriptor);
        }
        if (!reserveView(layout.descriptor)) return false;
        if (source.cover(this)) return true;
        releaseSlice();
        return false;
    }

    public void releaseSlice() { releaseView(layout.descriptor); }

    /** Prepay the grant in the target session before entering its send queue. */
    public boolean prepareReceipt(CarrierCharge charge) {
        BackingWait w = waiting;
        if (w == null || w.need.blocks != 0) return live >= 0 && charge.prepare(account);
        if (live < 0 || !charge.prepare(account, w)) return false;
        if (WAITING.compareAndSet(this, w, null) && account != null) account.withdraw(w);
        return true;
    }

    /** A return can race registration. The same predicate governs both the probe and eventual wake. */
    public void waitForBacking(Need need, Runnable wake) {
        var existing = waiting;
        if (existing != null && existing.wake == wake && existing.need.equals(need)) return;
        var next = new BackingWait(need, wake);
        var previous = WAITING.getAndSet(this, next);
        if (account != null) {
            if (previous != null) account.withdraw(previous);
            if (live >= 0 && need.bytes > 0) {
                // The credit is read after the wait is visible: credited() wakes one that missed it.
                boolean beyond = need.blocks != 0 && creditLeft() == 0;
                next.beyond = beyond;
                account.register(next, need.bytes, minimum(need), held(need), beyond, () -> wake(next));
                long own = own((long) need.blocks * layout.charge);
                if (!beyond && own != 0) account.offerSendSpace(next, own, true);
                if (waiting != next) account.withdraw(next);
            }
        }
        ready(next);
    }

    /** The stream's credit grew: a copy that waits for it tries again. */
    void credited() {
        var current = waiting;
        if (current != null && current.beyond && creditLeft() > 0) wake(current);
    }

    /** What must fit beside the session's fixed commitments: nothing when the send space suffices. */
    private long minimum(Need need) {
        return need.blocks != 0 && own((long) need.blocks * layout.charge) != 0 ? 0 : need.bytes;
    }

    private long held(Need need) { return need.dependent + Math.min(Long.MAX_VALUE - need.dependent, prepaid); }

    /** Bytes a copying write could take now, including the producer's open tail. */
    @Override public long writableBytes(int tail) {
        if (live < 0) return 0;
        long credit = creditLeft();
        long n = copyPrefix(Long.MAX_VALUE, 0, sharedTail(tail), false, true);
        return n > credit ? n : copyPrefix(credit, 0, tail, true, true);
    }

    /** The send space returns even at a full limit. */
    public boolean impossible(Need need) {
        return account != null && minimum(need) != 0 && account.decide(need.bytes, minimum(need), held(need)) == SharedMemory.Decision.IMPOSSIBLE;
    }

    public boolean blockReady() { return live < 0 || writableBytes(0) > 0 || impossible(minimum(null, 1, 0, 0)); }

    public boolean hasWait() { return waiting != null; }

    /** Only the turn holder or final close may withdraw an unqualified wait. */
    public void cancelWait(Runnable owner) {
        var current = waiting;
        if (current == null || (owner != null && current.wake != owner)) return;
        if (WAITING.compareAndSet(this, current, null) && account != null) account.withdraw(current);
    }

    private void ready(BackingWait wait) {
        if (wait == null || wait != waiting || wait.notified.get()) return;
        boolean ended = live < 0 || account == null || impossible(wait.need);
        if (ended || (wait.beyond ? writableBytes(0) > 0 : wait.need.bytes == 0 || account.offered(wait) != 0)) wake(wait);
    }

    /** The budget's notice of an observed wait comes once, so it always reaches the writer. */
    private void wake(BackingWait wait) {
        if (!wait.beyond && !(live < 0 || account == null || impossible(wait.need) || account.offered(wait) != 0)) return;
        if (!wait.notified.compareAndSet(false, true) || waiting != wait) return;
        if ((live < 0 || account == null || impossible(wait.need)) && WAITING.compareAndSet(this, wait, null) && account != null)
            account.withdraw(wait);
        wait.wake.run();
    }

    void close(Runnable discarded) {
        if (live < 0) return;
        retired = discarded;
        if (LIVE.getAndUpdate(this, value -> value | CLOSED) == 0) notifyRetired();
        ready(waiting);
        cancelWait(null);
        wakeObservers();
        conn = null;
    }

    private void notifyRetired() {
        if (account != null && prepaid != 0) account.returnPreamble(prepaid);
        Runnable notify = retired;
        retired = null;
        notify.run();
    }
}
