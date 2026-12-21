package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.SharedMemory;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/** Physical backing for one admitted sending direction. Releases may run off the owner. */
public final class SendBacking implements ReadBuf.Account, io.zmux.internal.memory.MemoryBudget.SendLedger.Backing {
    /** Direction state, lane, send queue and indexes, excluding payload and history. */
    static final int REPLY_METADATA = 1024;
    public static final int BLOCK_BYTES = 16 << 10;
    /** Buffer owner, byte view, bridge entry, send segment and their array headers. */
    static final int BLOCK_CHARGE = BLOCK_BYTES + 512;
    static final int VIEW_CHARGE = 512;
    private static final int FLOOR_BLOCKS = (int) (Stream.SMALL_HELD / BLOCK_BYTES) + 2;
    static final int PREAMBLE_CHARGE = StreamTable.MAX_PREAMBLE + VIEW_CHARGE;
    static final long FLOOR = (long) FLOOR_BLOCKS * BLOCK_CHARGE + PREAMBLE_CHARGE;

    /** Peak for the next minimum, including the copy alternative when available. */
    public record Need(long bytes, long dependent, int blocks) {
        public static Need receipt(long bytes) { return new Need(bytes, 0, 0); }
    }

    private record BackingWait(Need need, long price, Runnable wake, java.util.concurrent.atomic.AtomicBoolean notified) {}

    private static final int CLOSED = Integer.MIN_VALUE;
    private static final int PREAMBLE = 1 << 8;
    private volatile ConnFlow conn;
    private final SharedMemory.Receive account;
    private final long floor;

    record Layout(int bytes, int charge, int descriptor) {}
    private static final Layout STANDARD = new Layout(BLOCK_BYTES, BLOCK_CHARGE, VIEW_CHARGE);
    private final Layout layout;
    private static final Need BLOCK_NEED = new Need(BLOCK_CHARGE, 0, 1);
    // Owned by the direction's sole producer. A grant outlives neither its
    // input nor the turn. Materializing a block transfers its paid slot.
    private final class Grant implements ReadBuf.Account {
        // Leases outlive this turn. Capture the kind once per direction so
        // their final release never consults the next grant's counters.
        private final Runnable returnPrepaid = () -> releaseBlock(true);
        private final Runnable returnOptional = () -> releaseBlock(false);
        private int prepaidBlocks, optionalBlocks;
        private boolean slice;
        @Override public Object domain() { return account.domain(); }
        @Override public boolean reserve(long bytes) { throw new AssertionError("block already paid"); }
        @Override public void release(long bytes) {}
        @Override public void pinned(long delta) { account.pinned(delta > 0 ? layout.charge : -layout.charge); }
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
        if (account != null) account.register(wake, layout.charge, floor == 0 ? layout.charge : 0, floor, true, wake);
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

    private final ReadBuf.Account managed;

    SendBacking(ConnFlow conn, SharedMemory.Receive account, long floor) {
        this(conn, account, floor, STANDARD);
    }

    SendBacking(ConnFlow conn, SharedMemory.Receive account, long floor, Layout layout) {
        this.layout = layout;
        this.conn = conn;
        this.account = account;
        this.floor = floor;
        managed = account == null || floor == 0 ? null : new ReadBuf.Managed(account, floor);
        if (account != null && floor != 0) account.claimSendFloor(floor);
    }

    SendHistory newHistory() { return new SendHistory(conn, floor != 0); }

    public ReadBuf block() {
        return reservePrefix(layout.bytes, 1, 0, null) == 0 ? null : grantedBlock();
    }

    int blockBytes() { return layout.bytes; }

    public boolean sliceGranted() { return grant.slice; }

    private int blocks(int bytes, int tail) {
        return bytes <= tail ? 0 : 1 + (bytes - tail - 1) / layout.bytes;
    }

    /** The logical limit has already been applied. A covered view wins ties.
     * A failed minimum consumes neither a ticket nor any optional capacity. */
    @Override public int reservePrefix(int max, int min, int tail, ReadBuf input) {
        if (max < min || live < 0) return 0;
        if (grant == null) grant = new Grant();
        grant.slice = input != null && reserveSlice(input);
        return grant.slice ? max : (int) copyPrefix(max, min, tail, false);
    }

    private long copyPrefix(long max, int min, int tail, boolean quote) {
        if (max <= tail) {
            if (!quote && waiting != null) cancelWait(null);
            return max;
        }
        long wanted = 1 + (max - tail - 1) / layout.bytes;
        int paid = 0;
        if (floor != 0) {
            for (;;) {
                int current = live;
                if (current < 0) return 0;
                paid = (int) Math.min(wanted, FLOOR_BLOCKS - (current & (PREAMBLE - 1)));
                if (quote || paid == 0 || LIVE.compareAndSet(this, current, current + paid)) break;
            }
        }
        long extra = wanted - paid;
        BackingWait w = quote ? null : waiting;
        int required = blocks(min, tail);
        if (extra > 0 && account != null) {
            extra = account.sendBlocks(w, extra, Math.max(0, required - paid), layout.charge, quote);
        }
        if (paid + extra < required) {
            if (!quote && paid > 0 && LIVE.addAndGet(this, -paid) == CLOSED) notifyRetired();
            return 0;
        }
        long prefix = paid + extra == wanted ? max : tail + (paid + extra) * layout.bytes;
        if (quote) return prefix;
        if (paid > 0 && account != null) account.workspace((long) paid * layout.charge);
        grant.prepaidBlocks = paid;
        grant.optionalBlocks = (int) extra;
        if (w != null) cancelWait(null);
        return prefix;
    }

    public void refundBlocks() {
        if (grant == null) return;
        while (grant.prepaidBlocks > 0) {
            grant.prepaidBlocks--;
            releaseBlock(true);
        }
        if (grant.optionalBlocks > 0) {
            long charge = (long) grant.optionalBlocks * layout.charge;
            grant.optionalBlocks = 0;
            releaseView(charge);
        }
    }

    public ReadBuf grantedBlock() {
        boolean prepaid = grant.prepaidBlocks != 0;
        if (prepaid) grant.prepaidBlocks--;
        else if (grant.optionalBlocks > 0) grant.optionalBlocks--;
        else throw new IllegalStateException("no granted block");
        try {
            var owner = conn;
            var pool = owner == null ? null : owner.pool();
            if (pool == null && account != null && layout == STANDARD)
                pool = io.zmux.internal.memory.MemoryBudget.DEFAULT_SEND_POOL;
            var root = pool == null ? new ReadBuf(ByteBuffer.allocate(layout.bytes), ignored -> releaseBlock(prepaid))
                    : pool.sendBlock(layout.bytes, account, prepaid ? grant.returnPrepaid : grant.returnOptional);
            if (account != null) root.prepaid(prepaid ? managed : grant, false);
            return root;
        } catch (RuntimeException | Error failure) {
            releaseBlock(prepaid);
            throw failure;
        }
    }

    ReadBuf preamble(byte[] data) {
        if (floor == 0 || data.length + VIEW_CHARGE > PREAMBLE_CHARGE || !takeFloor(PREAMBLE)) {
            throw new IllegalStateException("preamble outside its reserved backing");
        }
        try {
            var root = new ReadBuf(ByteBuffer.wrap(data), ignored -> retiredBlock(PREAMBLE));
            if (account != null) root.prepaid(managed, false);
            return root;
        } catch (RuntimeException | Error failure) {
            retiredBlock(PREAMBLE);
            throw failure;
        }
    }

    private boolean takeFloor(int kind) {
        for (int current = live; current >= 0; current = live) {
            if (!floorRoom(current, kind)) return false;
            if (LIVE.compareAndSet(this, current, current + kind)) {
                if (account != null) account.workspace(kind == PREAMBLE ? PREAMBLE_CHARGE : BLOCK_CHARGE);
                return true;
            }
        }
        return false;
    }

    private static boolean floorRoom(int current, int kind) {
        return kind == PREAMBLE ? (current & PREAMBLE) == 0 : (current & (PREAMBLE - 1)) < FLOOR_BLOCKS;
    }

    private void releaseBlock(boolean prepaid) {
        if (prepaid) retiredBlock(1);
        else releaseView(layout.charge);
    }

    private void retiredBlock(int kind) {
        if (account != null) account.workspace(-(kind == PREAMBLE ? PREAMBLE_CHARGE : BLOCK_CHARGE));
        int left = LIVE.addAndGet(this, -kind);
        if (left == CLOSED) notifyRetired();
        else if (left >= 0) {
            ready(waiting);
            wakeObservers();
        }
    }

    private boolean reserveView(long charge) {
        return live >= 0 && (account == null || account.reserveView(charge));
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

    private long price(Need need, int prepaid) {
        if (floor == 0 || need.blocks == 0) return need.bytes;
        return Math.min(need.bytes, (long) Math.max(0, need.blocks - prepaid) * layout.charge);
    }

    private int availableBlocks() {
        return FLOOR_BLOCKS - (live & (PREAMBLE - 1));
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
        var next = new BackingWait(need, price(need, availableBlocks()), wake, new java.util.concurrent.atomic.AtomicBoolean());
        var previous = WAITING.getAndSet(this, next);
        if (account != null) {
            if (previous != null) account.withdraw(previous);
            if (live >= 0 && next.price > 0) {
                long held = need.dependent + Math.min(Long.MAX_VALUE - need.dependent, floor);
                long minimum = price(need, FLOOR_BLOCKS);
                account.register(next, next.price, minimum, held, false, () -> ready(next));
                if (waiting != next) account.withdraw(next);
            }
        }
        ready(next);
    }

    /** Bytes a copying write could take now, including the producer's open tail. */
    @Override public long writableBytes(int tail) {
        return live < 0 ? 0 : copyPrefix(Long.MAX_VALUE, 0, tail, true);
    }

    /** A prepaid block can be recycled by a carrier or an ACK even at a full limit. */
    public boolean impossible(Need need) {
        if (account == null || price(need, FLOOR_BLOCKS) == 0) return false;
        long held = need.dependent + Math.min(Long.MAX_VALUE - need.dependent, floor);
        return account.decide(price(need, availableBlocks()), price(need, FLOOR_BLOCKS), held) == SharedMemory.Decision.IMPOSSIBLE;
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
        boolean recycle = wait.price == 0 || price(wait.need, availableBlocks()) < wait.price;
        if (!ended && !recycle && account.offered(wait) == 0) return;
        if (!wait.notified.compareAndSet(false, true) || waiting != wait) return;
        if ((ended || recycle) && WAITING.compareAndSet(this, wait, null) && account != null) account.withdraw(wait);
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
        if (account != null && floor != 0) account.returnSendFloor(floor);
        Runnable notify = retired;
        retired = null;
        notify.run();
    }
}
