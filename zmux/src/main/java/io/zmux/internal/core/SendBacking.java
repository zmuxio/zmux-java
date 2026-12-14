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

    /** The wait condition for either a prepaid payload block or its optional equivalent. */
    public static final long PAYLOAD_BLOCK = -1;
    private record BackingWait(long bytes, long dependent, Runnable wake, java.util.concurrent.atomic.AtomicBoolean notified) {
    }

    private static final int CLOSED = Integer.MIN_VALUE;
    private static final int PREAMBLE = 1 << 8;
    private volatile ConnFlow conn;
    private final SharedMemory.Receive account;
    private final long floor;

    record Layout(int bytes, int charge, int descriptor) {}
    private static final Layout STANDARD = new Layout(BLOCK_BYTES, BLOCK_CHARGE, VIEW_CHARGE);
    private final Layout layout;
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
        if (grant.slice) return max;
        int wanted = blocks(max, tail);
        if (wanted == 0) return max;
        int paid = 0;
        if (floor != 0) {
            for (;;) {
                int current = live;
                if (current < 0) return 0;
                paid = Math.min(wanted, FLOOR_BLOCKS - (current & (PREAMBLE - 1)));
                if (paid == 0 || LIVE.compareAndSet(this, current, current + paid)) break;
            }
        }
        int extra = wanted - paid;
        BackingWait w = waiting;
        if (extra > 0 && account != null) {
            extra = (int) account.sendBlocks(w, extra, Math.max(0, blocks(min, tail) - paid), layout.charge, false);
        }
        if (paid + extra < blocks(min, tail)) {
            if (paid > 0 && LIVE.addAndGet(this, -paid) == CLOSED) notifyRetired();
            return 0;
        }
        if (paid > 0 && account != null) account.workspace((long) paid * layout.charge);
        grant.prepaidBlocks = paid;
        grant.optionalBlocks = extra;
        if (w != null) cancelWait();
        return (int) Math.min(max, tail + (long) (paid + extra) * layout.bytes);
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
        else if (left >= 0) ready();
    }

    private boolean reserveView(long charge) {
        return live >= 0 && (account == null || account.reserveView(charge));
    }

    private void releaseView(long charge) {
        if (account != null) account.releaseView(charge);
        ready();
    }

    /** Negative needs permit a prepaid copy as an alternative to the quoted
     * view. Positive needs are independent receipt costs with no fallback. */
    public long minimum(ReadBuf source) {
        if (source == null) return PAYLOAD_BLOCK;
        long root = source.coverCost(this);
        return root < layout.charge - layout.descriptor ? -(root + layout.descriptor + 1) : PAYLOAD_BLOCK;
    }

    private long price(long need) {
        if (need == PAYLOAD_BLOCK) return layout.charge;
        return need < 0 ? -need - 1 : need;
    }

    /** Roots are billed through their last reference. Each slice pays its own descriptor. */
    boolean reserveSlice(ReadBuf source) {
        if (live < 0 || source.refs() <= 0) return false;
        if (account == null) return true;
        // The enclosing settlement keeps the offer available while pricing
        // the actual root, including an exclusive ownership transfer.
        BackingWait w = waiting;
        if (w != null && w.bytes < PAYLOAD_BLOCK) cancelWait();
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
        if (w == null || w.bytes < 0) return live >= 0 && charge.prepare(account);
        if (live < 0 || !charge.prepare(account, w)) return false;
        if (WAITING.compareAndSet(this, w, null) && account != null) account.withdraw(w);
        return true;
    }

    /** A return can race registration. The same predicate governs both the probe and eventual wake. */
    public void waitForBacking(long bytes, Runnable wake) {
        waitForBacking(bytes, 0, wake);
    }

    public void waitForBacking(long bytes, long dependent, Runnable wake) {
        var existing = waiting;
        if (existing != null && existing.wake == wake && existing.bytes == bytes && existing.dependent == dependent) return;
        var next = new BackingWait(bytes, dependent, wake, new java.util.concurrent.atomic.AtomicBoolean());
        var previous = WAITING.getAndSet(this, next);
        if (account != null) {
            if (previous != null) account.withdraw(previous);
            if (live >= 0 && !(bytes < 0 && floor != 0 && floorRoom(live, 1))) {
                long held = dependent + Math.min(Long.MAX_VALUE - dependent, floor);
                account.await(next, price(bytes), held, this::ready);
                if (waiting != next) account.withdraw(next);
            }
        }
        ready();
    }

    /** Bytes a copying write could take now, including the producer's open tail. */
    @Override public long writableBytes(int tail) {
        int current = live;
        if (current < 0) return 0;
        if (account == null) return Long.MAX_VALUE;
        long prepaid = floor == 0 ? 0 : FLOOR_BLOCKS - (current & (PREAMBLE - 1));
        BackingWait w = waiting;
        long blocks = account.sendBlocks(w, (Long.MAX_VALUE - tail) / layout.bytes - prepaid, 0, layout.charge, true);
        return tail + (prepaid + blocks) * layout.bytes;
    }

    /** A prepaid block can be recycled by a carrier or an ACK even at a full limit. */
    boolean impossible(long bytes) { return impossible(bytes, 0); }

    public boolean impossible(long bytes, long dependent) {
        if (account == null || (bytes < 0 && floor != 0)) return false;
        long minimum = price(bytes);
        return account.decide(minimum, minimum, dependent + Math.min(Long.MAX_VALUE - dependent, floor)) == SharedMemory.Decision.IMPOSSIBLE;
    }

    public boolean blockReady() { return room(PAYLOAD_BLOCK, 0); }

    private boolean room(long bytes, long dependent) {
        int current = live;
        if (current < 0 || account == null) return true;
        if (impossible(bytes, dependent)) return true;
        if (bytes == PAYLOAD_BLOCK) return writableBytes(0) > 0;
        return account.viewRoom() >= bytes;
    }

    public void cancelWait() {
        var previous = WAITING.getAndSet(this, null);
        if (previous != null && account != null) account.withdraw(previous);
    }

    void ready() {
        BackingWait wait = waiting;
        if (wait == null || wait.notified.get()) return;
        boolean ended = live < 0 || account == null || impossible(wait.bytes, wait.dependent);
        boolean recycle = wait.bytes < 0 && floor != 0 && floorRoom(live, 1);
        if (!ended && !recycle && account.offered(wait) == 0) return;
        if (!wait.notified.compareAndSet(false, true) || waiting != wait) return;
        if ((ended || recycle) && WAITING.compareAndSet(this, wait, null) && account != null) account.withdraw(wait);
        wait.wake.run();
    }

    void close(Runnable discarded) {
        if (live < 0) return;
        retired = discarded;
        if (LIVE.getAndUpdate(this, value -> value | CLOSED) == 0) notifyRetired();
        ready();
        cancelWait();
        conn = null;
    }

    private void notifyRetired() {
        if (account != null && floor != 0) account.returnSendFloor(floor);
        Runnable notify = retired;
        retired = null;
        notify.run();
    }
}
