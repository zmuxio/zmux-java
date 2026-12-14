package io.zmux.internal.loop;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveSizes;
import io.zmux.internal.core.Batch;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A host's read leases. Heap classes serve authenticated records and the direct class
 * serves batched byte input. Hosts with the default limit share returned storage.
 */
public final class BufferPool implements ReadBuf.SendPool {
    static final int IDLE_SIZE = 256;
    static final int SIZE = 128 << 10;
    private static final int FIRST_SHIFT = 8;
    private static final int LAST_SHIFT = 17;
    private static final int TYPICAL_SEALED = 1280;
    private static final int TYPICAL_CLASS = 3;
    // Heap encoder blocks above the ordinary record classes. The prepaid
    // record must fit exactly even when no optional expansion is affordable.
    private static final int ENCODER_FRAME = LAST_SHIFT + 2 - FIRST_SHIFT;
    private static final int ENCODER_BATCH = ENCODER_FRAME + 1;
    private static final int DIRECT_IDLE_CLASS = ENCODER_BATCH + 1;
    private static final int FRAME_CLASS = DIRECT_IDLE_CLASS + 1;
    private static final int DIRECT_CLASS = FRAME_CLASS + 1;
    /** Idle bytes retained across the hosts using the default setting. */
    public static final long DEFAULT_IDLE_BYTES = 8L << 20;
    /** The decay period: a block that stays in a shared list for a whole period is released. */
    static final long TRIM_PERIOD_NANOS = TimeUnit.SECONDS.toNanos(5);

    private static final ReturnedBlocks DEFAULT = new ReturnedBlocks(DEFAULT_IDLE_BYTES);
    /** Cache attribution survives the session, without retaining the session or its budget. */
    public static final class Domain {
        private final AtomicLong idle = new AtomicLong();
        private final java.util.WeakHashMap<ReturnedBlocks, Boolean> pools = new java.util.WeakHashMap<>();
        public volatile boolean paused;

        private final java.util.function.LongConsumer change;
        public Domain(java.util.function.LongConsumer change) { this.change = change; }
        public long idleBytes() { return idle.get(); }
        public void record(long delta) { idle.addAndGet(delta); }

        private synchronized boolean register(ReturnedBlocks blocks) {
            if (paused) return false;
            pools.put(blocks, Boolean.TRUE);
            return true;
        }

        public synchronized void purge() {
            for (ReturnedBlocks pool : pools.keySet()) pool.trim(true);
            pools.clear();
        }
    }

    private record Cached(ByteBuffer data, Domain domain) {
        ByteBuffer remove() {
            if (domain != null) domain.change.accept(-data.capacity());
            return data;
        }
    }

    private final ReturnedBlocks returned;
    private final java.util.function.Consumer<ReadBuf> recycle = this::give;
    private final AtomicLong allocations = new AtomicLong();
    private final AtomicInteger outstanding = new AtomicInteger();
    /** Blocks taken and not yet returned, when tracking is enabled for tests. */
    private final java.util.Set<ReadBuf> live = ReadBuf.TRACKING ? java.util.concurrent.ConcurrentHashMap.newKeySet() : null;

    BufferPool(long idleBytes) {
        this(new ReturnedBlocks(idleBytes));
    }

    private BufferPool(ReturnedBlocks returned) {
        this.returned = returned;
    }

    public static BufferPool forHost(long idleBytes) {
        return idleBytes == DEFAULT_IDLE_BYTES ? new BufferPool(DEFAULT) : new BufferPool(idleBytes);
    }

    /** A direct block for byte-stream batch input. */
    ReadBuf take() {
        return take(null);
    }

    ReadBuf takeFrame(Domain domain) {
        return take(FRAME_CLASS, ReceiveSizes.FRAMED_RECORD, domain);
    }

    ReadBuf take(Domain domain) { return take(DIRECT_CLASS, SIZE, domain); }

    /** A block that holds at least capacity contiguous bytes: a batch block, or an unpooled heap block above it. */
    ReadBuf takeContiguous(int capacity, Domain domain) {
        if (capacity <= SIZE) return take(domain);
        allocations.incrementAndGet();
        outstanding.incrementAndGet();
        ReadBuf buf = new ReadBuf(ByteBuffer.allocate(capacity), this::forget);
        if (live != null) live.add(buf);
        return buf;
    }

    private void forget(ReadBuf buf) {
        outstanding.decrementAndGet();
        if (live != null) live.remove(buf);
    }

    ReadBuf takeIdle() {
        return takeIdle(null);
    }

    ReadBuf takeIdle(Domain domain) { return take(DIRECT_IDLE_CLASS, IDLE_SIZE, domain); }

    @Override public ReadBuf encoderBlock(int bytes, io.zmux.internal.memory.SharedMemory.Receive account) {
        int index = heapClass(bytes);
        if (bytes != capacity(index)) throw new IllegalArgumentException("unfunded encoder class");
        return take(index, bytes, account == null ? null : account.cache());
    }

    @Override public ReadBuf sendBlock(int size, io.zmux.internal.memory.SharedMemory.Receive account, Runnable released) {
        return takeSend(size, account == null ? null : account.cache(), released);
    }

    /** A write block follows the same return path, after the final queue or carrier pin. */
    public ReadBuf takeSend(int size, Domain domain, Runnable released) {
        int index = recordClass(size);
        return take(index, capacity(index), buf -> {
            try { give(buf, domain); }
            finally { released.run(); }
        });
    }

    /** A heap block for an authenticated record, including any framing prefix. */
    ReadBuf takeRecord(int length) { return takeRecord(length, null); }

    ReadBuf takeRecord(int length, Domain domain) {
        if (length < 0 || length > 1 << LAST_SHIFT) throw new IllegalArgumentException("record capacity");
        int index = recordClass(length);
        return take(index, capacity(index), domain);
    }

    private static int recordClass(int length) {
        if (length > 1024 && length <= TYPICAL_SEALED) return TYPICAL_CLASS;
        int shift = Math.max(FIRST_SHIFT, Integer.SIZE - Integer.numberOfLeadingZeros(Math.max(1, length) - 1));
        return shift - FIRST_SHIFT + (length > TYPICAL_SEALED ? 1 : 0);
    }

    private static int heapClass(int capacity) {
        if (capacity == Batch.RECORD_ARENA) return ENCODER_FRAME;
        if (capacity == Batch.BATCH_ARENA) return ENCODER_BATCH;
        return recordClass(capacity);
    }

    private static int capacity(int index) {
        if (index == ENCODER_FRAME) return Batch.RECORD_ARENA;
        if (index == ENCODER_BATCH) return Batch.BATCH_ARENA;
        if (index == FRAME_CLASS) return ReceiveSizes.FRAMED_RECORD;
        if (index == DIRECT_CLASS) return SIZE;
        if (index == DIRECT_IDLE_CLASS) return IDLE_SIZE;
        if (index == TYPICAL_CLASS) return TYPICAL_SEALED;
        return 1 << (FIRST_SHIFT + index - (index > TYPICAL_CLASS ? 1 : 0));
    }

    private ReadBuf take(int index, int capacity, Domain domain) {
        return take(index, capacity, domain == null ? recycle : buf -> give(buf, domain));
    }

    private ReadBuf take(int index, int capacity, java.util.function.Consumer<ReadBuf> release) {
        ByteBuffer data = returned.take(index, capacity);
        if (data == null) {
            data = index >= DIRECT_IDLE_CLASS ? ByteBuffer.allocateDirect(capacity) : ByteBuffer.allocate(capacity);
            allocations.incrementAndGet();
        }
        data.clear();
        outstanding.incrementAndGet();
        ReadBuf buf = new ReadBuf(data, release);
        if (live != null) live.add(buf);
        return buf;
    }

    private void give(ReadBuf buf) { give(buf, null); }

    private void give(ReadBuf buf, Domain domain) {
        outstanding.decrementAndGet();
        if (live != null) live.remove(buf);
        returned.give(buf.data(), domain);
    }

    /** Backing storage allocations, excluding a new owner for each lease. */
    long allocations() { return allocations.get(); }

    long idleBytes() { return returned.idleBytes(); }

    /** One trim pass, as the trim thread runs it each period (tests). */
    boolean trim() { return returned.trim(); }

    /** The trim owner's final check for a concurrent return (tests). */
    boolean continueTrim() { return returned.continueTrim(); }

    /** Keeps the trim thread from starting, so a test runs the passes itself. */
    void holdTrim() { returned.trimming.set(true); }

    /** Buffers taken and not yet returned (tests: leak checks). */
    int outstanding() { return outstanding.get(); }

    /** The reference histories of the buffers not yet returned; empty unless tracking (tests). */
    String outstandingTrace() {
        if (live == null) return "";
        var out = new StringBuilder();
        for (ReadBuf rb : live) out.append("outstanding read buffer, refs ").append(rb.refs()).append('\n').append(rb.trace());
        return out.toString();
    }

    private static final class ReturnedBlocks {
        private static final class Bin {
            final AtomicReference<Cached> hot = new AtomicReference<>();
            final ConcurrentLinkedQueue<Cached> spare = new ConcurrentLinkedQueue<>();
            final AtomicInteger count = new AtomicInteger();
            /** The fewest blocks in spare since the last trim. */
            final AtomicInteger low = new AtomicInteger();

            ByteBuffer poll() {
                Cached data = spare.poll();
                if (data != null) {
                    int n = count.decrementAndGet();
                    low.accumulateAndGet(n, Math::min);
                }
                return data == null ? null : data.remove();
            }
        }

        private final List<Bin> classes = new ArrayList<>(DIRECT_CLASS + 1);
        private final AtomicLong bytes = new AtomicLong();
        private final long limit;
        private final boolean hotSlots;
        /** A trim thread runs while the lists hold blocks. */
        private final AtomicBoolean trimming = new AtomicBoolean();

        ReturnedBlocks(long limit) {
            int reserved = 0;
            for (int i = 0; i <= DIRECT_CLASS; i++) {
                classes.add(new Bin());
                reserved += capacity(i);
            }
            hotSlots = limit >= reserved;
            this.limit = hotSlots ? limit - reserved : limit;
        }

        ByteBuffer take(int index, int capacity) {
            Bin bin = classes.get(index);
            Cached hot = hotSlots ? bin.hot.getAndSet(null) : null;
            if (hot != null) return hot.remove();
            ByteBuffer data = bin.poll();
            if (data != null) bytes.addAndGet(-capacity);
            return data;
        }

        void give(ByteBuffer data, Domain domain) {
            if (domain != null && !domain.register(this)) return;
            int capacity = data.capacity();
            int index = data.isDirect() ? (capacity == IDLE_SIZE ? DIRECT_IDLE_CLASS
                    : capacity == ReceiveSizes.FRAMED_RECORD ? FRAME_CLASS : DIRECT_CLASS) : heapClass(capacity);
            Bin bin = classes.get(index);
            Cached block = new Cached(data, domain);
            if (domain != null) domain.change.accept(capacity);
            if (!hotSlots || !bin.hot.compareAndSet(null, block)) {
                if (!reserve(index, capacity)) {
                    block.remove();
                    return;
                }
                bin.spare.add(block);
                bin.count.incrementAndGet();
            }
            if (domain != null && domain.paused) trim(true);
            else if (trimming.compareAndSet(false, true)) startTrim();
        }

        private void startTrim() {
            var thread = new Thread(() -> {
                try {
                    do {
                        TimeUnit.NANOSECONDS.sleep(TRIM_PERIOD_NANOS);
                    } while (trim());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (continueTrim()) startTrim();
            }, "zmux-receive-trim");
            thread.setDaemon(true);
            thread.start();
        }

        boolean continueTrim() {
            // A return after its bin was visited saw an active trimmer. Drop
            // ownership before rechecking both spare lists and attributed hot
            // slots, so either the return or this thread starts the next pass.
            trimming.set(false);
            if (bytes.get() > 0) return trimming.compareAndSet(false, true);
            for (Bin bin : classes) {
                Cached hot = bin.hot.get();
                if (hot != null && hot.domain() != null) return trimming.compareAndSet(false, true);
            }
            return false;
        }

        /** Releases the blocks each list kept unused since the previous pass, oldest first; whether any stay listed. */
        boolean trim() { return trim(false); }

        boolean trim(boolean force) {
            boolean listed = false;
            for (Bin bin : classes) {
                Cached hot = bin.hot.get();
                if (hot != null && (force || hot.domain() != null) && bin.hot.compareAndSet(hot, null)) hot.remove();
                for (int n = force ? bin.count.get() : Math.min(bin.low.get(), bin.count.get()); n > 0; n--) {
                    ByteBuffer victim = bin.poll();
                    if (victim == null) break;
                    bytes.addAndGet(-victim.capacity());
                }
                int left = bin.count.get();
                bin.low.set(left);
                listed |= left > 0;
            }
            return listed;
        }

        private boolean reserve(int index, int capacity) {
            if (capacity > limit) return false;
            boolean evicted = false;
            while (true) {
                long current = bytes.get();
                if (capacity <= limit - current) {
                    if (bytes.compareAndSet(current, current + capacity)) return true;
                } else {
                    if (evicted || !evictLarger(index)) return false;
                    evicted = true;
                }
            }
        }

        /** Large returned batches must leave room for classes used by short records. */
        private boolean evictLarger(int index) {
            for (int i = classes.size() - 1; i > index; i--) {
                ByteBuffer victim = classes.get(i).poll();
                if (victim == null) continue;
                bytes.addAndGet(-victim.capacity());
                return true;
            }
            return false;
        }

        long idleBytes() {
            long total = bytes.get();
            if (hotSlots) {
                for (Bin bin : classes) {
                    Cached data = bin.hot.get();
                    if (data != null) total += data.data().capacity();
                }
            }
            return total;
        }
    }
}
