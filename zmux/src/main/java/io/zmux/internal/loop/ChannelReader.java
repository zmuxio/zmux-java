package io.zmux.internal.loop;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveSpans;
import io.zmux.internal.util.Bufs;
import java.nio.ByteBuffer;

/**
 * The inbound half's read buffer: unprocessed bytes [pos, lim) of a pooled buffer. Complete
 * records go to the core, which may keep references to the buffer; a partial record stays.
 * An idle half holds no buffer.
 */
final class ChannelReader {
    // One framed record plus the probe that can overlap its first read.
    static final long SEGMENTED_WORKSPACE = 4L * BufferPool.SIZE + io.zmux.internal.buffer.ReceiveSpans.spanOverhead(4);
    static final long WORKING_BYTES = io.zmux.internal.buffer.ReceiveSizes.FRAMED_RECORD
            + BufferPool.IDLE_SIZE + ReceiveSpans.spanOverhead(1);
    private final boolean socket;

    private final BufferPool pool;
    BufferPool.Domain cache;
    ReadBuf buf;
    int pos;
    int lim;
    private ReceiveSpans ranges;
    private boolean compacted;

    ChannelReader(BufferPool pool) { this(pool, false); }

    ChannelReader(BufferPool pool, boolean socket) {
        this.pool = pool;
        this.socket = socket;
    }

    /** A buffer positioned for the next read into [lim, capacity). */
    ByteBuffer room() {
        return room(false, false, 1);
    }

    /** Reserves a tail for a socket read, borrowed input, or one TLS unwrap. */
    ByteBuffer room(boolean segmented, boolean idle, int minimum) {
        if (socket) {
            // TCP can always append to a contiguous partial record. The
            // complete prefix was compacted or transferred to a paid root.
            if (buf != null && capacity() - lim < minimum && capacity() == BufferPool.IDLE_SIZE)
                reserve(io.zmux.internal.buffer.ReceiveSizes.FRAMED_RECORD);
        } else if (segmented && buf != null && capacity() - lim < minimum) stash();
        if (buf == null) {
            buf = idle && !hasRanges() ? pool.takeIdle(cache) : take(1);
            pos = lim = 0;
        }
        ByteBuffer b = buf.data();
        b.limit(b.capacity()).position(lim);
        return b;
    }

    /**
     * Makes the buffer hold at least need unread bytes contiguously, moving them to a larger block when the current
     * one cannot; no-op without a buffer (the next one is a full block) or with segmented input.
     */
    void reserve(int need) {
        if (buf == null || hasRanges() || capacity() - pos >= need) return;
        ReadBuf nb = take(Math.max(need, lim - pos));
        Bufs.put(nb.data(), 0, buf.data(), pos, lim - pos);
        lim -= pos;
        pos = 0;
        buf.unref();
        buf = nb;
    }

    private ReadBuf take(int need) {
        return socket && need <= io.zmux.internal.buffer.ReceiveSizes.FRAMED_RECORD
                ? pool.takeFrame(cache) : pool.takeContiguous(need, cache);
    }

    int capacity() {
        return buf.data().capacity();
    }

    boolean hasPartial() {
        return hasRanges() || (buf != null && pos < lim);
    }

    boolean hasRanges() {
        return ranges != null && ranges.size() != 0;
    }

    int unreadBytes() {
        return (ranges == null ? 0 : ranges.size()) + lim - pos;
    }

    void hold(ReadBuf owner, ByteBuffer data, int from, int to) {
        stash();
        if (ranges == null) ranges = new ReceiveSpans();
        ranges.retain(owner, data, from, to);
    }

    private void publishTail() {
        if (buf != null && pos != lim) {
            if (ranges == null) ranges = new ReceiveSpans();
            ranges.retain(buf, buf.data(), pos, lim);
            pos = lim;
        }
    }

    private void stash() {
        if (buf == null) return;
        publishTail();
        releaseTail();
    }

    private void releaseTail() {
        if (buf != null) buf.unref();
        buf = null;
        pos = lim = 0;
        compacted = false;
    }

    ReceiveSpans ranges() {
        publishTail();
        return ranges;
    }

    /** A sparse suffix keeps at most two batch capacities between delivery calls. */
    int compactSparseCarry() {
        if (!hasRanges()) return 0;
        publishTail();
        if (ranges.footprint() <= 2L * BufferPool.SIZE + ReceiveSpans.spanOverhead(2)) return 0;
        int bytes = ranges.size();
        // A long batch may be in an admission replay, before framing has examined it.
        if (bytes > BufferPool.SIZE) return 0;
        ReadBuf packed = pool.take(cache);
        try {
            ranges.write(0, packed.data(), bytes);
        } catch (RuntimeException | Error failure) {
            packed.unref();
            throw failure;
        }
        ranges.release();
        releaseTail();
        buf = packed;
        lim = bytes;
        compacted = true;
        return bytes;
    }

    boolean compacted() { return compacted; }

    byte[] copyUnread() {
        byte[] bytes = new byte[unreadBytes()];
        int head = ranges == null ? 0 : ranges.size();
        if (head != 0) ranges.copy(0, bytes, 0, head);
        if (buf != null) Bufs.get(buf.data(), pos, bytes, head, lim - pos);
        return bytes;
    }

    /** Moves the saved input to a reader that will fill future blocks from its own pool. */
    void moveTo(ChannelReader next) {
        if (next.buf != null) throw new IllegalStateException("target reader already holds input");
        next.buf = buf;
        next.pos = pos;
        next.lim = lim;
        next.ranges = ranges;
        next.compacted = compacted;
        buf = null;
        ranges = null;
        compacted = false;
        pos = lim = 0;
    }

    /** Keeps an incomplete suffix. Only framing gates that require contiguous input move bytes. */
    void consumed(int n, boolean segmented) {
        if (hasRanges()) {
            ranges.consume(n);
            if (!hasRanges()) releaseTail();
            return;
        }
        // The delivery ended the half, which dropped the buffer.
        if (buf == null) return;
        pos += n;
        if (pos == lim) {
            releaseTail();
            return;
        }
        if (pos > 0 && (socket || (!segmented && (lim == capacity() || capacity() - lim < 16 << 10)))) {
            ByteBuffer src = buf.data();
            if (buf.refs() == 1) {
                src.limit(lim).position(pos);
                ByteBuffer dup = src.slice();
                src.clear();
                src.put(dup);
                lim -= pos;
                pos = 0;
            } else {
                ReadBuf nb = take(lim - pos);
                ByteBuffer d = nb.data();
                d.clear();
                Bufs.put(d, 0, src, pos, lim - pos);
                lim -= pos;
                pos = 0;
                buf.unref();
                buf = nb;
            }
        }
    }

    /** A short partial header should not pin a full frame across readiness waits. */
    void parkSocket() {
        if (!hasPartial()) {
            releaseTail();
            return;
        }
        int count = lim - pos;
        if (hasRanges() || count > BufferPool.IDLE_SIZE || capacity() <= BufferPool.IDLE_SIZE) return;
        ReadBuf header = pool.takeIdle(cache);
        Bufs.put(header.data(), 0, buf.data(), pos, count);
        ReadBuf old = buf;
        buf = header;
        pos = 0;
        lim = count;
        old.unref();
    }

    /** Drops the buffer (the half ended). */
    void release() {
        if (ranges != null) ranges.release();
        releaseTail();
    }
}
