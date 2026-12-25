package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.util.Bufs;
import io.zmux.internal.util.Num;
import java.nio.ByteBuffer;

/** The retained bytes [base, end) of one sending direction. */
final class SendQueue {
    private static final class Segment {
        private ByteBuffer data;
        // Queue bounds are independent of the backing and of every in-flight view.
        private int position;
        private int limit;
        private final Pin pin;
        private long end;
        private long gapEnd;
        private boolean paidView;
        private ConnFlow gapOwner;

        void gap(ConnFlow next) {
            if (gapOwner == next) return;
            if (gapOwner != null) gapOwner.gap(pin.buf(), false);
            gapOwner = next;
            if (next != null) next.gap(pin.buf(), true);
        }
        private CarrierCharge.Slice receipt;
        private int receiptEnd;

        Segment(ByteBuffer data, ReadBuf owner, boolean paidView, CarrierCharge.Slice receipt) {
            this.data = data;
            position = data.position();
            limit = data.limit();
            this.pin = new Pin(owner);
            this.paidView = paidView;
            this.receipt = receipt;
            if (receipt != null) {
                receipt.charge().retain();
                receiptEnd = data.limit();
            }
        }
    }

    // A lone segment (often just the opening preamble) needs no index.
    private Segment last;
    private PagedQueue<Segment> earlier;
    private int cursor;
    private ReadBuf writable;
    private int liveReceipts;
    private long base;
    private long end;
    private SendBacking backing;

    SendQueue() {}

    SendQueue(SendBacking backing, long offset) {
        this.backing = backing;
        base = end = offset;
    }

    long base() { return base; }
    long end() { return end; }

    SendBacking backing() {
        if (backing == null) backing = new SendBacking(null, null, null, true);
        return backing;
    }

    /** Appends as many bytes as the existing tail and newly reserved blocks can back. */
    int tailRoom() { return writable == null ? 0 : backing().blockBytes() - last.limit; }

    /** The next copy starts a block of its own. */
    void sealTail() { writable = null; }

    int write(ByteBuffer p) {
        if (!p.hasRemaining()) return 0;
        int n = backing().reservePrefix(p.remaining(), 1, tailRoom(), null);
        if (backing().freshGranted()) sealTail();
        writeGranted(p, n);
        return n;
    }

    void writeGranted(ByteBuffer p, int n) {
        int bytes = backing().blockBytes();
        while (n > 0) {
            if (writable == null || last.limit == bytes) {
                writable = backing.grantedBlock();
                append(new Segment(writable.data(), writable, false, null));
                last.limit = 0;
            }
            int written = last.limit;
            int count = Math.min(n, bytes - written);
            Bufs.put(writable.data(), written, p, p.position(), count);
            p.position(p.position() + count);
            n -= count;
            last.limit += count;
            end += count;
            last.end = end;
        }
    }

    /** Takes a queue reference and, for a foreign view, its paid descriptor. */
    void writeRef(ByteBuffer p, ReadBuf root, boolean paidView, CarrierCharge.Slice receipt) {
        end += p.remaining();
        writable = null;
        if (last != null && last.pin.buf() == root && receipt == null && last.receipt == null
                && p.hasArray() && last.data.hasArray()) {
            ByteBuffer prior = last.data;
            if (prior.array() == p.array() && prior.arrayOffset() + last.limit == p.arrayOffset() + p.position()) {
                last.position += prior.arrayOffset();
                last.limit += prior.arrayOffset() + p.remaining();
                last.data = ByteBuffer.wrap(prior.array());
                if (paidView && last.paidView) backing().releaseSlice();
                last.paidView |= paidView;
                last.end = end;
                return;
            }
        }
        root.ref();
        var segment = new Segment(p.slice(), root, paidView, receipt);
        segment.end = end;
        append(segment);
        if (receipt != null) liveReceipts++;
    }

    private void append(Segment segment) {
        if (last != null) {
            if (earlier == null) earlier = new PagedQueue<>();
            earlier.add(last);
        }
        last = segment;
    }

    private int size() {
        return last == null ? 0 : earlier == null ? 1 : earlier.size() + 1;
    }

    private Segment at(int index) {
        return earlier == null || index == earlier.size() ? last : earlier.get(index);
    }

    /** Assigns wire offsets once, when the opening preamble becomes known. */
    void prepend(byte[] p) {
        ReadBuf owner = backing().preamble(p);
        var preamble = new Segment(owner.data(), owner, false, null);
        preamble.end = base + p.length;
        if (last == null) last = preamble;
        else {
            if (earlier == null) earlier = new PagedQueue<>();
            Segment carry = preamble;
            for (int i = 0; i < earlier.size(); i++) {
                carry = earlier.set(i, carry);
                carry.end += p.length;
            }
            earlier.add(carry);
            last.end += p.length;
        }
        cursor = 0;
        end += p.length;
    }

    /** First segment ending after off. Sequential sends stay on the cursor or its successor. */
    private int locate(long off) {
        int lo = 0, hi = size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (at(mid).end <= off) lo = mid + 1;
            else hi = mid;
        }
        return lo;
    }

    /** A view of up to max bytes at off (base <= off < end) in one segment. */
    record Peek(ByteBuffer data, Pin pin, CarrierCharge.Slice receipt, int position, int receiptBytes) {
        void attachReceipt(Batch batch) {
            if (receiptBytes == 0) return;
            long start = receipt.offset() + position;
            batch.charge(receipt.charge(), start, start + receiptBytes);
        }
    }

    Peek peek(long off, int max) {
        if (off < base || off >= end) return null;
        int index = cursor;
        Segment segment = at(index);
        if (off >= segment.end) segment = at(++index);
        if (off >= segment.end || off < segment.end - (segment.limit - segment.position)) {
            index = locate(off);
            segment = at(index);
        }
        if (index > cursor) cursor = index;
        int available = (int) (segment.end - off);
        int len = Math.min(available, max);
        int position = segment.limit - available;
        int receipted = segment.receipt == null ? 0 : Num.clamp(segment.receiptEnd - position, 0, len);
        return new Peek(Bufs.slice(segment.data, position, len), segment.pin, segment.receipt, position, receipted);
    }

    /** A segment pins its root until the contiguous prefix reaches its furthest selective ACK. */
    void gaps(ConnFlow conn, long from, long to) {
        for (int i = locate(from); i < size(); i++) {
            Segment s = at(i);
            s.gapEnd = Math.clamp(to, s.gapEnd, s.end);
            s.gap(conn);
            if (s.end >= to) break;
        }
    }

    /** Drops bytes below off. A batch may still hold the underlying backing. */
    void release(long off) {
        while (base < off && last != null) {
            Segment first = at(0);
            if (first.end <= off) {
                base = first.end;
                unlink();
                continue;
            }
            first.position += (int) (off - base);
            if (off >= first.gapEnd) first.gap(null);
            if (first.position >= first.receiptEnd) clearReceipt(first);
            base = off;
        }
        if (last == null) base = off;
    }

    private void unlink() {
        Segment segment = at(0);
        segment.gap(null);
        if (segment == last) {
            last = null;
            earlier = null;
        } else earlier.discard(1);
        if (cursor > 0) cursor--;
        if (segment.pin.buf() == writable) writable = null;
        try {
            clearReceipt(segment);
        } finally {
            try { segment.pin.buf().unref(); }
            finally { if (segment.paidView) backing().releaseSlice(); }
        }
    }

    private void clearReceipt(Segment segment) {
        CarrierCharge.Slice released = segment.receipt;
        if (released == null) return;
        segment.receipt = null;
        segment.receiptEnd = 0;
        liveReceipts--;
        released.charge().release();
    }

    /** The reset can abandon receipt ownership while already queued payload still has other pins. */
    void keepReceipts(long end) {
        if (liveReceipts == 0) return;
        for (int i = locate(end); i < size(); i++) {
            Segment segment = at(i);
            if (segment.receipt == null) continue;
            long start = segment.end - (segment.limit - segment.position);
            if (end <= start) clearReceipt(segment);
            else segment.receiptEnd = Math.min(segment.receiptEnd, segment.position + (int) (end - start));
        }
    }

    void drop() {
        while (last != null) unlink();
        base = end;
    }
}
