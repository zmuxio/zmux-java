package io.zmux.internal.core;

import io.zmux.internal.buffer.OffsetPageBits;
import java.nio.ByteBuffer;
import java.util.HashMap;

/**
 * Session-owned movable storage. No exported view points inside it. Each
 * size class has only one non-full slab, because a removal moves the last
 * live slice into the hole. The direction index follows that move.
 */
final class CompactStore {
    private final RecvBuffer.Storage storage;
    private HashMap<Integer, Slab> tails;

    CompactStore(RecvBuffer.Storage storage) { this.storage = storage; }

    // At most 5/4 of the live offset span, with exact widths through 8.
    private static int width(int n) {
        int step = Math.max(1, Integer.highestOneBit(n) >>> 2);
        return (n + step - 1) & -step;
    }

    // Reverse links belong to the direction index. The slab price includes
    // two bits per position for presence and arrival plus the slab header.
    // With >= 1024 positions this is <= 11/8 per position. At most one tail
    // per class plus a single resize coexist in the session working space.
    private static final class Slab {
        final Slab previous;
        final int width;
        final Slice[] index;
        final ByteBuffer data;
        final int charge;
        int count;

        Slab(Slab previous, int width, RecvBuffer.Storage storage) {
            this.previous = previous;
            this.width = width;
            int slots = (1024 + width - 1) / width;
            int bytes = slots * width;
            charge = bytes + (bytes + 3) / 4 + 128;
            storage.retainCompact(charge);
            try {
                data = ByteBuffer.allocate(bytes);
                index = new Slice[slots];
            } catch (RuntimeException | Error failure) {
                storage.releaseCompact(charge);
                throw failure;
            }
        }
    }

    static final class Slice {
        final OffsetPageBits present = new OffsetPageBits();
        private Slab slab;
        private int slot;
        private int origin, lo, hi;

        ByteBuffer data() { return slab.data; }
        int at(int offset) { return slot * slab.width + offset - origin; }
    }

    void extend(Slice slice, int start, int end) {
        if (slice.slab == null) resize(slice, start, end);
        else if (start < slice.lo || end > slice.hi) {
            resize(slice, Math.min(start, slice.lo), Math.max(end, slice.hi));
        }
    }

    void trim(Slice slice, int start, int end) {
        if (slice.present.count() == 0) {
            free(slice);
        } else if (start <= slice.lo || end >= slice.hi) {
            int lo = slice.present.next(slice.lo, true);
            int hi = end >= slice.hi ? Math.min(start, slice.hi) : slice.hi;
            while (slice.present.covered(hi - 1, hi) == 0) hi--;
            resize(slice, lo, hi);
        }
    }

    private void resize(Slice slice, int lo, int hi) {
        int span = hi - lo;
        // Keep the paid slot across small trims and regrowth, within the
        // same 5/4 bound as a fresh allocation. A prefix read need not
        // slide the remaining bytes to the beginning of the slot.
        if (slice.slab != null && span <= slice.slab.width && slice.slab.width * 4 <= span * 5) {
            if (lo < slice.origin || hi > slice.origin + slice.slab.width) {
                int origin = lo < slice.origin ? hi - slice.slab.width : lo;
                byte[] data = slice.data().array();
                System.arraycopy(data, slice.at(slice.lo), data, slice.at(slice.lo) + slice.origin - origin,
                        slice.hi - slice.lo);
                slice.origin = origin;
            }
            slice.lo = lo;
            slice.hi = hi;
            return;
        }
        int width = width(span);
        if (tails == null) tails = new HashMap<>();
        Slab next = tails.get(width);
        if (next == null || next.count == next.index.length) {
            next = new Slab(next, width, storage);
            tails.put(width, next);
        }
        int slot = next.count++;
        int origin = lo < slice.lo ? hi - width : lo;
        if (slice.slab != null) {
            int from = Math.max(lo, slice.lo);
            int length = Math.min(hi, slice.hi) - from;
            System.arraycopy(slice.data().array(), slice.at(from), next.data.array(), width * slot + from - origin, length);
            free(slice);
        }
        next.index[slot] = slice;
        slice.slot = slot;
        slice.slab = next;
        slice.origin = origin;
        slice.lo = lo;
        slice.hi = hi;
    }

    private void free(Slice slice) {
        Slab slab = slice.slab;
        Slab tail = tails.get(slab.width);
        int last = --tail.count;
        Slice moved = tail.index[last];
        if (moved != slice) {
            System.arraycopy(tail.data.array(), last * slab.width,
                    slab.data.array(), slice.slot * slab.width, slab.width);
            moved.slab = slab;
            moved.slot = slice.slot;
            slab.index[slice.slot] = moved;
        }
        tail.index[last] = null;
        slice.slab = null;
        if (last == 0) {
            if (tail.previous == null) tails.remove(slab.width);
            else tails.put(slab.width, tail.previous);
            if (tails.isEmpty()) tails = null;
            storage.releaseCompact(tail.charge);
        }
    }
}
