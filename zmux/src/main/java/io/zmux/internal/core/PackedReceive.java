package io.zmux.internal.core;

import io.zmux.internal.buffer.OffsetPageBits;

import io.zmux.internal.core.CompactStore.Slice;
import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.util.Bufs;
import java.nio.ByteBuffer;
import java.util.TreeMap;

import static io.zmux.internal.buffer.OffsetPageBits.SIZE;

/** The bounded receive representation used when a retained view cannot be afforded. */
final class PackedReceive {
    private final CompactStore store;
    private final TreeMap<Long, Slice> pages = new TreeMap<>();
    private final RecvBuffer.Storage storage;
    private long bytes;

    PackedReceive(RecvBuffer.Storage storage) { this.storage = storage; store = storage.compact(); }

    long bytes() { return bytes; }

    long insert(long offset, ByteBuffer source, int pos, int length) {
        long added = 0;
        while (length != 0) {
            long base = OffsetPageBits.base(offset);
            int start = (int) (offset - base);
            int n = Math.min(SIZE - start, length);
            Slice page = pages.get(base);
            if (page == null) {
                page = new Slice();
                pages.put(base, page);
            }
            store.extend(page, start, start + n);
            var bits = page.present;
            int end = start + n;
            for (int at = bits.next(start, false); at < end; at = bits.next(at, false)) {
                int stop = Math.min(end, bits.next(at, true));
                Bufs.put(page.data(), page.at(at), source, pos + at - start, stop - at);
                added += bits.add(at, stop);
                at = stop;
            }
            offset += n;
            pos += n;
            length -= n;
        }
        bytes += added;
        storage.packedCopy(added);
        return added;
    }

    long contiguous(long offset) {
        while (true) {
            long base = OffsetPageBits.base(offset);
            Slice page = pages.get(base);
            if (page == null) return offset;
            int end = page.present.next((int) (offset - base), false);
            offset = base + end;
            if (end < SIZE) return offset;
        }
    }

    int read(long offset, ByteBuffer dst, int max) {
        int copied = 0;
        while (copied < max) {
            long base = OffsetPageBits.base(offset);
            Slice page = pages.get(base);
            if (page == null) break;
            int start = (int) (offset - base);
            int n = Math.min(page.present.next(start, false) - start, max - copied);
            if (n == 0) break;
            Bufs.put(dst, dst.position(), page.data(), page.at(start), n);
            dst.position(dst.position() + n);
            remove(base, page, start, start + n);
            offset += n;
            copied += n;
        }
        return copied;
    }

    StreamRecv.Chunk take(long offset, int max) {
        long base = OffsetPageBits.base(offset);
        Slice page = pages.get(base);
        if (page == null || max == 0) return null;
        int start = (int) (offset - base);
        int n = Math.min(page.present.next(start, false) - start, max);
        if (n == 0) return null;
        var root = storage.detach(page.data(), page.at(start), n);
        remove(base, page, start, start + n);
        return new StreamRecv.Chunk(root.data().duplicate(), root, false);
    }

    StreamRecv.Chunk borrow(long offset, int max, ReceiveLoans loans) throws CoreException {
        long base = OffsetPageBits.base(offset);
        Slice page = pages.get(base);
        if (page == null || max == 0) return null;
        int start = (int) (offset - base);
        int n = Math.min(page.present.next(start, false) - start, max);
        if (n == 0) return null;
        var root = storage.detach(page.data(), page.at(start), n);
        var loan = loans.acquire(root, true);
        if (loan == null) {
            root.unref();
            throw CoreException.of(CoreException.Reason.CHUNK_BUDGET);
        }
        remove(base, page, start, start + n);
        return new StreamRecv.Chunk(root.data().duplicate(), loan, false);
    }

    private void remove(long base, Slice page, int from, int to) {
        bytes -= page.present.remove(from, to);
        store.trim(page, from, to);
        if (page.present.count() == 0) pages.remove(base);
    }

    long discard(long from, long to) {
        long before = bytes;
        Long key = pages.ceilingKey(OffsetPageBits.base(from));
        while (key != null && key < to) {
            long base = key;
            remove(base, pages.get(key), (int) Math.max(0, from - base), (int) Math.min(SIZE, to - base));
            key = pages.higherKey(key);
        }
        return before - bytes;
    }
}
