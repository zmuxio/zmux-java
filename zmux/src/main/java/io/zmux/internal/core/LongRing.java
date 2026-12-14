package io.zmux.internal.core;

/** Packed ACK marks and segment tuples. Keep small rings warm across bursts. */
abstract class LongRing {
    private static final long[] EMPTY = {};
    private final int width;
    long[] values = EMPTY;
    private int head, size, mask = -1;

    LongRing(int width) { this.width = width; }

    final int size() { return size; }

    final int offset(int index) { return ((head + index) & mask) * width; }

    final int append() {
        if (size > mask) resize(Math.max(1, 2 * size));
        return offset(size++);
    }

    final void removeFirst(int n) {
        if (n == 0) return;
        if (n < 0 || n > size) throw new IndexOutOfBoundsException();
        head = (head + n) & mask;
        size -= n;
        trim();
    }

    final void clear() {
        head = size = 0;
        trim();
    }

    final void release() {
        values = EMPTY;
        mask = -1;
        head = size = 0;
    }

    private void trim() {
        int capacity = mask + 1;
        int next = capacity;
        while (next > PagedQueue.PAGE && size <= next / 4) next /= 2;
        if (next < capacity) resize(next);
    }

    private void resize(int capacity) {
        long[] next = new long[capacity * width];
        int first = Math.min(size, mask + 1 - head) * width;
        System.arraycopy(values, head * width, next, 0, first);
        System.arraycopy(values, 0, next, first, size * width - first);
        values = next;
        mask = capacity - 1;
        head = 0;
    }
}
