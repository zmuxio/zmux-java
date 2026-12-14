package io.zmux.internal.core;

import java.util.AbstractList;

/** Indexed FIFO. Only page references move when the ring grows or shrinks. */
final class PagedQueue<T> extends AbstractList<T> {
    static final int PAGE = 32;
    // A setup record can be acknowledged before a second sample arrives.
    // Keep that one reference here until an overlapping sample needs a ring.
    private T first;
    private Object[][] pages;
    private int start, count;

    @Override public int size() { return count; }

    // Android before API 35 has no inherited List.getFirst().
    @Override public T getFirst() {
        if (count == 0) throw new java.util.NoSuchElementException();
        return get(0);
    }

    private int slot(int index) {
        return (index / PAGE) & (pages.length - 1);
    }

    // Only values of T enter the private page arrays through add and set.
    @Override @SuppressWarnings("unchecked")
    public T get(int index) {
        if (index < 0 || index >= count) throw new IndexOutOfBoundsException();
        if (pages == null) return first;
        int at = start + index;
        return (T) pages[slot(at)][at % PAGE];
    }

    @Override public T set(int index, T item) {
        T old = get(index);
        if (pages == null) {
            first = item;
            return old;
        }
        int at = start + index;
        pages[slot(at)][at % PAGE] = item;
        return old;
    }

    private void resize(int length) {
        Object[][] next = new Object[length][];
        int used = (start % PAGE + count + PAGE - 1) / PAGE;
        for (int i = 0; i < used; i++) next[i] = pages[slot(start + i * PAGE)];
        pages = next;
        start %= PAGE;
    }

    @Override public boolean add(T item) {
        if (pages == null) {
            if (count == 0) {
                first = item;
                count = 1;
                return true;
            }
            pages = new Object[2][];
            pages[0] = new Object[PAGE];
            pages[0][0] = first;
            first = null;
        }
        if (start % PAGE + count == pages.length * PAGE) resize(pages.length * 2);
        int at = start + count++;
        int page = slot(at);
        if (pages[page] == null) pages[page] = new Object[PAGE];
        pages[page][at % PAGE] = item;
        return true;
    }

    void discard(int n) {
        if (n < 0 || n > count) throw new IndexOutOfBoundsException();
        if (n == 0) return;
        if (pages == null) {
            count = 0;
            first = null;
            return;
        }
        while (n > 0) {
            int from = start % PAGE;
            int take = Math.min(n, PAGE - from);
            java.util.Arrays.fill(pages[slot(start)], from, from + take, null);
            start = (start + take) % (pages.length * PAGE);
            count -= take;
            n -= take;
        }
        if (count == 0) start = 0;
        if (pages.length > 2 && count <= pages.length * PAGE / 4) {
            int length = pages.length / 2;
            while (length > 2 && count <= length * PAGE / 4) length /= 2;
            resize(length);
        }
    }
}
