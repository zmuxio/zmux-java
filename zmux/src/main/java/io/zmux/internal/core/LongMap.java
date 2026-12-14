package io.zmux.internal.core;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.IntFunction;

/**
 * An open-addressing map from long keys to non-null values, without boxing: linear probing,
 * backward-shift deletion, load factor at most 1/2. Not thread-safe; it must not be modified
 * while {@link #values()} is iterated.
 */
public final class LongMap<V> {
    private long[] keys;
    private V[] vals;
    private int size;
    private int mask;
    private final int floor;
    /** Makes the value table; a typed table needs no cast on read. */
    private final IntFunction<V[]> table;

    /** A map whose value tables come from table, for example {@code Stream[]::new}. */
    public LongMap(IntFunction<V[]> table) { this(table, 16); }

    public LongMap(IntFunction<V[]> table, int expected) {
        this.table = Objects.requireNonNull(table, "null table");
        floor = Integer.highestOneBit(Math.max(4, expected * 2 - 1)) << 1;
    }

    private void allocate(int cap) {
        keys = new long[cap];
        vals = table.apply(cap);
        mask = cap - 1;
    }

    private static int slot(long key, int mask) {
        long h = key * 0x9E3779B97F4A7C15L; // Fibonacci hashing spreads IDs that differ in low bits only.
        return Long.hashCode(h) & mask;
    }

    public int size() { return size; }

    public boolean isEmpty() { return size == 0; }

    public V get(long key) {
        if (size == 0) return null;
        for (int i = slot(key, mask);; i = (i + 1) & mask) {
            V v = vals[i];
            if (v == null) return null;
            if (keys[i] == key) return v;
        }
    }

    public boolean containsKey(long key) { return get(key) != null; }

    /** Associates value with key; returns the previous value or null. */
    public V put(long key, V value) {
        Objects.requireNonNull(value, "null value");
        if (vals == null) allocate(floor);
        int i = slot(key, mask);
        for (;; i = (i + 1) & mask) {
            V v = vals[i];
            if (v == null) break;
            if (keys[i] == key) { vals[i] = value; return v; }
        }
        keys[i] = key; vals[i] = value;
        if (++size * 2 > keys.length) resize(keys.length * 2);
        return null;
    }

    /** Removes key; returns its value or null. */
    public V remove(long key) {
        if (size == 0) return null;
        int i = slot(key, mask);
        for (;; i = (i + 1) & mask) {
            V v = vals[i];
            if (v == null) return null;
            if (keys[i] == key) break;
        }
        V old = vals[i];
        // Backward shift: move later entries of the probe run into the hole.
        for (int hole = i, j = (i + 1) & mask;; j = (j + 1) & mask) {
            if (vals[j] == null) { vals[hole] = null; break; }
            int home = slot(keys[j], mask);
            if (((j - home) & mask) >= ((j - hole) & mask)) {
                keys[hole] = keys[j]; vals[hole] = vals[j]; hole = j;
            }
        }
        size--;
        if (size == 0) {
            keys = null;
            vals = null;
        } else if (keys.length > floor && size <= keys.length / 8) resize(keys.length / 2);
        return old;
    }

    public void clear() {
        if (vals == null) return;
        if (keys.length > floor) {
            keys = new long[floor];
            vals = table.apply(floor);
            mask = floor - 1;
        } else java.util.Arrays.fill(vals, null);
        size = 0;
    }

    private void resize(int capacity) {
        long[] oldKeys = keys; V[] oldVals = vals;
        allocate(capacity);
        for (int i = 0; i < oldKeys.length; i++) {
            if (oldVals[i] == null) continue;
            int j = slot(oldKeys[i], mask);
            while (vals[j] != null) j = (j + 1) & mask;
            keys[j] = oldKeys[i]; vals[j] = oldVals[i];
        }
    }

    /** A live view for iteration; the map must not change during it. */
    public Iterable<V> values() {
        return () -> size == 0 ? java.util.Collections.emptyIterator() : new Iterator<>() {
            private int next = advance(0);
            private int advance(int from) { while (from < vals.length && vals[from] == null) from++; return from; }
            @Override public boolean hasNext() { return next < vals.length; }
            @Override public V next() {
                if (next >= vals.length) throw new NoSuchElementException();
                V v = vals[next]; next = advance(next + 1); return v;
            }
        };
    }

    /** A copy of the values, for loops that change the map. */
    public ArrayList<V> valuesSnapshot() {
        ArrayList<V> out = new ArrayList<>(size);
        for (V v : values()) out.add(v);
        return out;
    }
}
