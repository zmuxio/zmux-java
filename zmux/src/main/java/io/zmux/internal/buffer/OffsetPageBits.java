package io.zmux.internal.buffer;

/** One bit per offset in an offset page. A page covers a fixed aligned range. */
public final class OffsetPageBits {
    public static final int SIZE = 4096;
    static final int MASK = SIZE - 1;
    public static final int BITMAP_BYTES = SIZE / Byte.SIZE;

    // A sparse range in any single word needs no array. Grow from the
    // lowest occupied word, so an offset near 4095 costs no more than 0.
    private long single;
    private long[] words;
    private int first;

    private int count;
    private final boolean fixed;

    public OffsetPageBits() { this(false); }

    private OffsetPageBits(boolean fixed) {
        this.fixed = fixed;
    }

    /** For prepaid history pages. No temporary old and new arrays during updates. */
    public static OffsetPageBits fixedPage() { return new OffsetPageBits(true); }

    public static long base(long offset) { return offset & ~((long) MASK); }

    public int count() { return count; }

    public int add(int from, int to) { return change(from, to, true, null); }

    public int remove(int from, int to) { return change(from, to, false, null); }

    public int addMissing(int from, int to, OffsetPageBits excluded) {
        return change(from, to, true, excluded);
    }

    private long wordAt(int word) {
        if (fixed && words == null) {
            int start = Math.max(word * Long.SIZE, first);
            int end = Math.min((word + 1) * Long.SIZE, first + count);
            return start < end ? mask(start, end) : 0;
        }
        int i = word - first;
        if (words == null) return i == 0 ? single : 0;
        return i >= 0 && i < words.length ? words[i] : 0;
    }

    private void span(int lo, int hi) {
        if (count == 0) {
            first = lo;
            if (lo == hi) return;
        }
        int base = Math.min(lo, first);
        int length = words == null ? 1 : words.length;
        int end = Math.max(first + length, hi + 1);
        if (base == first && end == first + length) return;
        long[] grown = new long[end - base];
        if (words == null) grown[first - base] = single;
        else System.arraycopy(words, 0, grown, first - base, length);
        words = grown;
        first = base;
    }

    private void trim() {
        if (count == 0) {
            words = null;
            single = 0;
        } else if (words != null) {
            int lo = 0, hi = words.length - 1;
            while (words[lo] == 0) lo++;
            while (words[hi] == 0) hi--;
            if (lo == hi) {
                single = words[lo];
                words = null;
            } else if (lo > 0 || hi + 1 < words.length) {
                words = java.util.Arrays.copyOfRange(words, lo, hi + 1);
            }
            first += lo;
        }
    }

    private int change(int from, int to, boolean present, OffsetPageBits excluded) {
        if (from >= to) return 0;
        // A selective ACK usually fills one contiguous range. Keep its byte
        // offset and count inline until a split or a masked update needs bits.
        if (fixed && words == null) {
            if (present && excluded == null && (count == 0 || (from <= first + count && to >= first))) {
                int old = count;
                int end = old == 0 ? to : Math.max(to, first + old);
                first = old == 0 ? from : Math.min(from, first);
                count = end - first;
                return count - old;
            }
            long[] page = new long[SIZE / Long.SIZE];
            for (int i = first / Long.SIZE; i * Long.SIZE < first + count; i++) page[i] = wordAt(i);
            words = page;
            first = 0;
        }
        if (present && !fixed) span(from / Long.SIZE, (to - 1) / Long.SIZE);
        int changed = 0;
        for (int i = from; i < to; ) {
            int word = i / Long.SIZE;
            int end = Math.min(to, (word + 1) * Long.SIZE);
            long mask = mask(i, end);
            if (excluded != null) mask &= ~excluded.wordAt(word);
            long value = wordAt(word);
            long next = present ? value | mask : value & ~mask;
            changed += Long.bitCount(value ^ next);
            if (next != value) {
                if (words == null) single = next;
                else words[word - first] = next;
            }
            i = end;
        }
        count += present ? changed : -changed;
        if (!fixed && (!present || excluded != null)) trim();
        return changed;
    }

    public int covered(int from, int to) {
        int present = 0;
        for (int i = from; i < to; ) {
            int word = i / Long.SIZE;
            int end = Math.min(to, (word + 1) * Long.SIZE);
            present += Long.bitCount(wordAt(word) & mask(i, end));
            i = end;
        }
        return present;
    }

    private static long mask(int from, int to) {
        return (-1L << (from % Long.SIZE)) & (-1L >>> ( -to & (Long.SIZE - 1)));
    }

    public int next(int from, boolean present) {
        if (from >= SIZE || (present && count == 0)) return SIZE;
        if (!present && count == 0) return from;
        int word = from / Long.SIZE;
        long candidates = (present ? wordAt(word) : ~wordAt(word)) & (-1L << (from % Long.SIZE));
        for (;;) {
            if (candidates != 0) return word * Long.SIZE + Long.numberOfTrailingZeros(candidates);
            if (++word == SIZE / Long.SIZE) return SIZE;
            candidates = present ? wordAt(word) : ~wordAt(word);
        }
    }
}
