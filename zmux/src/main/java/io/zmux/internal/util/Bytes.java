package io.zmux.internal.util;

import java.io.ByteArrayOutputStream;

/** Byte-array helpers of JDK 9 and 11 that Android has only from API 33. */
public final class Bytes {
    private Bytes() {}

    /** {@code out.writeBytes(b)}. */
    public static void write(ByteArrayOutputStream out, byte[] b) {
        out.write(b, 0, b.length);
    }

    /** {@code Arrays.compareUnsigned(a, b)}: lexicographic over unsigned bytes, a proper prefix first. */
    public static int compareUnsigned(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int c = Integer.compare(a[i] & 0xff, b[i] & 0xff);
            if (c != 0) return c;
        }
        return a.length - b.length;
    }
}
