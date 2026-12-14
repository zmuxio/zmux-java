package io.zmux.internal.util;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * The absolute bulk {@link ByteBuffer} operations of JDK 13 and 16 (Android API 34 and 35), with their bounds
 * checks: neither buffer's position or limit moves. A heap buffer is copied with {@link System#arraycopy}, a direct
 * one through a duplicate.
 */
public final class Bufs {
    private Bufs() {}

    /** {@code buf.slice(index, length)}. */
    public static ByteBuffer slice(ByteBuffer buf, int index, int length) {
        Objects.checkFromIndexSize(index, length, buf.limit());
        ByteBuffer d = buf.duplicate();
        d.limit(index + length).position(index);
        return d.slice();
    }

    /** {@code src.get(index, dst)}. */
    public static void get(ByteBuffer src, int index, byte[] dst) {
        get(src, index, dst, 0, dst.length);
    }

    /** {@code src.get(index, dst, off, len)}. */
    public static void get(ByteBuffer src, int index, byte[] dst, int off, int len) {
        Objects.checkFromIndexSize(index, len, src.limit());
        Objects.checkFromIndexSize(off, len, dst.length);
        if (src.hasArray()) {
            System.arraycopy(src.array(), src.arrayOffset() + index, dst, off, len);
        } else {
            ByteBuffer d = src.duplicate();
            d.position(index);
            d.get(dst, off, len);
        }
    }

    /** {@code dst.put(index, src, off, len)}. */
    public static void put(ByteBuffer dst, int index, byte[] src, int off, int len) {
        Objects.checkFromIndexSize(index, len, dst.limit());
        Objects.checkFromIndexSize(off, len, src.length);
        if (dst.isReadOnly()) throw new java.nio.ReadOnlyBufferException();
        if (dst.hasArray()) {
            System.arraycopy(src, off, dst.array(), dst.arrayOffset() + index, len);
        } else {
            ByteBuffer d = dst.duplicate();
            d.position(index);
            d.put(src, off, len);
        }
    }

    /** {@code dst.put(index, src, off, len)}: len bytes of src from its index off. */
    public static void put(ByteBuffer dst, int index, ByteBuffer src, int off, int len) {
        Objects.checkFromIndexSize(index, len, dst.limit());
        Objects.checkFromIndexSize(off, len, src.limit());
        if (dst.isReadOnly()) throw new java.nio.ReadOnlyBufferException();
        if (dst.hasArray() && src.hasArray()) {
            System.arraycopy(src.array(), src.arrayOffset() + off, dst.array(), dst.arrayOffset() + index, len);
        } else {
            ByteBuffer d = dst.duplicate();
            d.position(index);
            ByteBuffer s = src.duplicate();
            s.limit(off + len).position(off);
            d.put(s);
        }
    }
}
