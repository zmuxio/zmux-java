package io.zmux.testutil;

import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;

/** Reads encoded test output. */
public final class Wire {
    private Wire() { }

    /** Takes one varint from b. */
    public static long varint(ByteBuffer b) {
        long value = VarInt.get(b, b.position(), b.limit());
        b.position(b.position() + VarInt.lengthOf(b.get(b.position())));
        return value;
    }
}
