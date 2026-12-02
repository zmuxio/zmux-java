package io.zmux.internal.join;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.PipeStatus;
import io.zmux.seal.SecureCarrierException;
import java.io.ByteArrayOutputStream;
import org.junit.jupiter.api.Test;

/** V-H5..V-H7. Construct the authenticated plaintext of a Hello independently of its encoder. */
class HeldHelloTest {
    private static byte[] hello(int status, byte[] firstBatch) {
        ByteArrayOutputStream fields = new ByteArrayOutputStream();
        Tlv.putItem(fields, 5, new byte[] {1, 2, 0, 0, (byte) status});
        if (firstBatch != null) Tlv.putItem(fields, 6, firstBatch);
        Tlv.putItem(fields, 9, new KeyShare(Group.X25519, new byte[32]).encode());
        return fields.toByteArray();
    }

    @Test void statusTwoIsAtTheSameOffsetAndAllowsAnEmptyFramesItem() throws Exception {
        byte[] encoded = hello(2, null);
        var parsed = Schedule.parseHello(encoded, null, true);
        assertEquals(PipeStatus.HELD, parsed.payload().pipe().status());
        assertArrayEquals(encoded, Schedule.encodeHello(parsed.payload(), parsed.share()));
        assertEquals(PipeStatus.HELD, Schedule.parseHello(hello(2, new byte[0]), null, true).payload().pipe().status());
    }

    @Test void anUnnegotiatedHeldStatusOrAnUnknownStatusIsBadField() {
        assertEquals(SecureCarrierException.Kind.BAD_FIELD,
                assertThrows(SecureCarrierException.class, () -> Schedule.parseHello(hello(2, null), null, false)).kind());
        assertEquals(SecureCarrierException.Kind.BAD_FIELD,
                assertThrows(SecureCarrierException.class, () -> Schedule.parseHello(hello(3, null), null, true)).kind());
    }

    @Test void aHeldPipeWithAnyFirstBatchByteIsBadField() {
        assertEquals(SecureCarrierException.Kind.BAD_FIELD,
                assertThrows(SecureCarrierException.class, () -> Schedule.parseHello(hello(2, new byte[] {0}), null, true)).kind());
    }
}
