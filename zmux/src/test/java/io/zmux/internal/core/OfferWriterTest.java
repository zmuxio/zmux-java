package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import org.junit.jupiter.api.Test;

/** The records a listener writes on a carrier without a session. */
class OfferWriterTest {
    private static final CarrierInfo INFO = new CarrierInfo(Framing.BYTES, false, true, false, true);

    private static CoreConfig config(boolean multipath) {
        var b = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).transportRole(CoreConfig.Role.RESPONDER);
        if (multipath) {
            b.local().present |= TransportParams.MULTIPATH;
            b.local().locator = new byte[16];
        }
        return b.build();
    }

    /** Everything that is due now, as the carrier gets it. */
    private static byte[] drain(OfferWriter w) {
        var b = new Batch();
        var out = new java.io.ByteArrayOutputStream();
        while (w.poll(b, 0)) {
            for (int i = 0; i < b.segmentCount(); i++) {
                var segment = b.segment(i).duplicate();
                while (segment.hasRemaining()) out.write(segment.get());
            }
            w.written(b, b.bytes(), null, 0);
        }
        return out.toByteArray();
    }

    @Test void theCloseFollowsTheParameters() {
        for (boolean multipath : new boolean[] {false, true}) {
            for (boolean written : new boolean[] {false, true}) {
                var cfg = config(multipath);
                var w = new OfferWriter(cfg, INFO, HandshakeReceipts.NONE, OfferReceipt.NONE, 0, 0);
                byte[] first = written ? drain(w) : new byte[0];
                assertEquals(written, w.submitted());
                w.close(false, TransportError.CONNECTION_REFUSED, "why");
                byte[] rest = drain(w);
                byte[] all = java.util.Arrays.copyOf(first, first.length + rest.length);
                System.arraycopy(rest, 0, all, first.length, rest.length);
                byte[] offered = OfferWriter.encode(cfg.local(), false);
                String shown = "multipath " + multipath + ", written before " + written;
                assertTrue(all.length > offered.length, shown);
                assertArrayEquals(offered, java.util.Arrays.copyOf(all, offered.length), shown);
                if (written) assertArrayEquals(offered, first, shown);
                assertEquals(0x1c, all[offered.length + 1], shown);
                assertTrue(w.closed(), shown);
                w.discard();
            }
        }
    }
}
