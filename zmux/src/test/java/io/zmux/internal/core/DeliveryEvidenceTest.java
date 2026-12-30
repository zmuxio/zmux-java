package io.zmux.internal.core;

import static io.zmux.internal.core.Time.MILLISECOND;
import static io.zmux.internal.core.Time.SECOND;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class DeliveryEvidenceTest {
    private static final long W = 8 << 20;
    private final DeliveryEvidence delivery = new DeliveryEvidence();
    private long now, off, current;

    private void window(long size, long rate, boolean blocked) {
        if (size != current) {
            current = size;
            delivery.data(now, ++off, 1, size);
        }
        if (blocked) delivery.outOfCredit(off);
        long n = (size + rate - 1) / rate * rate;
        now += n / rate;
        off += n;
        delivery.data(now, off, n, size);
    }

    private void grow(long from) {
        delivery.grew(from, 2 * from, true);
        delivery.sent(off, off + 2 * from, true);
        off += 2 * from + 1;
        current = 2 * from;
        delivery.data(now, off, 1, current);
    }

    @Test void trialOutcomeAndBothPauses() {
        window(W, 4, false);
        window(W, 4, true);
        assertFalse(delivery.ready(MILLISECOND));
        window(W, 4, true);
        assertTrue(delivery.ready(MILLISECOND));
        assertEquals(4e9, delivery.last());
        grow(W);
        window(2 * W, 6, true);
        assertEquals(2 * W, delivery.revert(0, 2 * W));
        assertTrue(delivery.ready(MILLISECOND));

        // Matching a recent peak after a dip cannot ratchet up the window.
        window(2 * W, 5, true);
        grow(2 * W);
        window(4 * W, 6, true);
        assertFalse(delivery.ready(MILLISECOND));
        assertEquals(4 * W, delivery.revert(0, 4 * W));
        assertEquals(3 * W, delivery.revert(W, 4 * W));
        assertEquals(2 * W, delivery.revert(2 * W, 3 * W));
        assertEquals(4 * W, delivery.revert(0, 4 * W));
        long resumeAt = now + 10 * SECOND;
        int windows = 0;
        while (now < resumeAt || windows < 64) {
            assertFalse(delivery.ready(MILLISECOND));
            window(2 * W, 5, true);
            windows++;
        }
        assertTrue(delivery.ready(MILLISECOND));

        grow(2 * W);
        window(4 * W, 5, true);
        assertEquals(4 * W, delivery.revert(0, 4 * W));
        assertEquals(3 * W, delivery.revert(W, 4 * W));
        assertEquals(2 * W, delivery.revert(2 * W, 3 * W));
        now += SECOND;
        for (int i = 0; i < 16; i++) {
            assertFalse(delivery.ready(MILLISECOND));
            window(2 * W, 1, true);
        }
        assertTrue(delivery.ready(MILLISECOND));
        assertFalse(delivery.ready(SECOND));
        grow(2 * W);
        window(4 * W, 2, true);
        assertEquals(4 * W, delivery.revert(0, 4 * W));
        grow(4 * W);
        delivery.reset();
        assertEquals(8 * W, delivery.revert(0, 8 * W));
        assertEquals(4 * W, delivery.revert(4 * W, 8 * W));
        assertEquals(0, delivery.last());
    }

    @Test void slowReaderCannotCountTheBurstAsAGain() {
        long w = 1 << 20;
        delivery.data(0, 1, 1, w);
        for (int i = 1; i <= 2; i++) {
            delivery.outOfCredit(i * w);
            delivery.data(i * 100L * MILLISECOND, i * w + 1, w, w);
        }
        delivery.grew(w, 2 * w, true);
        delivery.sent(2 * w, 4 * w, false);
        delivery.data(200 * MILLISECOND + Time.MICROSECOND, 4 * w, 2 * w - 1, 2 * w);
        delivery.data(300 * MILLISECOND, 4 * w + 1, 1, 2 * w);
        delivery.data(500 * MILLISECOND, 6 * w + 1, 2 * w, 2 * w);
        assertEquals(2 * w, delivery.revert(0, 2 * w));
        assertEquals(w, delivery.revert(w, 2 * w));
    }

    @Test void strictReadinessAndInclusiveGain() {
        window(17_000, 8, true);
        window(17_000, 8, true);
        assertFalse(delivery.ready(2000));
        assertTrue(delivery.ready(1999));
        window(17_000, 4, true);
        assertFalse(delivery.ready(1));
        grow(17_000);
        grow(34_000); // An extended trial still requires at most one eighth.
        window(68_000, 9, true);
        assertEquals(68_000, delivery.revert(0, 68_000));
        assertTrue(delivery.ready(1));
    }
}
