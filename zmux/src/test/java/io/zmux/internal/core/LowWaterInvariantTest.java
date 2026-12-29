package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * A carrier with a low-water mark is
 * never paced and never backlog-bound, whatever else it reports; a carrier that only reports its unsent bytes is
 * bound by the core's gate, not paced.
 */
class LowWaterInvariantTest {
    private static final long MS = Time.MILLISECOND;

    private static Pacer pacer() {
        return new Pacer(CoreConfig.defaults(), 64 << 10, 25 * MS, new Pacer.Port() {
            @Override public void wakeAllWriters() {}
            @Override public void wakePipe(Pipe p) {}
        }, true);
    }

    private static Pipe pipe(boolean lowWater) {
        return new Pipe(1, null, new Pipe.OutDir(new CarrierInfo(Framing.BYTES, false, false, false, lowWater)), null, null);
    }

    @Test void aLowWaterCarrierIsNeverPacedOrBound() {
        long now = Time.SECOND;
        for (long unsent : new long[] {-1, 0, 1000, 1L << 30}) {
            for (boolean withPacer : new boolean[] {false, true}) {
                Pipe p = pipe(true);
                Pacer pacer = pacer();
                if (unsent >= 0) {
                    Poke.set(p.out().lanes.getFirst().tx, "unsent", unsent);
                    if (withPacer) pacer.backlogReported(p, now);
                    else Poke.set(p.out().pace, "backlog", true);
                }
                String what = "unsent " + unsent + (withPacer ? " with" : " without") + " the pacer";
                assertFalse(Pacer.paced(p), "paced: " + what);
                assertFalse(Pacer.backlogBound(p), "backlog-bound: " + what);
                assertFalse(Pacer.held(p), "held: " + what);
                if (withPacer) {
                    assertEquals(-1, pacer.room(p, now), "room: " + what);
                    assertEquals(unsent < 0 ? -1 : Pacer.lowWaterMark(p) / 2, pacer.turnRoom(p, now), what);
                }
            }
        }
    }

    @Test void aBacklogOnlyCarrierIsBoundByTheGateNotPaced() {
        long now = Time.SECOND;
        Pipe p = pipe(false);
        Pacer pacer = pacer();
        assertTrue(Pacer.paced(p));
        assertFalse(Pacer.backlogBound(p));
        Poke.set(p.out().lanes.getFirst().tx, "unsent", 0L);
        pacer.backlogReported(p, now);
        assertFalse(Pacer.paced(p));
        assertTrue(Pacer.backlogBound(p));
        assertEquals(Pacer.lowWaterMark(p), pacer.room(p, now), "the gate hands out the mark, not a limiter's room");
    }
}
