package io.zmux.helper;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

class SpliceProgressTapTest {
    /**
     * Calling context (contract): a full backlog pauses the direction and never drops, reorders or
     * coalesces; the final is delivered after every earlier call; delivery resumes the splice once.
     */
    @Test void aFullBacklogPausesTheDirectionWithoutDroppingAnything() {
        var queued = new java.util.ArrayDeque<Runnable>();
        var resumed = new AtomicInteger();
        var seen = new ArrayList<SpliceProgress>();
        var tap = new SpliceProgressTap(SpliceUnit.Direction.B_TO_A, seen::add, queued::add, resumed::incrementAndGet);
        for (int i = 0; i < SpliceProgressTap.BACKLOG - 1; i++) tap.bytes(1);
        assertFalse(tap.backlogged());
        tap.bytes(1);
        assertTrue(tap.backlogged(), "the direction pauses at a full backlog");
        tap.datagram(5); // completions already under way still count and queue
        tap.finish();
        assertFalse(tap.delivered().isDone(), "not before every earlier call returned");
        while (!queued.isEmpty()) queued.poll().run();
        assertTrue(tap.delivered().isDone());
        assertFalse(tap.backlogged());
        assertEquals(1, resumed.get(), "the paused direction is woken once");
        assertEquals(SpliceProgressTap.BACKLOG + 2, seen.size(), "nothing dropped or coalesced");
        for (int i = 0; i < SpliceProgressTap.BACKLOG; i++) assertEquals(i + 1, seen.get(i).bytes(), "in issue order");
        assertEquals(new SpliceProgress(SpliceUnit.Direction.B_TO_A, SpliceProgressTap.BACKLOG, 5, true), seen.getLast());
    }

    @Test void lateCompletionsLeaveFinalCountsAndNotificationIntact() {
        var seen = new java.util.ArrayList<SpliceProgress>();
        var tap = new SpliceProgressTap(SpliceUnit.Direction.A_TO_B, seen::add, Runnable::run, () -> {});
        tap.bytes(3);
        tap.datagram(5);
        tap.finish();
        tap.bytes(1);
        tap.datagram(2);
        tap.finish();
        assertTrue(tap.delivered().isDone());
        assertEquals(3, tap.bytes());
        assertEquals(5, tap.datagramBytes());
        assertEquals(3, seen.size());
        assertEquals(new SpliceProgress(SpliceUnit.Direction.A_TO_B, 3, 5, true), seen.getLast());
    }

}
