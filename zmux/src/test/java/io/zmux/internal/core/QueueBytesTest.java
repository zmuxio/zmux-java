package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** Q_p: the bytes of write calls in progress plus the carrier's unsent count. */
class QueueBytesTest {
    @Test void queueBytesCountTheWriteInProgressAndTheCarriersUnsentBytes() throws Exception {
        Session s = CounterSemanticsTest.established();
        Pipe p = s.pipes().get(0);
        PathMetrics m = s.mp().metrics;
        assertEquals(0, m.queueBytes(p));
        s.ping(Waiter.inert());
        Batch b = new Batch();
        assertTrue(s.pollTransmit(0, 0, b, Session.DEFAULT_BATCH, 0));
        assertEquals(b.bytes(), m.queueBytes(p), "a batch counts in full while its write call is in progress");
        s.unsentReported(0, 0, 1000);
        assertEquals(b.bytes() + 1000, m.queueBytes(p));
        s.writeDone(b, null, 0);
        assertEquals(1000, m.queueBytes(p), "after the call only the carrier's unsent bytes remain");
        s.unsentReported(0, 0, -1);
        assertEquals(0, m.queueBytes(p));
    }
}
