package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Whose moment a write opportunity is for a delivery window: the peer's while unsent data waits for stream or
 * connection credit, or for a stream identifier, and the application's otherwise. Driven through the real write path.
 */
class DeliveryCreditTest {
    private Session s;
    private Pipe p;

    /** An established session whose peer grants the stream credit, or a large one. */
    private void start(long streamCredit) throws Exception { start(streamCredit, 100); }

    private void start(long streamCredit, long streams) throws Exception {
        s = CounterSemanticsTest.establishedPair(c -> {
            c.local().maxStreamsBidi = streams;
            c.local().maxStreamDataBidiRemote = streamCredit;
            c.local().maxStreamDataBidiLocal = streamCredit;
        })[0];
        p = s.pipes().get(0);
    }

    /** The directions counted as awaiting credit, wherever they count. */
    private int held() {
        int n = s.pipes().creditHold.count();
        for (Pipe q : s.pipes().all()) n += q.out().creditHold.count();
        return n;
    }

    private static PathScheduler.Decision on(Pipe pipe) {
        var d = new PathScheduler.Decision();
        Poke.set(d, "p", pipe);
        return d;
    }

    private Stream stream(int n) throws Exception {
        var st = s.streams().openStream(true);
        write(st, n);
        return st;
    }

    private void write(Stream st, int n) throws Exception {
        assertEquals(n, s.sending().write(st, ByteBuffer.allocate(n), false));
    }

    /** Polls p until it has nothing to send, ending each write opportunity as the driver does. */
    private void drain() {
        var batch = new Batch();
        for (int i = 0; i < 100; i++) {
            if (!s.pollTransmit(p.id, 0, batch, Session.DEFAULT_BATCH, 0)) return;
            s.writeDone(batch, null, 0);
        }
        fail("the writer never went quiet");
    }

    /** Drains p and checks whose moment its last write opportunity was. */
    private void wantMoment(boolean credit) {
        drain();
        var ps = p.out().snd;
        assertEquals(credit, ps.creditBubble() == ps.so() && ps.so() != 0,
                "sent " + ps.so() + ", credit moment " + ps.creditBubble() + ", application moment " + ps.appBubble());
        if (!credit) assertEquals(ps.so(), ps.appBubble(), "no application moment");
    }

    /**
     * A write opportunity that ends with data waiting for stream or connection credit is the peer's, repeatedly; once
     * credit arrives and the data is out, it is the application's again.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWriteOpportunityEndingBehindCreditIsThePeers(boolean connection) throws Exception {
        start(connection ? 1 << 20 : 8 << 10);
        if (connection) s.conn.sendLimit(s.conn.sent() + (8 << 10));
        Stream st = stream(32 << 10);
        wantMoment(true);
        long app = p.out().snd.appBubble();
        for (int i = 0; i < 3; i++) {
            s.pipes().wakeWriters();
            wantMoment(true);
        }
        assertEquals(app, p.out().snd.appBubble(), "the application moment moved while data waited for credit");
        if (connection) s.conn.sendLimit(1 << 30);
        else s.send.onSendCredit(st, 1 << 20);
        s.pipes().wakeWriters();
        wantMoment(false);
    }

    /** The end of the stream that awaits credit ends its hold on the moment. */
    @Test
    void aStreamThatEndsNoLongerHoldsTheMoment() throws Exception {
        start(8 << 10);
        var st = stream(32 << 10);
        wantMoment(true);
        s.send.reset(st, 1);
        wantMoment(false);
    }

    /** Every end of a stream that awaits credit, and the credit itself, ends its hold at once, without a write. */
    @ParameterizedTest
    @ValueSource(strings = {"reset", "stopped", "credit", "closed"})
    void theHoldEndsWithItsReason(String end) throws Exception {
        start(8 << 10);
        var st = stream(32 << 10);
        drain();
        assertEquals(1, held());
        switch (end) {
            case "reset" -> s.send.reset(st, 1);
            case "stopped" -> s.send.onStopSending(st, 1);
            case "credit" -> s.send.onSendCredit(st, 1 << 20);
            default -> {
                s.close(1, new byte[0]);
                s.setNow(60 * Time.SECOND);
                s.handleTimeout(60 * Time.SECOND);
                assertEquals(SessionState.CLOSED, s.state());
            }
        }
        assertEquals(0, held());
    }

    /** An affinity direction awaiting credit counts on the pipe it is bound to, and on every pipe once it has none. */
    @Test
    void aBoundStreamCountsOnItsPipe() throws Exception {
        start(8 << 10);
        s.setPolicy(CoreConfig.Policy.AFFINITY);
        var st = stream(32 << 10);
        drain();
        var other = PipeTargetTest.appendOut(s, true, Attach.OUT_ACTIVE, Attach.IN_NONE);
        assertEquals(1, p.out().creditHold.count());
        assertEquals(0, other.out().creditHold.count() + s.pipes().creditHold.count());
        s.mp().scheduler.bindOnSend(on(other), st);
        assertEquals(0, p.out().creditHold.count());
        assertEquals(1, other.out().creditHold.count());
        s.setStreamPolicy(st, CoreConfig.Policy.SPREAD_RATE_WEIGHTED);
        assertEquals(0, other.out().creditHold.count());
        assertEquals(1, s.pipes().creditHold.count());
    }

    /** A stream that waits for an identifier holds until it gets one. */
    @Test
    void theStreamLimitHoldsUntilAnIdentifierIsGiven() throws Exception {
        start(1 << 20, 2);
        stream(100);
        drain();
        var st = s.streams().openStream(true);
        Poke.set(((Object[]) Poke.get(s.streams(), "loc"))[0], "limit", 1);
        write(st, 100);
        drain();
        assertFalse(st.idSet());
        assertEquals(1, held());
        wantMoment(true);
        assertTrue(s.streams().onMaxStreams(true, 2));
        s.pipes().wakeWriters();
        wantMoment(false);
        assertEquals(0, held());
    }

    /** A stream with no data waiting for an identifier is no credit hold. */
    @Test
    void anEmptyStreamHoldsNoCredit() throws Exception {
        start(1 << 20);
        stream(100);
        drain();
        s.streams().openStream(true);
        wantMoment(false);
    }
}
