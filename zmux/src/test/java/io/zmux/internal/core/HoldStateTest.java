package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.FrameKind;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The activation hold's write predicate on the bootstrap pipe. */
@Timeout(30)
class HoldStateTest {
    /** A responder whose pipe 0 is held from its start, pumped with an initiator until quiet. */
    private static Session[] presented() throws Exception {
        Session client = HeldControlTest.session(CoreConfig.Role.INITIATOR);
        Session server = HeldControlTest.session(CoreConfig.Role.RESPONDER);
        server.holdActive(0, HoldState.PRESENTING);
        HeldControlTest.pump(client, server);
        assertTrue(server.pipes().paramsSent(0), "the parameters were presented");
        return new Session[] {client, server};
    }

    /** What one poll of the server's pipe 0 writes; empty when it writes nothing. */
    private static List<HeldControlTest.Sent> poll(Session server, Session client) throws Exception {
        Batch batch = new Batch();
        List<HeldControlTest.Sent> out = new ArrayList<>();
        while (server.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, 0)) {
            byte[] bytes = BatchFixture.flat(batch);
            server.writeDone(batch, null, 0);
            HeldControlTest.decode(bytes, out);
            ByteBuffer bb = ByteBuffer.wrap(bytes);
            client.receive(0, 0, new ReadBuf(bb, null), bb, 0, bytes.length, 0);
        }
        return out;
    }

    private static boolean closes(List<HeldControlTest.Sent> sent) {
        return sent.stream().anyMatch(f -> f.kind() == FrameKind.CONNECTION_CLOSE);
    }

    /** A close requested while the hook runs waits; the release writes it by the ordinary close path. */
    @Test void closeWhileActivatingWaitsForTheRelease() throws Exception {
        Session[] s = presented();
        Session client = s[0], server = s[1];
        server.holdActive(0, HoldState.ACTIVATING);
        server.close(0, new byte[0]);
        assertTrue(poll(server, client).isEmpty(), "a pipe whose hook runs wrote");
        assertEquals(SessionState.CLOSING, server.state(), "the close waits for the bootstrap pipe");
        server.holdActive(0, HoldState.NONE);
        assertTrue(closes(poll(server, client)), "the release did not write the pending close");
        assertNotNull(client.error());
        assertTrue(client.error().remote());
    }

    /** A failed hook ends the session locally: nothing is written, CONNECTION_CLOSE included. */
    @Test void failedActivationWritesNoClose() throws Exception {
        Session[] s = presented();
        Session client = s[0], server = s[1];
        server.holdActive(0, HoldState.ACTIVATING);
        server.close(0, new byte[0]); // pending while the hook ran
        server.bootstrapActivationFailed(new java.io.IOException("refused"));
        assertEquals(SessionState.CLOSED, server.state());
        assertTrue(poll(server, client).isEmpty(), "a failed pipe wrote");
        assertEquals(HoldState.FAILED, server.pipes().holdState(0));
        server.holdActive(0, HoldState.NONE);
        assertEquals(HoldState.FAILED, server.pipes().holdState(0), "Failed is terminal");
        assertNull(client.error(), "the peer saw a close");
    }

    /** Presenting: a session that ends before the hook writes its CONNECTION_CLOSE behind the parameters. */
    @Test void closeWhilePresentingFollowsTheParameters() throws Exception {
        Session[] s = presented();
        Session client = s[0], server = s[1];
        server.close(0, new byte[0]);
        assertTrue(closes(poll(server, client)), "Presenting holds the close");
    }

    /** Entering Activating is one core transition that fails once a close is pending: the hook is never called. */
    @Test void aPendingCloseKeepsThePipePresenting() throws Exception {
        Session[] s = presented();
        Session client = s[0], server = s[1];
        server.close(0, new byte[0]);
        assertFalse(server.enterActivating(0));
        assertEquals(HoldState.PRESENTING, server.pipes().holdState(0));
        assertTrue(closes(poll(server, client)));
        Session[] open = presented();
        assertTrue(open[1].enterActivating(0));
        assertEquals(HoldState.ACTIVATING, open[1].pipes().holdState(0));
        assertFalse(open[1].enterActivating(0), "only from Presenting");
    }

    /** A release after the session is Closed writes nothing. */
    @Test void aReleaseAfterClosedWritesNothing() throws Exception {
        Session[] s = presented();
        Session client = s[0], server = s[1];
        server.enterActivating(0);
        server.close(0, new byte[0]);
        server.finishClose();
        server.holdActive(0, HoldState.NONE);
        assertTrue(poll(server, client).isEmpty());
    }

    @Test void predicate() {
        for (HoldState.Kind r : HoldState.Kind.values()) {
            assertTrue(HoldState.NONE.mayWrite(r));
            assertFalse(HoldState.ACTIVATING.mayWrite(r));
            assertFalse(HoldState.FAILED.mayWrite(r));
        }
        assertTrue(HoldState.PRESENTING.mayWrite(HoldState.Kind.PARAMETERS));
        assertTrue(HoldState.PRESENTING.mayWrite(HoldState.Kind.CLOSE));
        assertFalse(HoldState.PRESENTING.mayWrite(HoldState.Kind.OTHER));
    }
}
