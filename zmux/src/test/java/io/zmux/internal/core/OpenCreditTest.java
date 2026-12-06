package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The peer's stream limit counts identifiers ever opened: a local stream discarded before the peer raises the
 * limit frees no credit, and a stream is never pinned beyond the limit.
 */
class OpenCreditTest {
    private static void limit(Session s, long v) {
        Object[] loc = (Object[]) Poke.get(s.streams, "loc");
        Poke.set(loc[0], "limit", v);
    }

    @Test void creditCountsIdentifiersEverOpened() throws Exception {
        Session s = new Session(CoreConfig.defaults(), 0);
        Poke.set(s, "peerSeen", true); Poke.set(s, "paramsWritten", true); Poke.set(s, "state", SessionState.ACTIVE);
        limit(s, 2);
        List<Stream> open = new ArrayList<>();
        for (int i = 0; i < 2; i++) open.add(s.streams.openStream(true));
        assertEquals(CoreException.Reason.STREAM_LIMIT, assertThrows(CoreException.class, () -> s.streams.openStream(true)).reason());
        for (Stream st : open) s.streams.pinId(st);
        assertEquals(0, s.streams.reserved(0));
        for (Stream st : open) {
            Poke.set(st.snd, "state", Stream.SEND_DATA_RECVD);
            Poke.set(st.rcv, "state", Stream.RECV_DATA_READ);
            Poke.set(st.tab, "releasedSend", true); Poke.set(st.tab, "releasedRecv", true);
            s.streams.maybeDiscard(st);
            assertTrue((boolean) Poke.get(st.tab, "discarded"));
        }
        assertEquals(CoreException.Reason.STREAM_LIMIT, assertThrows(CoreException.class, () -> s.streams.openStream(true)).reason());
        limit(s, 3);
        Stream st = s.streams.openStream(true);
        assertEquals(2, s.streams.pinId(st) >> 2);
    }
}
