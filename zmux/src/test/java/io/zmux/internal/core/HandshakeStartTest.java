package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** A session made during a secure handshake is bounded by the setup of its carrier. */
class HandshakeStartTest {
    @Test void theHandshakeTimeoutStartsAtTheCommitPoint() {
        long timeout = 10 * Time.SECOND;
        var cfg = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).transportRole(CoreConfig.Role.RESPONDER)
                .handshakeTimeout(timeout);
        Session s = new Session(cfg.build(), 0);
        long commit = 8 * Time.SECOND; // the secure handshake and Commit took this long
        s.handshakeEndsAt(commit + timeout);
        s.handleTimeout(timeout);
        assertNull(s.error(), "charged for the time before the commit point");
        s.handleTimeout(commit + timeout);
        assertEquals(SessionError.Kind.HANDSHAKE_TIMEOUT, s.error().kind());
    }
}
