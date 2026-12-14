package io.zmux;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.junit.jupiter.api.Test;

/** The server picks by its own order, matching each configured identifier as it is or as its draft-01 alias. */
@org.junit.jupiter.api.Timeout(60)
class AlpnSelectionTest {
    @Test void mixedOfferFollowsTheServersOrder() {
        var configured = List.of("a-02", "b-02");
        assertEquals("a-01", ZmuxConfig.selectAlpn(configured, List.of("b-02", "a-01")));
        assertEquals("a-02", ZmuxConfig.selectAlpn(configured, List.of("b-02", "a-01", "a-02")));
        assertNull(ZmuxConfig.selectAlpn(configured, List.of("c-02", "a-00")));
    }

    @Test void tlsListHandedToTheStackIsInTheSameOrder() {
        assertEquals(List.of("a-02", "a-01", "b-02", "b-01"), ZmuxConfig.serverAlpn(List.of("a-02", "b-02")));
        assertEquals(List.of("plain", "qmux-02", "qmux-01"), ZmuxConfig.serverAlpn(List.of("plain", "qmux-02")));
    }
}
