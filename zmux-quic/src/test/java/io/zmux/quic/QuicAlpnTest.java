package io.zmux.quic;

import io.zmux.ZmuxConfig;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicAlpnTest {
    @Test
    void nextProtosIncludesDraftAliases() {
        assertEquals(List.of("qmux-02", "qmux-01"), ZmuxConfig.nextProtos(""));
        assertEquals(List.of("app-02", "app-01"), ZmuxConfig.nextProtos("app-02"));
        assertEquals(List.of("custom"), ZmuxConfig.nextProtos("custom"));
    }
}
