package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.CoreConfig;
import org.junit.jupiter.api.Test;

@org.junit.jupiter.api.Timeout(60)
class SendBufferConfigTest {
    @Test void sendBufferIsTheUnsentLimit() {
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().sendBuffer(0));
        var config = ZmuxConfig.builder().sendBuffer(1L << 20).build();
        assertEquals(1L << 20, config.toCore(CoreConfig.Role.INITIATOR, CoreConfig.Role.INITIATOR).sendBuffer());
    }
}
