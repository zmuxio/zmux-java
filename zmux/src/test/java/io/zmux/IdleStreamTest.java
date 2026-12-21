package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
final class IdleStreamTest {
    @Test void firstLinkCanCarryDataOrJustTheEndInEitherDirection() throws Exception {
        var clock = new ManualClock();
        try (var loops = EventLoops.create(2);
             var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().clockDomain(clock.domain()).eventLoops(loops).build()).build())) {
            try (var unused = pair.client().openBi(Preamble.EMPTY)) {
                assertTrue(unused.readTimeout().isEmpty());
            }
            for (int n : new int[] {0, 1, 32769}) {
                try (var sender = pair.client().openBi(Preamble.EMPTY)) {
                    sender.setReadTimeout(Duration.ofSeconds(1));
                    sender.setWriteTimeout(Duration.ofSeconds(2));
                    assertEquals(Duration.ofSeconds(1), sender.readTimeout().orElseThrow());
                    assertEquals(Duration.ofSeconds(2), sender.writeTimeout().orElseThrow());
                    if (n > 0) sender.write(new byte[n]);
                    sender.finish();
                    try (var receiver = pair.server().acceptBi()) {
                        assertTrue(receiver.readTimeout().isEmpty());
                        assertTrue(receiver.writeTimeout().isEmpty());
                        var dst = ByteBuffer.allocate(n + 1);
                        readToEnd(pair, clock, receiver, dst);
                        assertEquals(n, dst.position());
                        receiver.finish();
                        readToEnd(pair, clock, sender, ByteBuffer.allocate(1));
                    }
                }
            }
        }
    }

    // A bulk write can need a pacing wake or a delayed ACK before FIN.
    // Do not park the only thread driving the manual clock in a blocking read.
    private static void readToEnd(Pair pair, ManualClock clock, ZmuxStream stream, ByteBuffer dst) throws Exception {
        long start = clock.now();
        while (true) {
            int n = stream.tryRead(dst);
            if (n == -1) return;
            assertTrue(dst.hasRemaining(), "unexpected extra payload");
            if (n > 0) continue;
            assertTrue(clock.now() - start < Duration.ofSeconds(1).toNanos(),
                    () -> "no FIN after " + dst.position() + " bytes on " + clock);
            clock.advanceInSteps(Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), () -> {
                pair.client().run(op -> null);
                pair.server().run(op -> null);
            });
        }
    }
}
