package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The eligible maximum follows the largest path in service. */
@Timeout(60)
class DatagramPipesTest {
    static final int CAP = PipeIo.MIN_RECORD;
    static final int SEAL = 16;

    @Test void aReplacedDatagramSourceNeedsAHigherGenerationOnAKnownPath() throws Exception {
        try (var pair = Pair.memory(ZmuxConfig.builder().enableDatagrams(true).build())) {
            var client = pair.client();
            var records = DatagramPathFeedback.Channel.RECORD;
            var pipe = client.pipe(PipeId.BOOTSTRAP.value());
            assertTrue(pipe.adapter().setDatagramSourceGeneration(records, 2));
            assertFalse(pipe.adapter().setDatagramSourceGeneration(records, 2));
            assertFalse(pipe.adapter().setDatagramSourceGeneration(records, 1));
            assertFalse(pipe.adapter().setDatagramSourceGeneration(records, 0));
            assertFalse(pipe.adapter().setDatagramSourceGeneration(DatagramPathFeedback.Channel.NATIVE, 1),
                    "the carrier has no datagram channel");
            assertTrue(pipe.adapter().setDatagramSourceGeneration(records, 3));
        }
    }

    @Test void aNarrowPipeDoesNotReduceTheLargestPath() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var cfg = MaxRecordTest.config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)); var b = Zmux.listener(ListenerConfig.of(cfg))) {
                var bootstrap = MemoryPipe.pair(Framing.MESSAGES);
                b.adapter().handle(bootstrap[1], JoinHint.inBand(TestAddr.peer("bootstrap")));
                try (var client = a.start(bootstrap[0], Role.CLIENT); var server = b.accept(Duration.ofSeconds(5))) {
                    int big = client.datagrams().maxDatagramPayload();
                    assertTrue(big > CAP, "the bootstrap pipe takes large records: " + big);
                    var pair = MemoryPipe.pair(Framing.MESSAGES);
                    b.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("joined")));
                    client.addPipe(pair[0].withCapabilities(caps -> caps.maxRecord(CAP + SEAL)), PipeOptions.defaults());
                    assertEquals(big, client.datagrams().datagramPath().pathPayload());
                    client.datagrams().trySendDatagram(ByteBuffer.allocate(big), DatagramSendOptions.INHERIT);
                    assertEquals(big, server.datagrams().receiveDatagram(Duration.ofSeconds(30)).length);
                    client.pipes().stream().filter(p -> p.rawId() == 0).findFirst().orElseThrow().abort();
                    int small = client.datagrams().datagramPath().pathPayload();
                    assertTrue(small > 0 && small <= CAP - 3, "only the capped pipe remains");
                    client.datagrams().trySendDatagram(ByteBuffer.allocate(small), DatagramSendOptions.INHERIT);
                    assertEquals(small, server.datagrams().receiveDatagram(Duration.ofSeconds(30)).length);
                    assertTrue(client.stats().datagramsDroppedSend() == 0, "nothing was dropped");
                }
            }
        }
    }
}
