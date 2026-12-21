package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.util.EnumSet;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Local update, peer observation and tracer delivery through the public API on memory pipes. */
@Timeout(30)
class PipeHoldApiTest {
    @Test void updatesPublishEachHolderAndOnlyTheHolderCanRelease() throws Exception {
        var changes = new LinkedBlockingQueue<SessionEvent.PipeHold>();
        try (EventLoops loops = EventLoops.create(2)) {
            var tracer = new Tracer() {
                @Override public void onPipeHold(SessionId session, SessionEvent.PipeHold change) {
                    changes.add(change);
                }
            };
            var cfg = SessionTestSupport.configBuilder(loops, 3).hooks(Hooks.builder().tracer(tracer).build()).build();
            try (var f = new SessionTestSupport.Fixture(cfg)) {
                var carrier = MemoryPipe.pair(Framing.BYTE_STREAM);
                f.listener.adapter().handle(carrier[1], JoinHint.inBand(TestAddr.peer("hold")));
                ZmuxPipe pipe = f.client.addPipe(carrier[0], PipeOptions.defaults());
                ZmuxPipe peer = f.server.pipes().stream().filter(p -> p.id().equals(pipe.id())).findFirst().orElseThrow();
                pipe.update(PipeUpdate.builder().hold(true).build());
                assertTrue(pipe.held());
                assertTrue(pipe.options().hold());
                assertEquals(EnumSet.of(HoldSource.PEER), nextHold(f.server).heldBy());
                assertTrue(peer.held());
                peer.update(PipeUpdate.builder().clearHold().build());
                assertTrue(peer.held());
                var snapshot = peer.stats().orElseThrow();
                snapshot.heldBy().clear();
                assertEquals(EnumSet.of(HoldSource.PEER), snapshot.heldBy());

                pipe.update(PipeUpdate.builder().clearHold().build());
                assertFalse(pipe.held());
                assertFalse(pipe.options().hold());
                assertFalse(nextHold(f.server).held());
                assertFalse(peer.held());
                for (int i = 0; i < 4; i++) assertEquals(pipe.id(), changes.take().pipe());
            }
        }
    }

    private static SessionEvent.PipeHold nextHold(ZmuxSession s) throws Exception {
        for (;;) {
            if (s.nextEvent() instanceof SessionEvent.PipeHold change) return change;
        }
    }

    @Test void unnegotiatedSetAndClearRejectTheWholeUpdate() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var f = new SessionTestSupport.Fixture(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())) {
            ZmuxPipe p = f.client.pipes().getFirst();
            for (var update : new PipeUpdate[]{PipeUpdate.builder().hold(true).sendPriority(9).noQualityBand().build(),
                    PipeUpdate.builder().clearHold().build()}) {
                assertThrows(NotNegotiatedException.class, () -> p.update(update));
                assertFalse(p.held());
                assertEquals(0, p.stats().orElseThrow().requestSeq());
                assertTrue(p.options().sendPriority().isEmpty());
                assertFalse(p.options().qualityBandOff());
            }
            // A prepared carrier cannot bypass Hold negotiation.
            var pair = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
            assertThrows(NotNegotiatedException.class, () -> f.client.addPipe(pair[0], PipeOptions.builder().hold(true).build()));
        }
    }
}
