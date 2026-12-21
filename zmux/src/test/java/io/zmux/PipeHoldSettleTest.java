package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The settling of a local hold ({@link ZmuxPipe#waitHeld()}) and the per-pipe RTT sample, on memory pipes. */
@Timeout(60)
class PipeHoldSettleTest {
    private static final Duration WAIT = Duration.ofSeconds(30);

    private static ZmuxPipe join(SessionTestSupport.Fixture f, PipeOptions options) throws Exception {
        var carrier = MemoryPipe.pair(Framing.BYTE_STREAM);
        f.listener.adapter().handle(carrier[1], JoinHint.inBand(TestAddr.peer("settle")));
        return f.client.addPipe(carrier[0], options);
    }

    @Test void aRunningHoldSettlesOnce() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var f = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).build())) {
            ZmuxPipe pipe = join(f, PipeOptions.defaults());
            assertThrows(PipeNotHeldException.class, () -> pipe.awaitHeld(WAIT));
            assertFalse(pipe.stats().orElseThrow().holdSettled());
            pipe.update(PipeUpdate.builder().hold(true).build());
            pipe.waitHeld().get(30, TimeUnit.SECONDS);
            assertTrue(pipe.stats().orElseThrow().holdSettled());
            pipe.awaitHeld(WAIT);
            boolean settled = false;
            for (int i = 0; i < 16 && !settled; i++) settled = f.client.nextEvent() instanceof SessionEvent.PipeHoldSettled;
            assertTrue(settled, "no PipeHoldSettled event");
            pipe.update(PipeUpdate.builder().clearHold().build());
            assertFalse(pipe.stats().orElseThrow().holdSettled());
            assertThrows(PipeNotHeldException.class, () -> pipe.awaitHeld(WAIT));
        }
    }

    @Test void aJoinHeldFromItsHelloSettlesOnConfirmation() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var f = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).build())) {
            ZmuxPipe pipe = join(f, PipeOptions.builder().hold(true).build());
            pipe.awaitHeld(WAIT);
            assertTrue(pipe.stats().orElseThrow().holdSettled());
        }
    }

    @Test void aHoldOfAGoneOrAnotherEndIsNotWaitedFor() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var f = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).build())) {
            ZmuxPipe pipe = join(f, PipeOptions.defaults());
            ZmuxPipe peer = f.server.pipes().stream().filter(p -> p.id().equals(pipe.id())).findFirst().orElseThrow();
            pipe.update(PipeUpdate.builder().hold(true).build());
            pipe.awaitHeld(WAIT);
            // The peer's end of the hold is the peer's: it does not settle anything here.
            assertThrows(PipeNotHeldException.class, () -> peer.awaitHeld(WAIT));
            pipe.update(PipeUpdate.builder().clearHold().build());
            pipe.close();
            pipe.awaitClosed(WAIT);
            assertThrows(PipeGoneException.class, () -> pipe.awaitHeld(WAIT));
        }
    }

    @Test void statsCarryTheMemberAndTheLatestRttSample() throws Exception {
        try (EventLoops loops = EventLoops.create(2);
             var f = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).build())) {
            ZmuxPipe pipe = join(f, PipeOptions.defaults());
            pipe.awaitAttached(WAIT);
            f.client.observation().ping(WAIT);
            var stats = pipe.stats().orElseThrow();
            assertTrue(stats.member().isPresent());
            assertEquals(stats.member().orElseThrow(), f.client.membership().capacity().members().stream()
                    .filter(m -> m.pipes().contains(pipe.id())).findFirst().orElseThrow().id());
            // The sample arrives with the first acknowledgement of the pipe's own traffic.
            long end = System.nanoTime() + WAIT.toNanos();
            while (stats.latestRtt() == null && System.nanoTime() < end) {
                f.client.observation().ping(WAIT);
                stats = pipe.stats().orElseThrow();
            }
            assertNotNull(stats.latestRtt());
            assertTrue(stats.latestRtt().compareTo(Duration.ZERO) > 0);
            assertNotNull(stats.sinceLastRtt());
            assertFalse(stats.sinceLastRtt().isNegative());
        }
    }
}
