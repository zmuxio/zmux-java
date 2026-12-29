package io.zmux;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeWriter;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The listener's parameters carry the Session Locator before it reads the carrier's first record
 * (SPEC.md Section 6.1, after rule 4): the client is established at once and may join on another
 * carrier before the listener registered its session. Such a Join waits for the confirmation (the
 * first record accepted) within its handshake timeout, and is refused at once when the
 * presentation is dropped.
 */
@Timeout(60)
class PendingLocatorTest {
    private static final Duration PENDING_JOIN = Duration.ofSeconds(5);

    /** The client's writes on its bootstrap carrier, held from the listener until release: each completes at once. */
    private static final class Held implements PipeWriter {
        private final PipeWriter to;
        private final List<byte[]> held = new ArrayList<>();
        private boolean released;

        Held(PipeWriter to) { this.to = to; }

        @Override public synchronized void write(OutboundBatch batch, Completion done) {
            if (released) { to.write(batch, done); return; }
            byte[] b = new byte[batch.bytes()];
            ByteBuffer at = ByteBuffer.wrap(b);
            for (int i = 0; i < batch.segmentCount(); i++) at.put(batch.segment(i).duplicate());
            held.add(b);
            done.completed();
        }

        synchronized void release() {
            released = true;
            for (byte[] b : held) to.write(OutboundBatch.of(ByteBuffer.wrap(b)), new Completion() {
                @Override public void completed() {}
                @Override public void failed(Throwable cause) {}
            });
            held.clear();
        }

        @Override public void close() { to.close(); }
        @Override public void abort(Throwable cause) { to.abort(cause); }
    }

    private interface Scenario {
        void run(ZmuxListener l, EventLoops loops, ManualClock clock, Held held, java.util.concurrent.Future<ZmuxPipe> join) throws Exception;
    }

    private static void run(Scenario scenario) throws Exception {
        try (EventLoops loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var clock = new ManualClock();
            var cfg = SessionTestSupport.configBuilder(loops, 4).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().pendingJoinTimeout(PENDING_JOIN).firstRecordTimeout(Duration.ofMinutes(10)).build()).build();
            try (var l = Zmux.listener(lc)) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                var held = new Held(boot[0].writer());
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("client")));
                // The client is established on the listener's early parameters: its own are held.
                try (var client = Zmux.start(boot[0].withHalves(boot[0].reader(), held), Role.CLIENT, cfg)) {
                    var second = MemoryPipe.pair(Framing.BYTE_STREAM);
                    l.adapter().handle(second[1], JoinHint.inBand(TestAddr.peer("client")));
                    var join = workers.submit(() -> client.addPipe(second[0], PipeOptions.defaults()));
                    SessionTestSupport.await(loops, () -> l.hub.joinsAwaitingLocator() == 1);
                    scenario.run(l, loops, clock, held, join);
                    client.abort(0, "");
                }
            }
        }
    }

    @Test void aJoinBeforeTheConfirmationWaitsAndSucceeds() throws Exception {
        run((l, loops, clock, held, join) -> {
            held.release();
            ZmuxPipe pipe = join.get(10, TimeUnit.SECONDS);
            pipe.awaitAttached(Duration.ofSeconds(10));
            try (var s = l.accept(Duration.ofSeconds(10))) {
                SessionTestSupport.await(loops, () -> s.pipes().size() == 2);
                s.abort(0, "");
            }
        });
    }

    @Test void aJoinWhosePresentationIsDroppedIsRefusedAtOnce() throws Exception {
        run((l, loops, clock, held, join) -> {
            // The carrier that presented the session ends before its first record: no session.
            held.close();
            var failed = assertThrows(ExecutionException.class, () -> join.get(PENDING_JOIN.toSeconds() - 1, TimeUnit.SECONDS));
            assertInstanceOf(java.io.IOException.class, failed.getCause());
            assertEquals(0, l.hub.joinsAwaitingLocator());
        });
    }

    @Test void aJoinForASessionNeverConfirmedFailsAtThePendingJoinTimeout() throws Exception {
        run((l, loops, clock, held, join) -> {
            clock.advance(PENDING_JOIN.minusNanos(1));
            SessionTestSupport.await(loops, () -> true);
            assertEquals(1, l.hub.joinsAwaitingLocator(), "before the timeout");
            clock.advance(Duration.ofNanos(1));
            var failed = assertThrows(ExecutionException.class, () -> join.get(10, TimeUnit.SECONDS));
            assertTrue(failed.getCause() instanceof java.io.IOException, String.valueOf(failed.getCause()));
            assertEquals(0, l.hub.joinsAwaitingLocator());
        });
    }
}
