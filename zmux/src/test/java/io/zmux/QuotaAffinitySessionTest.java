package io.zmux;

import static io.zmux.SessionTestSupport.awaitCapacity;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Quota affinity through a managed session: real member confirmation, the controller loop, events and snapshot. */
@Timeout(60)
class QuotaAffinitySessionTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    private static SessionTarget target(long revision, int count) {
        var quota = SessionTarget.Quota.builder("q").count(count).candidates("x", "y").affinity(QuotaAffinity.neverReturn()).build();
        return new SessionTarget(revision, List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE)), List.of());
    }

    private static SessionEvent.QuotaCarrierChanged nextChange(ZmuxSession session) throws Exception {
        for (;;) {
            if (session.nextEvent(Duration.ofSeconds(30)) instanceof SessionEvent.QuotaCarrierChanged change) return change;
        }
    }

    private static long on(CapacitySnapshot capacity, String candidate) {
        return capacity.members().stream().filter(m -> m.candidate().equals(candidate) && m.covered() == Directions.BOTH && !m.draining()).count();
    }

    @Test void growthKeepsTheAnchorAndFailsOverWhenItCools() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            CarrierOpener opener = (setup, request) -> {
                var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                return new CarrierOpener.Opened(List.of(io[0]));
            };
            var x = new SessionController.Candidate("x", "x", CarrierKind.QUIC, "", 0, false, false, List.of(DUPLEX), opener);
            var y = new SessionController.Candidate("y", "y", CarrierKind.QUIC, "", 0, false, false, List.of(DUPLEX), opener);
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(x, y)).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45)));
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target(1, 2))) {
                var initial = nextChange(fixture.client);
                assertEquals(AffinityCause.INITIAL, initial.cause());
                assertEquals(Optional.of("x"), initial.to());
                awaitCapacity(fixture.client, capacity -> on(capacity, "x") == 2);

                var current = control.snapshot();
                while (current.anchors().isEmpty() || current.anchors().getFirst().anchor().isEmpty()) {
                    current = control.awaitSnapshotChange(current).get(30, TimeUnit.SECONDS);
                }
                assertEquals(Optional.of("x"), current.anchors().getFirst().anchor());

                // x cools; the next start fails over to y and the anchor moves when that member confirms.
                controller.cache.report("x", CarrierKind.QUIC, "", CarrierCache.Outcome.FAILED);
                control.setTarget(target(2, 3));
                var failover = nextChange(fixture.client);
                assertEquals(AffinityCause.FAILOVER, failover.cause());
                assertEquals(Optional.of("x"), failover.from());
                assertEquals(Optional.of("y"), failover.to());
                assertEquals(Optional.of(AffinityBlocker.COOLING), failover.blocker());
                assertEquals(1L, controller.affinitySwitches().get(AffinityCause.FAILOVER));
                assertNull(controller.affinitySwitches().get(AffinityCause.INITIAL));
                awaitCapacity(fixture.client, capacity -> on(capacity, "y") >= 1);
                control.release();
                control.done().get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test void growthWaitsBehindTheAnchorsAttemptAndChargesEachHeldStartOncePerAttempt() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var release = new java.util.concurrent.CountDownLatch(1);
            var xCalls = new java.util.concurrent.atomic.AtomicInteger();
            var yCalls = new java.util.concurrent.atomic.AtomicInteger();
            var entered = new java.util.concurrent.CompletableFuture<Void>();
            CarrierOpener x = (setup, request) -> {
                xCalls.incrementAndGet();
                entered.complete(null);
                // Only the first attempt blocks: it holds the key in flight while two more starts are due.
                try {
                    if (!release.await(30, TimeUnit.SECONDS)) throw new java.io.IOException("not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("interrupted");
                }
                var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                return new CarrierOpener.Opened(List.of(io[0]));
            };
            CarrierOpener y = (setup, request) -> {
                yCalls.incrementAndGet();
                throw new java.io.IOException("y must not start");
            };
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of( new SessionController.Candidate("x", "x", CarrierKind.QUIC, "", 0, false, false, List.of(DUPLEX), x), new SessionController.Candidate("y", "y", CarrierKind.QUIC, "", 0, false, false, List.of(DUPLEX), y))).withLimits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45)));
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target(1, 3))) {
                entered.get(30, TimeUnit.SECONDS);
                var current = control.snapshot();
                while (current.blocked() != SessionControl.Blocking.IN_FLIGHT) {
                    current = control.awaitSnapshotChange(current).get(30, TimeUnit.SECONDS);
                }
                assertEquals(1, current.attempts().size());
                assertEquals(1, xCalls.get());
                assertEquals(0, yCalls.get(), "a wait on the anchor never starts another candidate");
                // Two starts are held behind the one attempt in flight: one suppression each.
                assertEquals(2L, controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions()
                        .get(SessionControl.Blocking.IN_FLIGHT));
                release.countDown();
                awaitCapacity(fixture.client, capacity -> on(capacity, "x") == 3);
                assertEquals(0, yCalls.get());
                // The next attempt is a new opportunity: the one start still behind it counts again (once per
                        // (key, demand owner, opportunity); zmux-go TestAffinityWaitingStartsCountOncePerOpportunity).
                assertEquals(3L, controller.cache.retryMetrics("x", CarrierKind.QUIC, "").suppressions()
                        .get(SessionControl.Blocking.IN_FLIGHT), "held starts are charged once per attempt");
                control.release();
                control.done().get(30, TimeUnit.SECONDS);
            }
        }
    }
}
