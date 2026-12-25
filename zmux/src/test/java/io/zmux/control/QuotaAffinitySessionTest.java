package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.SessionEvent;
import io.zmux.SessionPolicy;
import io.zmux.SessionTestSupport;
import io.zmux.ZmuxSession;

import static io.zmux.SessionTestSupport.awaitCapacity;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Quota affinity through a managed session: real member confirmation, the controller loop, events and snapshot. */
@Timeout(60)
class QuotaAffinitySessionTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    private static SessionTarget target(long revision, int count) {
        var quota = SessionTarget.Quota.builder("q").count(count).candidates(List.of("x", "y")).affinity(QuotaAffinity.neverReturn()).build();
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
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
            CarrierOpener opener = request -> {
                var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                return new CarrierOpener.Opened(List.of(io[0]));
            };
            var x = Candidate.builder("x", CarrierKind.QUIC, opener).canStart(false).layout(List.of(DUPLEX)).build();
            var y = Candidate.builder("y", CarrierKind.QUIC, opener).canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(x, y)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45))).build();
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target(1, 2), ManageOptions.DEFAULT)) {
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
            CarrierOpener x = request -> {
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
            CarrierOpener y = request -> {
                yCalls.incrementAndGet();
                throw new java.io.IOException("y must not start");
            };
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of( Candidate.builder("x", CarrierKind.QUIC, x).canStart(false).layout(List.of(DUPLEX)).build(), Candidate.builder("y", CarrierKind.QUIC, y).canStart(false).layout(List.of(DUPLEX)).build())).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45))).build();
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target(1, 3), ManageOptions.DEFAULT)) {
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

    /**
     * A failover or a return whose member finds no join room starts nothing and leaves the anchor as it was; with room
     * the same move runs, and the anchor follows its confirmed member with that move's cause. Neither end probes an
     * idle pipe, so a return depends on the evidence it asks for.
     */
    @ParameterizedTest @EnumSource(value = AffinityCause.class, names = {"FAILOVER", "RETURN"})
    void aMoveWaitsForJoinRoomWithoutTouchingTheAnchor(AffinityCause cause) throws Exception {
        boolean failover = cause == AffinityCause.FAILOVER;
        try (var loops = EventLoops.create(2)) {
            var roomy = SessionPolicy.defaults().withStabilityHold(Duration.ZERO)
                    .withLimits(CapacityLimits.defaults().withSteadyAttachments(4).withJoinHeadroom(4));
            var io = MemoryPipe.pair(Framing.BYTE_STREAM);
            try (var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).steadyAttachments(4).joinHeadroom(4).stabilityHold(Duration.ZERO).build()).scheduling(MemberClaimTest.QUIET).build(),
                    SessionTestSupport.configBuilder(loops, 8).scheduling(MemberClaimTest.QUIET).build(), new PipeIo[] {io[0].withCarrier(CarrierKind.QUIC), io[1]})) {
                fixture.client.membership().setSessionPolicy(roomy.withRevision(1)
                        .withLimits(CapacityLimits.defaults().withSteadyAttachments(2).withJoinHeadroom(0)));
                var opened = new java.util.concurrent.atomic.AtomicInteger();
                CarrierOpener opener = request -> {
                    opened.incrementAndGet();
                    var carriers = new java.util.ArrayList<PipeIo>();
                    for (int i = 0; i < 3; i++) {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        carriers.add(pair[0]);
                    }
                    return new CarrierOpener.Opened(carriers);
                };
                var wide = Candidate.builder("wide", CarrierKind.QUIC, opener).tier(failover ? 1 : 0).canStart(false).layout(List.of(DUPLEX, DUPLEX, DUPLEX)).build();
                var member = Candidate.builder("member", CarrierKind.QUIC, request -> { throw new AssertionError("the anchor is not started"); }).tier(failover ? 0 : 1).canStart(false).layout(List.of(DUPLEX)).build();
                var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(wide, member)).build();
                try (var controller = new SessionController(options);
                     var control = controller.manage(fixture.client, target(1, 1, "member"), ManageOptions.builder().claim(new MemberClaim("member", List.of(PipeId.BOOTSTRAP))).build())) {
                    SessionTestSupport.observe(control, view -> anchor(view).equals(Optional.of("member")));
                    assertEquals(Optional.of("member"), nextChange(fixture.client).to());
                    if (failover) controller.cache.report("member", CarrierKind.QUIC, "", CarrierCache.Outcome.FAILED);
                    control.setTarget(target(2, failover ? 2 : 1, "wide", "member"));
                    var blocked = SessionTestSupport.observe(control, view -> view.targetRevision() == 2
                            && view.blocked() == (failover ? SessionControl.Blocking.BLOCKED_CAPACITY : SessionControl.Blocking.NO_JOIN_CAPACITY));
                    assertEquals(Optional.of("member"), anchor(blocked));
                    assertEquals(0, opened.get());

                    fixture.client.membership().setSessionPolicy(roomy.withRevision(2));
                    var moved = nextChange(fixture.client);
                    assertEquals(cause, moved.cause());
                    assertEquals(Optional.of("member"), moved.from());
                    assertEquals(Optional.of("wide"), moved.to());
                    assertEquals(failover ? Optional.of(AffinityBlocker.COOLING) : Optional.empty(), moved.blocker());
                    assertEquals(1, opened.get());
                    assertEquals(1L, controller.affinitySwitches().get(cause));
                    control.release();
                    control.done().get(30, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static Optional<String> anchor(SessionControl.Snapshot view) {
        return view.anchors().isEmpty() ? Optional.empty() : view.anchors().getFirst().anchor();
    }

    private static SessionTarget target(long revision, int count, String... candidates) {
        var quota = SessionTarget.Quota.builder("q").count(count).candidates(List.of(candidates)).affinity(QuotaAffinity.defaults()).build();
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
    }
}
