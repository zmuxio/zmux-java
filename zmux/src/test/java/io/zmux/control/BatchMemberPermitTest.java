package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.SessionTestSupport;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A later member of a replacement batch reports the domain permit that refused it, and waits for that permit. */
@Timeout(60)
class BatchMemberPermitTest {
    @Test void laterMemberRefusedACleanupPermitReportsAndWaitsForIt() throws Exception {
        var domain = new ManualClock().domain();
        var limits = CapacityLimits.defaults().withSteadyAttachments(6).withJoinHeadroom(2);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 6)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                        .multipath(SessionTestSupport.paths(6).steadyAttachments(limits.steadyAttachments())
                                .joinHeadroom(limits.joinHeadroom()).localCarriers(limits.localCarriers())
                                .pendingPeerJoins(limits.pendingPeerJoins()).build()).build())) {
            // Armed for the batch: its first opener holds until released, so its member keeps its cleanup permit.
            var hold = new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>();
            var entered = new java.util.concurrent.CountDownLatch(1);
            var candidate = Candidate.builder("extra", CarrierKind.STREAMING, request -> {
                        var gate = hold.getAndSet(null);
                        if (gate != null) {
                            entered.countDown();
                            try { gate.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        }
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
            var quota = SessionTarget.Quota.builder("service").count(3).candidates(List.of("extra")).build();
            var group = new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, 2);
            var options = SessionController.Options.builder("batch-permit", List.of(candidate)).clockDomain(domain).build();
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group)).build(), ManageOptions.DEFAULT)) {
                var current = control.snapshot();
                while (current.blocked() != SessionControl.Blocking.NONE || !current.attempts().isEmpty()
                        || current.capacity().localAttachments() != 4) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                var old = new LinkedHashSet<MemberId>();
                current.capacity().members().stream().filter(member -> member.candidate().equals("extra"))
                        .forEach(member -> old.add(member.id()));
                // Every cleanup permit but one is held: the batch's first member takes it. While that member opens,
                // another owner queues for a cleanup permit; the one the first member returns is that owner's.
                int held = SessionController.Limits.DEFAULT.maximumCleanupAttachments() - 1;
                var lease = controller.new Owner().acquire(null, false, held, false, () -> 0, Long.MAX_VALUE).lease();
                assertNotNull(lease);
                var gate = new java.util.concurrent.CountDownLatch(1);
                hold.set(gate);
                var queued = controller.new Owner();
                try {
                    control.setTarget(SessionTarget.builder(2).groups(List.of(group)).replace(List.of(new SessionTarget.Replacement("move", old, 0, List.of()))).build());
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP,
                            queued.acquire(null, false, 1, false, () -> 0, Long.MAX_VALUE).blocked());
                    gate.countDown();
                    // The first member's start publishes its confirmation wait before the second member asks.
                    while (current.targetRevision() != 2 || current.blocked() == SessionControl.Blocking.NONE
                            || current.blocked() == SessionControl.Blocking.CONFIRMATION) {
                        current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                    }
                    assertEquals(SessionControl.Blocking.BLOCKED_CLEANUP, current.blocked());
                } finally {
                    gate.countDown();
                    lease.close();
                    queued.withdraw();
                }
                // The released permits wake the binding: the batch starts both members.
                while (current.blocked() != SessionControl.Blocking.STABILITY) {
                    current = control.awaitSnapshotChange(current).get(5, TimeUnit.SECONDS);
                }
                assertEquals(6, current.capacity().localAttachments());
            }
        }
    }
}
