package io.zmux;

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
        var domain = SessionControllerTest.domain(new SpliceHooksTest.ManualClock());
        var limits = CapacityLimits.defaults().withSteadyAttachments(6).withJoinHeadroom(2);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 6).clockDomain(domain)
                        .sessionPolicy(SessionPolicy.defaults().withLimits(limits)).build())) {
            // Armed for the batch: its first opener holds until released, so its member keeps its cleanup permit.
            var hold = new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>();
            var entered = new java.util.concurrent.CountDownLatch(1);
            var candidate = new SessionController.Candidate("extra", "extra", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())), (setup, request) -> {
                        var gate = hold.getAndSet(null);
                        if (gate != null) {
                            entered.countDown();
                            try { gate.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        }
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    });
            var quota = SessionTarget.Quota.builder("service").count(3).candidates("extra").build();
            var group = new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, 2);
            var options = SessionController.Options.of("batch-permit", List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options);
                 var control = controller.manage(fixture.client, new SessionTarget(1, List.of(group), List.of()))) {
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
                    control.setTarget(new SessionTarget(2, List.of(group),
                            List.of(new SessionTarget.Replacement("move", old, 0, List.of()))));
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
