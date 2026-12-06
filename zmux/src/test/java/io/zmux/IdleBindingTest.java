package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** A binding blocked with nothing changing passes no further: it does not republish while it waits. */
@Timeout(60)
class IdleBindingTest {
    enum Block { UNAUTHORIZED, BLOCKED_CLEANUP }

    @ParameterizedTest @EnumSource(Block.class)
    void aBlockedBindingWaitsWithoutRepeatingItsPass(Block block) throws Exception {
        String key = "route";
        var limits = CapacityLimits.defaults().withSteadyAttachments(4);
        var policy = SessionPolicy.defaults().withRevision(1).withLimits(limits)
                .withTopology(Map.of(key, block == Block.UNAUTHORIZED ? Directions.NONE : Directions.BOTH));
        var candidate = new SessionController.Candidate(key, key, CarrierKind.STREAMING, "", 0, false, false,
                List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults())), (scope, request) -> {
                    throw new AssertionError("the blocked binding starts no opener");
                });
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, limits.steadyAttachments())
                     .resumeTimeout(Duration.ofMinutes(2)).sessionPolicy(policy).build());
             var controller = new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)))) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            // Every cleanup permit is held: a recovery start is refused for cleanup.
            var held = controller.new Owner().acquire(null, false, SessionController.Limits.DEFAULT.maximumCleanupAttachments(),
                    false, () -> 0, Long.MAX_VALUE).lease();
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(key))) {
                SessionTestSupport.observe(control, view -> view.blocked().name().equals(block.name()));
                // Let any pass the block's own publication started finish, then watch for repeats.
                Thread.sleep(200);
                var settled = control.snapshot();
                Thread.sleep(500);
                assertSame(settled, control.snapshot(), "the idle binding republished");
            } finally {
                held.close();
            }
        }
    }
}
