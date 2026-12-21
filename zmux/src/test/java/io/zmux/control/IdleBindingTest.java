package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CarrierKind;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.PipeOptions;
import io.zmux.SessionTestSupport;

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
        var candidate = Candidate.builder(key, CarrierKind.STREAMING, request -> {
                    throw new AssertionError("the blocked binding starts no opener");
                }).canStart(false).layout(List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()))).build();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, limits.steadyAttachments()).multipath(SessionTestSupport.paths(limits.steadyAttachments()).resumeTimeout(Duration.ofMinutes(2)).revision(1)
                     .topology(Map.of(key, block == Block.UNAUTHORIZED ? Directions.NONE : Directions.BOTH)).build()).build());
             var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).build())) {
            SessionTestSupport.leaveReceiveOnly(fixture);
            // Every cleanup permit is held: a recovery start is refused for cleanup.
            var held = controller.new Owner().acquire(null, false, SessionController.Limits.DEFAULT.maximumCleanupAttachments(),
                    false, () -> 0, Long.MAX_VALUE).lease();
            try (var control = controller.manage(fixture.client, SessionTestSupport.sendRecoveryTarget(key), ManageOptions.DEFAULT)) {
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
