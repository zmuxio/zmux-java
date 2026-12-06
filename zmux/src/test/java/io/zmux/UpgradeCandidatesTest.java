package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** An automatic upgrade considers only non-standby candidates whose registered tier is at most the incumbent's. */
@Timeout(60)
class UpgradeCandidatesTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;

    private static SessionController.Candidate candidate(String id, long tier, boolean standby) {
        CarrierOpener unused = (c, r) -> { throw new AssertionError("unexpected opener"); };
        return new SessionController.Candidate(id, id, KIND, "", tier, standby, false,
                List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())), unused);
    }

    @Test void onlyNonStandbyCandidatesOfNoWorseTierUpgrade() {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = SessionControllerTest.domain(clock);
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(
                        candidate("current", 1, false), candidate("better", 0, false), candidate("same", 1, false),
                        candidate("worse", 2, false), candidate("standby", 0, true)))
                .withChoice(SessionController.Choice.D160).withCache(cache)
                .withClockDomain(domain);
        for (int i = 0; i < 3; i++) {
            cache.report("current", KIND, "", CarrierCache.Outcome.FAILED);
            for (String id : List.of("better", "same", "worse", "standby")) cache.report(id, KIND, "", CarrierCache.Outcome.USABLE);
        }
        var ids = List.of("current", "better", "same", "worse", "standby");
        var quota = SessionTarget.Quota.builder("q").count(1).directions(Directions.BOTH).candidates(ids).build();
        var capacity = new CapacitySnapshot(0, 1, 0, 0, Directions.BOTH, Directions.BOTH, Directions.BOTH, List.of(), 64, 0,
                0, 0, 0, 0, 0, CapacityLimits.defaults(), Map.of());
        try (var controller = new SessionController(options)) {
            var upgrades = controller.upgrades(controller.candidate("current"), quota, capacity, Set.of()).stream()
                    .map(SessionController.Candidate::id).toList();
            assertEquals(List.of("better", "same"), upgrades);
        }
    }
}
