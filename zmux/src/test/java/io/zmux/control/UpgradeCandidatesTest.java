package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.ManualClock;
import io.zmux.PipeOptions;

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

    private static Candidate candidate(String id, long tier, boolean standby) {
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        return Candidate.builder(id, KIND, unused).tier(tier).standby(standby).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
    }

    @Test void onlyNonStandbyCandidatesOfNoWorseTierUpgrade() {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, domain);
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(
                        candidate("current", 1, false), candidate("better", 0, false), candidate("same", 1, false),
                        candidate("worse", 2, false), candidate("standby", 0, true)))
                .choice(SessionController.Choice.D160).cache(cache)
                .clockDomain(domain).build();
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
                    .map(Candidate::id).toList();
            assertEquals(List.of("better", "same"), upgrades);
        }
    }
}
