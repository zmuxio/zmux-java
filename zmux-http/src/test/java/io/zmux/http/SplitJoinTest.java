package io.zmux.http;

import io.zmux.control.ManageOptions;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.AttachmentSpec;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.Directions;
import io.zmux.PipeOptions;
import io.zmux.Role;
import io.zmux.control.Candidate;
import io.zmux.control.SessionController;
import io.zmux.control.SessionTarget;
import io.zmux.Zmux;
import io.zmux.ZmuxSession;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A paired POST and GET supplies one bidirectional member. */
@Timeout(90)
class SplitJoinTest {
    static final String CANDIDATE = "split";

    static SessionController controller(HttpCarrierClient client, URI uri, PipeOptions options) {
        var candidate = Candidate.builder(CANDIDATE, CarrierKind.SPLIT, client.splitOpener(uri, Map.of())).cacheKey("split").canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, options))).build();
        return new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).limits(SessionController.Limits.DEFAULT.withMaximumOpeners(1).withAttemptTimeout(Duration.ofSeconds(45))).build());
    }

    static SessionTarget target() {
        return SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("route",
                List.of(SessionTarget.Quota.builder("member").count(1).directions(Directions.BOTH).candidates(List.of(CANDIDATE)).build()), SessionTarget.Rotation.NONE, 1))).build();
    }

    static CapacitySnapshot.Member member(ZmuxSession session, Predicate<CapacitySnapshot.Member> test) throws Exception {
        var capacity = session.membership().capacity();
        for (;;) {
            var found = capacity.members().stream()
                    .filter(m -> m.candidate().equals(CANDIDATE) && m.covered() == Directions.BOTH && test.test(m))
                    .findFirst();
            if (found.isPresent()) return found.orElseThrow();
            capacity = session.membership().capacityChanged(capacity.observed()).get(45, TimeUnit.SECONDS);
        }
    }

    @Test void aSplitJoinUsesOneAttachmentAcrossItsPairedRequests() throws Exception {
        try (var f = new Fixture(ModeHttpTest.session(true, null), b -> b, b -> b.streaming(), false, null);
             var c = f.client(b -> b); var controller = controller(c, f.base, PipeOptions.defaults());
             var s = Zmux.start(c.dial(f.base, HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL)), Role.CLIENT, f.config);
             var server = f.listener.accept(Duration.ofSeconds(10)); var control = controller.manage(s, target(), ManageOptions.DEFAULT)) {
            var first = member(s, m -> true);
            assertEquals(1, first.pipes().size());
            s.pipes().stream().filter(p -> p.id().equals(first.pipes().getFirst())).findFirst().orElseThrow().abort();
            var second = member(s, m -> !m.id().equals(first.id()));
            assertEquals(1, second.pipes().size());
            assertFalse(control.done().isDone());
            Fixture.exchange(s, server, 4);
        }
    }
}
