package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.CarrierRetryException;
import io.zmux.Directions;
import io.zmux.PipeOptions;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** An authenticated refusal charges its failure and its peer retry in one cache commit. */
@Timeout(30)
class RefusalCommitTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    @Test void noObserverSeesThePeerRetryWithoutTheFailure() throws Exception {
        CarrierOpener opener = request -> { throw new AssertionError("not opened"); };
        var candidate = Candidate.builder("r", CarrierKind.STREAMING, opener).canStart(false).layout(List.of(DUPLEX)).build();
        try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).build())) {
            var cache = controller.cache;
            var lease = controller.new Owner().acquire(candidate, false, 1, false, () -> 0, io.zmux.internal.core.Time.NEVER).lease();
            assertNotNull(lease);
            assertTrue(lease.start());
            // Each commit as observers see it: whether the peer retry gates the key, and the charged attempts.
            var seen = new CopyOnWriteArrayList<String>();
            var unsubscribe = cache.observeChanges(() -> seen.add(
                    cache.gate(candidate.cacheKey(), CarrierKind.STREAMING, "", false, io.zmux.internal.core.Time.NEVER, 0, 0, false).reason()
                            + "/" + cache.score(candidate.cacheKey(), CarrierKind.STREAMING, "").attempts()));
            try {
                var refusal = new java.io.IOException("authenticated refusal", new CarrierRetryException(Duration.ofMinutes(5)));
                lease.settle(new Attempt.Result(1, 0, 0, Attempt.Disposition.DIAL_FAILED, null, List.of(), refusal),
                        false, false, controller.clock().now(), null);
            } finally {
                unsubscribe.run();
                lease.close();
            }
            assertFalse(seen.isEmpty());
            for (var view : seen) {
                if (view.startsWith("PEER_RETRY/")) assertEquals("PEER_RETRY/1", view, "the retry was visible before its failure: " + seen);
            }
            assertEquals(1, cache.score(candidate.cacheKey(), CarrierKind.STREAMING, "").attempts());
        }
    }
}
