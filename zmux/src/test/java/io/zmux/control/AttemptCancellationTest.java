package io.zmux.control;

import io.zmux.Cancellation;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.ManualClock;
import io.zmux.MemberSpec;
import io.zmux.PipeId;
import io.zmux.RuntimeConfig;
import io.zmux.SessionTestSupport;

import static io.zmux.control.ControllerHostSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * An attempt that a stale target ends is cancelled when the target is installed: an opener that returns before the
 * cancellation callbacks run still sees it, and the callbacks it registered still run.
 */
@Timeout(60)
class AttemptCancellationTest {
    @Test void staleTargetCancelsTheHeldOpenerBeforeItReturns() throws Exception {
        var clock = ManualClock.eagerHost();
        var setup = new CompletableFuture<Cancellation>();
        var notified = new CompletableFuture<Void>();
        var result = new CompletableFuture<CarrierOpener.Opened>();
        var returned = new CompletableFuture<Void>();
        var added = candidate("new", request -> {
            setup.complete(request.setup());
            CarrierOpener.Opened opened;
            try (var unused = request.setup().onCancel(() -> notified.complete(null))) {
                opened = result.join();
            }
            returned.complete(null);
            return opened;
        });
        var old = candidate("old", request -> { throw new AssertionError("old member is already present"); }, RECEIVE);
        try (var loops = EventLoops.create(2); var pair = new AbortedPair(new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 5)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                        .multipath(SessionTestSupport.paths(5).resumeTimeout(Duration.ofMinutes(2)).build()).build()))) {
            var fixture = pair.fixture();
            // The cancellation callbacks wait until the script runs them, after the opener has returned.
            var deferred = new CopyOnWriteArrayList<Runnable>();
            SessionTestSupport.defer(fixture.client, deferred::add);
            var oldMember = SessionTestSupport.add(fixture, new MemberSpec("old", List.of(RECEIVE))).member();
            fixture.client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
            SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.covered() == Directions.RECEIVE);
            try (var controller = controller("attempt-cancellation", clock.domain(), SessionController.Limits.DEFAULT, List.of(old, added));
                 var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(pool("pool", 1, Directions.BOTH, "new"))).replace(List.of(new SessionTarget.Replacement("replace", Set.of(oldMember), 0, List.of()))).build(), ManageOptions.DEFAULT)) {
                var cancellation = get(setup);
                control.setTarget(target(2, "pool", 1, Directions.RECEIVE, "old"));
                assertTrue(cancellation.isCancelled(), "the stale target cancels the opener when it is installed");
                result.complete(new CarrierOpener.Opened(List.of()));
                get(returned);
                awaitDeferred(deferred);
                deferred.forEach(Runnable::run);
                notified.get(5, TimeUnit.SECONDS);
            } finally {
                result.complete(new CarrierOpener.Opened(List.of()));
            }
        }
    }

    private static void awaitDeferred(List<Runnable> deferred) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (deferred.isEmpty()) {
            assertTrue(System.nanoTime() < deadline, "no cancellation was handed to the notifier");
            Thread.onSpinWait();
        }
    }
}
