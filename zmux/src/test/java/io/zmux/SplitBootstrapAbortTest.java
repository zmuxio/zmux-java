package io.zmux;

import io.zmux.control.RedialHostContractTest;

import static io.zmux.control.CacheHostSupport.RECEIVE;
import static io.zmux.control.CacheHostSupport.SEND;
import static io.zmux.SessionTestSupport.add;
import static io.zmux.SessionTestSupport.awaitCapacity;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.testutil.Watchdog;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** {@link RedialHostContractTest.Split}'s wait after aborting pipe 0, when pipe 0 retires before the wait begins. */
class SplitBootstrapAbortTest {
    private static ZmuxConfig config(EventLoops loops, ManualClock clock) {
        return SessionTestSupport.configBuilder(loops, 4)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build()).build();
    }

    /**
     * The server's loop is held while the client aborts pipe 0, so it takes the client's PIPE_ABANDON and the end of the
     * carrier in one round: the end acknowledges at once, the acknowledgement covers the PIPE_ABANDON, and the client
     * retires pipe 0 though the host clock never moves. Pipe 0 is then no longer listed in the capacity.
     */
    @Test void aPipeZeroRetiredBeforeTheWaitCoversNothing() throws Exception {
        var clock = ManualClock.host();
        var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var fixture = new SessionTestSupport.Fixture(config(clientLoops, clock), config(serverLoops, clock), bootstrap)) {
            add(fixture, new MemberSpec("send", SEND));
            add(fixture, new MemberSpec("receive", RECEIVE));
            var held = new CountDownLatch(1);
            // Bounded: a test that fails before releasing it does not keep the loop.
            var release = new CompletableFuture<Void>().completeOnTimeout(null, Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS);
            assertTrue(fixture.server.driver.post(() -> {
                held.countDown();
                release.join();
            }));
            assertTrue(held.await(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS));
            RedialHostContractTest.Split.abortBootstrap(fixture.client, () -> {
                fixture.client.membership().capacity(); // after the abort round that wrote PIPE_ABANDON
                // Closing the writer runs separately. Keep the server held until its end is enqueued too.
                AdapterPorts.releasedHalf(bootstrap[0].writer()).get(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS);
                assertTrue(release.complete(null), "server hold expired before writer release");
                return awaitCapacity(fixture.client, capacity -> capacity.members().stream()
                        .noneMatch(member -> member.pipes().contains(PipeId.BOOTSTRAP)));
            });
        }
    }
}
