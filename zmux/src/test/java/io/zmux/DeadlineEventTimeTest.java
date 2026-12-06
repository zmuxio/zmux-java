package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A controller's deadline judges the event it waited for by when that event happened, not by when the thread that
 * awaited it resumed: a handshake completed in time stands however late its worker reports it.
 */
@Timeout(60)
class DeadlineEventTimeTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    @Test void aHandshakeCompletedInTimeStandsWhenTheControllerResumesLate() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = clock.domain();
        Duration attempt = Duration.ofSeconds(5);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder().eventLoops(serverLoops).build()))) {
            var candidate = new SessionController.Candidate("only", "only", CarrierKind.STREAMING, "", 0, false, true,
                    List.of(DUPLEX), (setup, request) -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    });
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withClockDomain(domain)
                    .withLimits(SessionController.Limits.DEFAULT.withAttemptTimeout(attempt));
            var config = ZmuxConfig.builder().eventLoops(clientLoops).clockDomain(domain).noMaxIdleTimeout()
                    .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build();
            try (var controller = new SessionController(options)) {
                var established = new CompletableFuture<Void>();
                var resume = new CountDownLatch(1);
                controller.afterEstablished = () -> {
                    established.complete(null);
                    try { resume.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                var opening = CompletableFuture.supplyAsync(() -> {
                    try { return controller.open(config, SessionTarget.empty()); }
                    catch (java.io.IOException e) { throw new java.util.concurrent.CompletionException(e); }
                }, r -> Thread.ofVirtual().start(r));
                established.get(20, TimeUnit.SECONDS);
                // The attempt's deadline passes while the controller thread is held after the session established.
                clock.advance(attempt.plusSeconds(1));
                resume.countDown();
                try (var session = opening.get(20, TimeUnit.SECONDS).session()) {
                    CloseLingerTest.afterRound(session);
                    assertFalse(session.isClosed(), "the deadline ended a session established before it");
                }
            }
        }
    }

    /**
     * Open reads no clock after the opener returned: resources handed over before the deadline's own verdict stand,
     * even when the controller thread finds the clock at the deadline.
     */
    @Test void openJudgesNoReturnedResourcesByAClockReading() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = clock.domain();
        Duration attempt = Duration.ofSeconds(5);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder().eventLoops(serverLoops).build()))) {
            var candidate = new SessionController.Candidate("only", "only", CarrierKind.STREAMING, "", 0, false, true,
                    List.of(DUPLEX), (setup, request) -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        // The clock reaches the deadline as the opener returns; its timer has not fired.
                        try {
                            var now = SpliceHooksTest.ManualClock.class.getDeclaredField("now");
                            now.setAccessible(true);
                            synchronized (clock) { now.setLong(clock, clock.now() + attempt.toNanos()); }
                        } catch (ReflectiveOperationException e) {
                            throw new LinkageError(e.getMessage(), e);
                        }
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    });
            var options = SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidate)).withClockDomain(domain)
                    .withLimits(SessionController.Limits.DEFAULT.withAttemptTimeout(attempt));
            var config = ZmuxConfig.builder().eventLoops(clientLoops).clockDomain(domain).noMaxIdleTimeout()
                    .handshakeTimeout(Duration.ofMinutes(1))
                    .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build();
            try (var controller = new SessionController(options);
                 var session = controller.open(config, SessionTarget.empty()).session()) {
                assertFalse(session.isClosed());
            }
        }
    }

    @Test void aCallerWhoseLoopNeverRunsStillReturnsAtTheBound() throws Exception {
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listen(NetworkTest.any(), ListenerConfig.builder()
                     .session(ZmuxConfig.builder().eventLoops(serverLoops).build()).build())) {
            var accepted = listener.acceptAsync();
            try (var client = Zmux.connect(listener.localAddress(), ZmuxConfig.builder().eventLoops(clientLoops).build());
                 var _ = accepted.get(20, TimeUnit.SECONDS)) {
                var held = new CountDownLatch(1);
                var stalled = new CompletableFuture<Void>();
                client.driver.loop().execute(() -> {
                    stalled.complete(null);
                    try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                });
                try {
                    stalled.get(20, TimeUnit.SECONDS);
                    // The loop never runs again: the accept's deadline is never judged there.
                    var accepting = CompletableFuture.supplyAsync(() -> {
                        try { return client.acceptStream(Duration.ofMillis(10)); }
                        catch (java.io.IOException e) { throw new java.util.concurrent.CompletionException(e); }
                    }, r -> Thread.ofVirtual().start(r));
                    long bound = io.zmux.internal.core.Session.closeCeiling();
                    var error = assertThrows(java.util.concurrent.ExecutionException.class,
                            () -> accepting.get(bound + TimeUnit.SECONDS.toNanos(5), TimeUnit.NANOSECONDS));
                    assertInstanceOf(java.net.SocketTimeoutException.class, error.getCause());
                } finally {
                    held.countDown();
                }
            }
        }
    }
}
