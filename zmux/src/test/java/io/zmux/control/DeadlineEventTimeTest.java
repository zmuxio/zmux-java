package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.Liveness;
import io.zmux.ManualClock;
import io.zmux.PipeOptions;
import io.zmux.Role;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.SessionTestSupport;
import io.zmux.Timeouts;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;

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
        var clock = new ManualClock();
        var domain = clock.domain();
        Duration attempt = Duration.ofSeconds(5);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(serverLoops).build()).build()))) {
            var candidate = Candidate.builder("only", CarrierKind.STREAMING, request -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    }).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).clockDomain(domain)
                    .limits(SessionController.Limits.DEFAULT.withAttemptTimeout(attempt)).build();
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(clientLoops).clockDomain(domain).build())
                    .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                    .scheduling(Scheduling.builder().liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build()).build();
            try (var controller = new SessionController(options)) {
                var established = new CompletableFuture<Void>();
                var resume = new CountDownLatch(1);
                controller.afterEstablished = () -> {
                    established.complete(null);
                    try { resume.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                var opening = CompletableFuture.supplyAsync(() -> {
                    try { return controller.open(config, SessionTarget.builder(0).build()); }
                    catch (java.io.IOException e) { throw new java.util.concurrent.CompletionException(e); }
                }, r -> Thread.ofVirtual().start(r));
                established.get(20, TimeUnit.SECONDS);
                // The attempt's deadline passes while the controller thread is held after the session established.
                clock.advance(attempt.plusSeconds(1));
                resume.countDown();
                try (var session = opening.get(20, TimeUnit.SECONDS).session()) {
                    SessionTestSupport.afterRound(session);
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
        var clock = new ManualClock();
        var domain = clock.domain();
        Duration attempt = Duration.ofSeconds(5);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(serverLoops).build()).build()))) {
            var candidate = Candidate.builder("only", CarrierKind.STREAMING, request -> {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        // The clock reaches the deadline as the opener returns; its timer has not fired.
                        clock.jump(attempt);
                        return new CarrierOpener.Opened(List.of(pair[0]));
                    }).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).clockDomain(domain)
                    .limits(SessionController.Limits.DEFAULT.withAttemptTimeout(attempt)).build();
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(clientLoops).clockDomain(domain).build())
                    .timeouts(Timeouts.builder().noMaxIdleTimeout().handshakeTimeout(Duration.ofMinutes(1)).build())
                    .scheduling(Scheduling.builder().liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build()).build();
            try (var controller = new SessionController(options);
                 var session = controller.open(config, SessionTarget.builder(0).build()).session()) {
                assertFalse(session.isClosed());
            }
        }
    }

    @Test void aCallerWhoseLoopNeverRunsStillReturnsAtTheBound() throws Exception {
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder()
                     .session(ZmuxConfig.builder()
                             .runtime(RuntimeConfig.builder().eventLoops(serverLoops).build()).build()).build()).serve(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0))) {
            var accepted = listener.acceptAsync();
            try (var client = Zmux.start(Zmux.dial(listener.localAddress(), io.zmux.DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(clientLoops).build()).build());
                 var unused = accepted.get(20, TimeUnit.SECONDS)) {
                var held = new CountDownLatch(1);
                var stalled = new CompletableFuture<Void>();
                io.zmux.control.Ports.ACCESS.driver(client).loop().execute(() -> {
                    stalled.complete(null);
                    try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                });
                try {
                    stalled.get(20, TimeUnit.SECONDS);
                    // The loop never runs again: the accept's deadline is never judged there.
                    var accepting = CompletableFuture.supplyAsync(() -> {
                        try { return client.acceptBi(Duration.ofMillis(10)); }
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
