package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(40)
class ListenerResourcesTest {
    static ZmuxConfig config(EventLoops loops) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(new ManualClock().domain()).build())
                .scheduling(Scheduling.builder().noProbation().build())
                .multipath(MultipathConfig.builder().steadyAttachments(2)
                        .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).resumeTimeout(Duration.ofSeconds(30)).build()).build();
    }

    @Test void maxSuspendedEvictsTheOldestAndReleasesResources() throws Exception {
        EventLoops loops = EventLoops.create(2);
        try (loops; var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = config(loops);
            try (var listener = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().maxSuspended(0).build()).build()).serve(NetworkTest.any())) {
                var accepted = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = accepted.get();
                c.pipes().getFirst().abort();
                assertInstanceOf(SessionError.ResumeTimeout.class, s.awaitClosed());
                c.close(); c.awaitClosed();
                assertEquals(0, listener.adapter().memoryUsed());
            }
        }
        assertEquals(0, loops.outstandingBuffers());
    }

    // Capture the real eviction task while suspended and dispatch it only after a successful resume.
    @Test void recoveredEvictionCandidateSurvivesPressure() throws Exception {
        // HS-31, HS-56.
        try (var loops = EventLoops.create(2)) {
            var cfg = config(loops);
            var memory = MemoryBudget.unlimited();
            try (var l = Zmux.listener(ListenerConfig.builder().session(cfg).memoryBudget(memory).build()).serve(NetworkTest.any());
                 var c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = l.accept(); var writer = c.openBi(Preamble.EMPTY)) {
                writer.write(new byte[8192]);
                try (var held = s.acceptBi()) {
                    assertEquals(writer.pinId(), held.pinId());
                    c.pipes().getFirst().abort();
                    SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, () -> s.nextEvent(Duration.ofSeconds(5)));
                    var evict = io.zmux.internal.loop.CarrierActionsTest.selectedEviction(l.hub, s.driver);
                    l.drain("resume allowed");
                    c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    SessionTestSupport.awaitEvent(SessionEvent.SessionResumed.class, () -> s.nextEvent(Duration.ofSeconds(5)));
                    assertTrue(l.adapter().memoryUsed() > 1);
                    memory.setLimit(memory.used());
                    var checked = new CompletableFuture<Void>();
                    s.driver.executeCarrier(() -> { evict.run(); checked.complete(null); });
                    checked.get(5, TimeUnit.SECONDS);
                    assertNotNull(s.observation().ping());
                    memory.setLimit(Long.MAX_VALUE);
                }
            }
        }
    }

    @Test void pressureEvictsSuspendedBuffersAndReportsRecoveryOffLoop() throws Exception {
        EventLoops loops = EventLoops.create(3);
        try (loops; var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = config(loops);
            var enter = new CompletableFuture<PressureEvent>();
            var recovered = new CompletableFuture<PressureEvent>();
            ListenerConfig options = ListenerConfig.builder().session(cfg).memoryBudget(
                    MemoryBudget.unlimited().onPressure(event -> {
                        var target = event.pressure() ? enter : recovered;
                        if (io.zmux.internal.loop.SessionHost.onHostThread()) {
                            target.completeExceptionally(new AssertionError("pressure callback on host thread"));
                        } else target.complete(event);
                    })).build();
            try (var listener = Zmux.listener(options).serve(NetworkTest.any())) {
                var first = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c1 = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s1 = first.get();
                var a = c1.openBi(Preamble.EMPTY); a.write(new byte[4 << 10]);
                var held1 = s1.acceptBi();
                var second = ex.submit((Callable<ZmuxSession>)listener::accept);
                var c2 = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s2 = second.get();
                var b = c2.openBi(Preamble.EMPTY); b.write(new byte[4 << 10]);
                var held2 = s2.acceptBi();
                held1.awaitReadable(Duration.ofSeconds(5));
                held2.awaitReadable(Duration.ofSeconds(5));
                SessionTestSupport.afterRound(s2);
                c1.pipes().getFirst().abort();
                ResumeTest.event(s1, SessionEvent.SessionSuspended.class);
                // Finish the suspension round before sampling commitments. The hook has one
                // pending slot, so eviction could otherwise coalesce entry into recovery.
                SessionTestSupport.afterRound(s1);
                var paused = new CompletableFuture<Void>();
                var resume = new CompletableFuture<Void>();
                try {
                    assertTrue(s1.driver.executeCarrier(() -> { paused.complete(null); resume.join(); }));
                    paused.get(5, TimeUnit.SECONDS);
                    var budget = options.memoryBudget();
                    budget.setLimit(budget.used());
                    assertTrue(budget.pressure());
                    assertEquals(1L, enter.get(5, TimeUnit.SECONDS).sequence());
                } finally {
                    resume.complete(null);
                }
                assertInstanceOf(SessionError.ResumeTimeout.class, s1.closed().get(5, TimeUnit.SECONDS));
                // The surviving session remains readable after the pressure transition.
                byte[] bytes = new byte[4 << 10];
                int offset = 0;
                while (offset < bytes.length) offset += held2.read(bytes, offset, bytes.length - offset);
                assertEquals(2L, recovered.get(5, TimeUnit.SECONDS).sequence());
                held1.close(); held2.close(); a.close(); b.close();
                c1.close(); c2.close(); s2.close();
                c1.awaitClosed(); c2.awaitClosed(); s2.awaitClosed();
            }
        }
        assertEquals(0, loops.outstandingBuffers());
    }
}
