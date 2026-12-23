package io.zmux;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.core.CoreProbe;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Multipath sessions over real carriers: listener joins, spreading, pipe loss, leak checks. */
@Timeout(120)
class MultipathTest {
    private static ZmuxConfig.Builder mp(EventLoops loops, PipeAuth auth) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                .multipath(MultipathConfig.builder().steadyAttachments(4).pipeAuth(auth).build());
    }

    /** Opens n streams of size bytes from c; s echoes each one's digest. during runs mid-transfer. */
    private static void exchange(ExecutorService ex, ZmuxSession c, ZmuxSession s, int n, int size, Callable<?> during)
            throws Exception {
        List<Future<?>> server = new ArrayList<>();
        Future<?> acceptor = ex.submit(() -> {
            for (int i = 0; i < n; i++) {
                ZmuxStream st = s.acceptBi();
                server.add(ex.submit(() -> {
                    byte[] got = SessionTest.readAll(st);
                    st.write(MessageDigest.getInstance("SHA-256").digest(got));
                    st.finish();
                    st.close();
                    return null;
                }));
            }
            return null;
        });
        List<Future<?>> cs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            int seed = i;
            cs.add(ex.submit(() -> {
                byte[] data = new byte[size];
                new Random(seed).nextBytes(data);
                ZmuxStream st = c.openBi(Preamble.EMPTY);
                st.write(data);
                st.finish();
                assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data), SessionTest.readAll(st));
                st.close();
                return null;
            }));
        }
        if (during != null) during.call();
        for (Future<?> f : cs) f.get();
        acceptor.get();
        for (Future<?> f : server) f.get();
    }

    private static void closeBoth(ZmuxSession c, ZmuxSession s) throws Exception {
        c.abort(0, "done");
        s.awaitClosed();
        c.awaitClosed();
    }

    private static ZmuxConfig.Builder spread(EventLoops loops) {
        // A descheduled peer can miss T_fail even over loopback. Keep the paths under
        // test until explicit removal, while still allowing suspicion and reinjection.
        return mp(loops, PipeAuth.builder().psk(new byte[32]).endToEnd(true).build())
                .scheduling(Scheduling.builder().scheduler(Scheduler.SPREAD_ETA)
                        .liveness(Liveness.builder().noDeadTimeout().build()).build());
    }

    @Test
    void stalledPeerDuringSpread() throws Exception {
        var clock = new ManualClock();
        try (var dialing = EventLoops.create(1); var serving = EventLoops.create(1)) {
            var client = spread(dialing).runtime(RuntimeConfig.builder().eventLoops(dialing).clockDomain(clock.domain()).build()).build();
            var server = spread(serving).runtime(RuntimeConfig.builder().eventLoops(serving).clockDomain(clock.domain()).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(server)).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                var accepted = ex.submit((Callable<ZmuxSession>) listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, client);
                var s = accepted.get();
                var pipe = c.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT));
                SessionTestSupport.quiesce(c, s, clock);
                var paused = new CompletableFuture<Void>();
                var resume = new CompletableFuture<Void>();
                s.driver.loop().execute(() -> {
                    paused.complete(null);
                    resume.join();
                });
                try {
                    paused.get();
                    long id = pipe.id().value();
                    c.run(op -> { CoreProbe.ping(c.core, id); return null; });
                    SessionTestSupport.afterRound(c);
                    assertTrue((boolean) c.run(op -> CoreProbe.unacked(c.core, id)));
                    clock.advance(Duration.ofSeconds(3));
                    SessionTestSupport.afterRound(c);
                    assertEquals(PipeState.Outbound.SUSPECT, pipe.state().orElseThrow().outbound());
                } finally {
                    resume.complete(null);
                }
                closeBoth(c, s);
            }
        }
    }

    @Test
    void joinAndSpreadOverTcp() throws Exception {
        try (EventLoops loops = EventLoops.create(3)) {
            ZmuxConfig cfg = spread(loops).build();
            var lo = ListenerConfig.builder().session(cfg).instanceId(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}).build();
            try (ZmuxListener l = Zmux.listener(lo).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ZmuxSession> sf = ex.submit((Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                ZmuxSession s = sf.get();
                assertTrue(c.info().multipath());
                ZmuxPipe p1 = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                ZmuxPipe p2 = c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                assertEquals(3, c.pipes().size());
                assertEquals(PipeState.Outbound.ACTIVE, p1.state().orElseThrow().outbound());
                exchange(ex, c, s, 8, 2 << 20, null);
                assertEquals(3, s.pipes().size());
                p2.close();
                exchange(ex, c, s, 2, 1 << 20, null);
                closeBoth(c, s);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    @Test
    void transferSurvivesLosingThePipeItStartedOn() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = mp(loops, PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ZmuxSession> sf = ex.submit((Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                ZmuxSession s = sf.get();
                c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                ZmuxPipe zero = c.pipes().stream().filter(p -> p.id().value() == 0).findFirst().orElseThrow();
                exchange(ex, c, s, 4, 4 << 20, () -> {
                    // Mid-transfer: once the pipe has carried data, not after a guessed delay.
                    for (long end = System.nanoTime() + 10_000_000_000L; zero.stats().map(st -> st.bytesSent()).orElse(1L) == 0 && System.nanoTime() < end; ) Thread.sleep(1);
                    zero.abort();
                    return null;
                });
                // The retirement completes with the peer's part of the exchange, not with abort's return.
                zero.awaitClosed();
                // A retired handle's reads report absence; its operations fail.
                assertTrue(zero.state().isEmpty());
                assertTrue(zero.stats().isEmpty());
                assertThrows(PipeGoneException.class, zero::revalidate);
                assertEquals(1, c.pipes().size());
                closeBoth(c, s);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    @Test
    void boundJoinOverTls() throws Exception {
        TestTls.assumeExporter();
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = mp(loops, PipeAuth.builder().exporter(true).endToEnd(true).build())
                    .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> mode == RecordMode.BOUND).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server()).withSecure()).build()).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ZmuxSession> sf = ex.submit((Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.start(Zmux.dialTls(l.localAddress(), TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(cfg)), Role.CLIENT, cfg);
                ZmuxSession s = sf.get();
                ZmuxPipe p = c.addPipe(Zmux.dialTls(l.localAddress(), TlsOptions.client(TestTls.client(), "localhost").withSecure(), DialOptions.DEFAULT), PipeOptions.builder().recordMode(RecordMode.BOUND).build());
                assertTrue(p.id().value() > 0);
                exchange(ex, c, s, 4, 1 << 20, null);
                closeBoth(c, s);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    @Test
    void addPipeWithoutMultipathFails() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = mp(loops, PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ZmuxSession> sf = ex.submit((Callable<ZmuxSession>) l::accept);
                ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                ZmuxSession s = sf.get();
                // Without multipath the session has no pipes to add.
                ZmuxConfig single = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
                Future<ZmuxSession> sf2 = ex.submit((Callable<ZmuxSession>) l::accept);
                ZmuxSession c2 = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, single);
                ZmuxSession s2 = sf2.get();
                assertThrows(NotNegotiatedException.class, () -> c2.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults()));
                closeBoth(c2, s2);
                exchange(ex, c, s, 1, 1 << 16, null);
                closeBoth(c, s);
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }

    @Test
    void configValidation() {
        assertThrows(IllegalArgumentException.class, () -> PipeAuth.builder().psk(new byte[8]).endToEnd(true).build());
        assertThrows(IllegalArgumentException.class, () -> PipeAuth.builder().psk(new byte[16]).deferredPsk(true).build());
        org.junit.jupiter.api.Assertions.assertFalse(PipeAuth.builder().build().isConfigured(), "no source is a value; a session that needs one fails to start");
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().suspectFloor(Duration.ofMillis(10)));
        assertThrows(IllegalArgumentException.class, () -> Liveness.builder().deadTimeout(Duration.ofMillis(500)));
        assertThrows(IllegalArgumentException.class, () -> ZmuxConfig.builder().multipath(MultipathConfig.builder().steadyAttachments(-1).build()));
        assertThrows(IllegalArgumentException.class, () -> PipeLiveness.builder().suspectFloor(Duration.ofMillis(1)));
        assertTrue(ZmuxConfig.builder()
                .multipath(MultipathConfig.builder().resumeTimeout(Duration.ofSeconds(5))
                        .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build().isMultipath());
    }

    /**
     * The server writes 256 KiB over several pipes and closes with a code at once: the client reads
     * all of it, since CONNECTION_CLOSE waits for the acknowledgement of what every pipe carried.
     */
    @Test
    void closeWithCodeDeliversTheTail() throws Exception {
        int size = 256 << 10, runs = 20;
        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = mp(loops, PipeAuth.builder().psk(new byte[32]).endToEnd(true).build())
                    .scheduling(Scheduling.builder().scheduler(Scheduler.SPREAD_ETA).build()).build();
            try (ZmuxListener l = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var ex = Executors.newVirtualThreadPerTaskExecutor()) {
                int fails = 0;
                for (int i = 0; i < runs; i++) {
                    Future<ZmuxSession> sf = ex.submit((Callable<ZmuxSession>) l::accept);
                    ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                    ZmuxSession s = sf.get();
                    c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    c.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    Future<Integer> got = ex.submit(() -> {
                        ZmuxStream in = c.acceptBi();
                        byte[] buf = new byte[65536];
                        int total = 0;
                        try {
                            for (int n; (n = in.read(buf, 0, buf.length)) >= 0; ) total += n;
                        } catch (java.io.IOException e) {
                            // the session's close ends the stream
                        }
                        return total;
                    });
                    ZmuxStream st = s.openBi(Preamble.EMPTY);
                    st.write(new byte[size]);
                    s.close(0x10, "");
                    int n = got.get();
                    if (n != size) fails++;
                    c.awaitClosed(Duration.ofSeconds(10));
                    s.awaitClosed(Duration.ofSeconds(10));
                    st.close();
                }
                assertEquals(0, fails, fails + "/" + runs + " runs truncated");
            }
            Leaks.none(loops, "read buffers leaked");
        }
    }
}
