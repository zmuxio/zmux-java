package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import java.net.*;
import java.io.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.api.Timeout;

/** Real TCP carriers: an upstream black hole stays open and accepts writes, but stops delivering them. */
@Timeout(40)
class PathLossTest {
    private static final class Blackhole implements AutoCloseable {
        final ServerSocket acceptor = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        final CompletableFuture<Void> dropped = new CompletableFuture<>();
        volatile Socket client, upstream;
        volatile boolean armed;
        Blackhole(InetSocketAddress target) throws IOException {
            workers.submit(() -> {
                try {
                    client = acceptor.accept(); upstream = new Socket(); upstream.connect(target);
                    workers.submit(() -> { try { upstream.getInputStream().transferTo(client.getOutputStream()); } catch (IOException ignored) {} });
                    byte[] b = new byte[8192];
                    for (int n; (n = client.getInputStream().read(b)) >= 0;) {
                        if (armed) dropped.complete(null);
                        else upstream.getOutputStream().write(b, 0, n);
                    }
                } catch (IOException ignored) { }
            });
        }
        InetSocketAddress address() { return new InetSocketAddress(InetAddress.getLoopbackAddress(), acceptor.getLocalPort()); }
        @Override public void close() throws IOException {
            acceptor.close(); if (client != null) client.close(); if (upstream != null) upstream.close();
            workers.close();
        }
    }

    @ParameterizedTest
    @EnumSource(value = Scheduler.Builtin.class, names = {"AFFINITY", "SPREAD_ETA", "SPREAD_ROUND_ROBIN", "SPREAD_RATE_WEIGHTED"})
    void aSilentFailedPreferredPipeReinjectsOnTheRemainingCarrier(Scheduler policy) throws Exception {
        var clock = new ManualClock();
        try (EventLoops loops = EventLoops.create(3)) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().scheduler(policy).noProbation()
                            .liveness(Liveness.builder().suspectFloor(Duration.ofMillis(50)).deadTimeout(Duration.ofSeconds(1)).build()).build())
                    .build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var proxy = new Blackhole(listener.localAddress())) {
                var c = Zmux.start(Zmux.dial(proxy.address(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                var s = listener.accept();
                try (var stream = c.openBi(Preamble.EMPTY)) {
                    stream.setRedundant(false);
                    var preferred = c.pipes().getFirst();
                    byte[] data = new byte[4096];
                    new java.util.Random(11).nextBytes(data);

                    // Put a known payload in flight on the preferred carrier before another carrier can take it.
                    proxy.armed = true;
                    stream.write(data);
                    stream.flush();
                    proxy.dropped.get();
                    var backup = c.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.builder().sendPriority(1).receivePriority(1).build());
                    long backupBefore = backup.stats().orElseThrow().bytesSent();

                    SessionTestSupport.afterRound(c);
                    while (preferred.state().orElseThrow().outbound() == PipeState.Outbound.ACTIVE) {
                        long next = clock.pending().getFirst();
                        assertTrue(next <= Duration.ofSeconds(5).toNanos(), "preferred carrier never became suspect");
                        clock.advance(Duration.ofNanos(next - clock.now()));
                        SessionTestSupport.afterRound(s);
                        SessionTestSupport.afterRound(c);
                    }
                    assertEquals(PipeState.Outbound.SUSPECT, preferred.state().orElseThrow().outbound());

                    try (var peer = s.acceptBi()) {
                        byte[] received = peer.inputStream().readNBytes(data.length);
                        assertArrayEquals(data, received);
                        peer.write(MessageDigest.getInstance("SHA-256").digest(received));
                        peer.flush();
                        byte[] digest = MessageDigest.getInstance("SHA-256").digest(data);
                        assertArrayEquals(digest, stream.inputStream().readNBytes(digest.length));
                    }
                    assertTrue(backup.stats().orElseThrow().bytesSent() - backupBefore >= data.length);
                    var st = c.stats();
                    assertTrue(st.bytesReinjected() >= data.length && st.bytesReinjected() >= st.bytesOpportunistic(), st.toString());
                } finally {
                    // Close the carriers directly so cleanup can run while protocol time is stopped.
                    c.pipes().forEach(ZmuxPipe::abortQueued);
                    s.pipes().forEach(ZmuxPipe::abortQueued);
                }
                c.awaitClosed();
                s.awaitClosed();
            }
            Leaks.none(loops);
        }
    }
}
