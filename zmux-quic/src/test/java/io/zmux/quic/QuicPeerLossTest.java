package io.zmux.quic;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.ClockDomain;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.PeerReceiveQuality;
import io.zmux.PipeId;
import io.zmux.Preamble;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxSession;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class QuicPeerLossTest {
    @BeforeAll static void tls() throws Exception { TestTls.init(); }

    /** A server that only sends a download reports the loss of its carrier to the client, although nobody reads the server's statistics; bursts too far apart for a delivery window like a steady one. */
    @SuppressWarnings("try") // closes the sessions early on purpose, which ends the transfer; closing them again is a no-op
    @ParameterizedTest @ValueSource(longs = {0, 50}) @Timeout(60) void aDownloadReportsTheLossOfItsCarrier(long pause) throws Exception {
        // A burst, or a steady download, outruns the relay: its full queue drops the excess.
        var link = new UdpBottleneck.Config(2_000_000, Duration.ofMillis(5), 8 << 10);
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .scheduling(Scheduling.builder().peerQuality(true).build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(new InetSocketAddress("127.0.0.1", 0), TestTls.server, options, listener);
                 var relay = new UdpBottleneck(server.address(), link);
                 var endpoint = new QuicClient(TestTls.client, options);
                 ZmuxSession client = endpoint.connectAsync(relay.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                 ZmuxSession sender = listener.accept(Duration.ofSeconds(10))) {
                var request = client.openBi(Preamble.EMPTY);
                request.write(new byte[] {1});
                var response = sender.acceptBi();
                var upload = Thread.ofVirtual().start(() -> transfer(() -> {
                    response.write(new byte[16 << 10]);
                    if (pause != 0) Thread.sleep(pause);
                }));
                var download = Thread.ofVirtual().start(() -> {
                    var buffer = ByteBuffer.allocate(64 << 10);
                    transfer(() -> { if (request.read(buffer.clear()) < 0) throw new java.io.EOFException(); });
                });
                try {
                    var loss = awaitLoss(client);
                    assertEquals(PipeId.of(0), loss.carrierScope());
                    assertTrue(loss.rate().orElseThrow() <= 0.5, loss.toString());
                    assertTrue(loss.end() - loss.start() >= Duration.ofMillis(900).toNanos(), loss.toString());
                    assertTrue(loss.end() <= ClockDomain.system().now(), loss.toString());
                } finally {
                    client.close();
                    sender.close();
                    assertTrue(upload.join(Duration.ofSeconds(10)) && download.join(Duration.ofSeconds(10)));
                }
            }
        }
    }

    private interface Step { void run() throws java.io.IOException, InterruptedException; }

    /** Repeats a step until the session closes. */
    private static void transfer(Step step) {
        try {
            while (true) step.run();
        } catch (java.io.IOException closed) {
            // The test ends the transfer by closing the session.
        } catch (InterruptedException unexpected) {
            Thread.currentThread().interrupt();
        }
    }

    private static PeerReceiveQuality.PhysicalLoss awaitLoss(ZmuxSession client) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            for (var member : client.membership().capacity().members()) {
                for (var path : member.paths()) {
                    var loss = path.inbound().flatMap(PeerReceiveQuality::physicalLoss).orElse(null);
                    if (loss != null && loss.lost() > 0) return loss;
                }
            }
            Thread.sleep(20);
        }
        return fail("the client saw no peer loss");
    }
}
