package io.zmux.quic;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.MultipathConfig;
import io.zmux.PipeAuth;
import io.zmux.PipeOptions;
import io.zmux.Preamble;
import io.zmux.Role;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxPipe;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Sessions over QUIC live on their connection's loop and parse its reads in place. */
@Timeout(60)
class QuicHostTest {
    @org.junit.jupiter.api.BeforeAll static void tls() throws Exception { TestTls.init(); }

    @Test void sessionsRunOnTheConnectionLoopWithoutAnInbox() throws Exception {
        byte[] data = new byte[4 << 20];
        new Random(7).nextBytes(data);
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build(); var options = QuicOptions.defaults();
            NettyHost serverHost, clientHost;
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(QuicTest.any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                serverHost = server.host(); clientHost = endpoint.host();
                var session = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                var accepted = listener.accept(Duration.ofSeconds(5));
                assertNotNull(accepted);
                // The peer echoes the stream; both directions carry data.length bytes.
                var echo = CompletableFuture.runAsync(() -> {
                    try (ZmuxStream s = accepted.acceptBi()) {
                        ByteBuffer b = ByteBuffer.allocate(64 << 10);
                        while (s.read(b.clear()) >= 0) s.write(b.flip());
                        s.finish();
                    } catch (Exception e) { throw new CompletionException(e); }
                }, Executors.newVirtualThreadPerTaskExecutor());
                byte[] back = new byte[data.length];
                try (ZmuxStream s = session.openBi(Preamble.EMPTY)) {
                    var reader = CompletableFuture.runAsync(() -> {
                        try {
                            ByteBuffer b = ByteBuffer.wrap(back);
                            while (b.hasRemaining() && s.read(b) >= 0) { }
                        } catch (Exception e) { throw new CompletionException(e); }
                    }, Executors.newVirtualThreadPerTaskExecutor());
                    for (int off = 0; off < data.length; off += 256 << 10) s.write(ByteBuffer.wrap(data, off, 256 << 10));
                    s.finish();
                    reader.get(30, TimeUnit.SECONDS);
                }
                echo.get(30, TimeUnit.SECONDS);
                assertArrayEquals(data, back);
                for (NettyHost host : new NettyHost[] {serverHost, clientHost}) {
                    assertEquals(0, host.externalTransports(), "a QUIC stream went through an inbox");
                    // Every byte reached its session on the connection's loop. Netty reads a stream
                    // per loop iteration, a few KiB at a time, so most records span reads and are
                    // carried (copied once); the copy is not asserted away.
                    long inPlace = host.inPlaceInputBytes(), copied = host.copiedInputBytes();
                    assertTrue(inPlace + copied >= data.length, Arrays.toString(new long[] {inPlace, copied}));
                }
                session.close(); accepted.close(); session.awaitClosed(); accepted.awaitClosed();
            }
            assertEquals(0, serverHost.outstandingBuffers());
            assertEquals(0, clientHost.outstandingBuffers());
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }

    @Test void quicPipesJoinASessionHostedOnAnotherLoop() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().noProbation().build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(QuicTest.any());
                 var server = new QuicServer(QuicTest.any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                // A TCP session lives on a NIO loop; its QUIC pipes reach it through their halves.
                var client = Zmux.start(Zmux.dial(listener.localAddress(), io.zmux.DialOptions.DEFAULT), Role.CLIENT, config);
                var accepted = listener.accept(Duration.ofSeconds(10));
                assertNotNull(accepted);
                var pipe = endpoint.dialAsync(server.address(), "localhost", client).get(10, TimeUnit.SECONDS);
                ZmuxPipe joined = client.addPipe(pipe, PipeOptions.defaults());
                assertTrue(joined.id().value() > 0);
                QuicTest.transfer(workers, client, accepted, 8, 256 << 10);
                QuicTest.transfer(workers, accepted, client, 4, 64 << 10);
                client.close(); accepted.close(); client.awaitClosed(); accepted.awaitClosed();
            }
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }

    @Test void closingTheEndpointEndsTheSessionsItHosts() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build(); var options = QuicOptions.defaults();
            NettyHost host;
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(QuicTest.any(), TestTls.server, options, listener)) {
                ZmuxSession client, accepted;
                try (var endpoint = new QuicClient(TestTls.client, options)) {
                    host = endpoint.host();
                    client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                    accepted = listener.accept(Duration.ofSeconds(5));
                    assertNotNull(accepted);
                }
                assertNotNull(client.awaitClosed(), "the endpoint's session outlived its loop");
                assertNotNull(accepted.awaitClosed());
            }
            assertEquals(0, host.outstandingBuffers());
        }
    }
}
