package io.zmux.http3;

import static org.junit.jupiter.api.Assertions.*;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicClientCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.zmux.Admission;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.PipeOptions;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.carrier.PipeIo;
import io.zmux.http.HttpCarrierClient;
import io.zmux.http.HttpEndpoint;
import io.zmux.quic.QuicExporter;
import io.zmux.quic.QuicOptions;
import io.zmux.quic.QuicServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The server name of an HTTP/3 connection, for the admission and for the session configuration alike. */
@Timeout(60)
class Http3ServerNameTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCarrierReportsTheNameItsClientAsksFor(boolean webTransport) throws Exception {
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        var admitted = new LinkedBlockingQueue<String>();
        var configured = new LinkedBlockingQueue<String>();
        try (var loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.builder().serverNames(true).build();
            var listening = ListenerConfig.builder().session(config)
                    .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> {
                        admitted.add(info.serverName());
                        return Admission.Decision.accept(0);
                    })).build())
                    .sessionConfig(request -> {
                        configured.add(request.identity().info().serverName());
                        return request.offered().orElse(config);
                    }).build();
            try (var listener = Zmux.listener(listening);
                 var endpoint = (webTransport ? HttpEndpoint.builder(listener).webTransport() : HttpEndpoint.builder(listener).streaming()).build();
                 var server = Http3Server.bind(new InetSocketAddress("127.0.0.1", 0),
                         QuicSslContextBuilder.forServer(H3TestSupport.kmf(), "changeit"), options, endpoint)) {
                // The test certificate does not have the name asked for.
                var tls = QuicSslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE)
                        .applicationProtocols("h3").earlyData(false).keylog(QuicExporter.KEYLOG).build();
                var codec = Http3Streams.configure(options, new QuicClientCodecBuilder())
                        .sslEngineProvider(ch -> tls.newEngine(ch.alloc(), "a.test", server.address().getPort())).build();
                var socket = new Bootstrap().group(group).channel(NioDatagramChannel.class).handler(codec)
                        .bind(new InetSocketAddress("127.0.0.1", 0)).sync().channel();
                try {
                    URI origin = URI.create("https://localhost:" + server.address().getPort()), target = origin.resolve("/carrier");
                    // Bound before the handshake, so that HTTP/3 is there for the peer's first streams.
                    var bound = new CompletableFuture<HttpCarrierClient>();
                    QuicChannel.newBootstrap(socket).handler(new ChannelInitializer<QuicChannel>() {
                        @Override protected void initChannel(QuicChannel connection) throws java.io.IOException {
                            QuicServer.observeDatagramCapacity(connection);
                            bound.complete(Http3Client.builder(connection, origin, options).timeout(WAIT).build());
                        }
                    }).remoteAddress(server.address()).connect().get(10, TimeUnit.SECONDS);
                    try (var client = bound.get(10, TimeUnit.SECONDS)) {
                        PipeIo pipe = webTransport
                                ? Http3Client.dialWebTransportAsync(client, target, Map.of(), io.zmux.CarrierCredential.NONE, WAIT).get(10, TimeUnit.SECONDS)
                                        .openPipeAsync(io.zmux.OpenRequest.bidi()).get(10, TimeUnit.SECONDS)
                                : client.dial(target, io.zmux.http.HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
                        try (var dialled = Zmux.start(pipe, Role.CLIENT, config); var accepted = listener.accept(WAIT)) {
                            assertNotNull(accepted);
                            assertEquals("a.test", admitted.poll(10, TimeUnit.SECONDS), "admission");
                            assertEquals("a.test", configured.poll(10, TimeUnit.SECONDS), "session configuration");
                            H3TestSupport.exchange(dialled, accepted, 37);
                        }
                    }
                } finally {
                    socket.close().get(10, TimeUnit.SECONDS);
                }
            }
        } finally {
            group.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).awaitUninterruptibly(5, TimeUnit.SECONDS);
        }
    }
}
