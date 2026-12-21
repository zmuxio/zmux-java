package io.zmux.http3;

import static org.junit.jupiter.api.Assertions.*;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicClientCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.codec.quic.QuicStreamResetException;
import io.netty.handler.codec.quic.QuicStreamType;
import io.zmux.Admission;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.http.HttpEndpoint;
import io.zmux.quic.QuicOptions;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A WebTransport request whose client never sends its SETTINGS: it is never decided, and counts once. */
@Timeout(60)
class WebTransportSetupTest {
    /** A HEADERS frame with every field line as a literal, so that it needs neither a table nor SETTINGS. */
    private static byte[] headers(String... fields) {
        var block = new ByteArrayOutputStream();
        block.write(0);
        block.write(0);
        for (int i = 0; i < fields.length; i += 2) {
            byte[] name = fields[i].getBytes(StandardCharsets.US_ASCII), value = fields[i + 1].getBytes(StandardCharsets.US_ASCII);
            if (name.length < 7) block.write(0x20 | name.length);
            else {
                block.write(0x27);
                block.write(name.length - 7);
            }
            block.writeBytes(name);
            block.write(value.length);
            block.writeBytes(value);
        }
        var frame = new ByteArrayOutputStream();
        frame.write(1);
        frame.write(0x40 | block.size() >> 8);
        frame.write(block.size());
        frame.writeBytes(block.toByteArray());
        return frame.toByteArray();
    }

    @Test void aRequestWithoutSettingsIsBoundedByTheOuterHandshake() throws Exception {
        assertEquals(List.of(0L, 1L, 0L), counted(false, false));
        assertEquals(List.of(0L, 0L, 1L), counted(false, true));
    }

    @Test void aConnectionLostBeforeItsSettingsIsASetupFailure() throws Exception {
        assertEquals(List.of(1L, 0L, 0L), counted(true, false));
        assertEquals(List.of(0L, 0L, 1L), counted(true, true));
    }

    /** {setupFailures, timedOut, admission handshakeFailed} after the request ended. */
    private static List<Long> counted(boolean lost, boolean admits) throws Exception {
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try (var loops = EventLoops.create(1)) {
            var limits = ListenerConfig.builder().session(ZmuxConfig.builder()
                    .runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build()).limits(io.zmux.ListenerLimits.builder().maxPending(1).handshakeTimeout(lost ? Duration.ofMinutes(1) : Duration.ofMillis(300)).build());
            if (admits) limits.admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> Admission.Decision.accept(0))).build());
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(limits.build());
                 var endpoint = HttpEndpoint.builder(listener).webTransport().build();
                 var server = Http3Server.bind(new InetSocketAddress("127.0.0.1", 0),
                         QuicSslContextBuilder.forServer(H3TestSupport.kmf(), "changeit"), options, endpoint)) {
                var tls = QuicSslContextBuilder.forClient().trustManager(H3TestSupport.tmf()).applicationProtocols("h3").build();
                var codec = Http3Streams.configure(options, new QuicClientCodecBuilder())
                        .sslEngineProvider(ch -> tls.newEngine(ch.alloc(), "localhost", server.address().getPort())).build();
                var socket = new Bootstrap().group(group).channel(NioDatagramChannel.class).handler(codec)
                        .bind(new InetSocketAddress("127.0.0.1", 0)).sync().channel();
                try {
                    var connection = QuicChannel.newBootstrap(socket).handler(new ChannelInboundHandlerAdapter())
                            .streamHandler(new ChannelInboundHandlerAdapter()).remoteAddress(server.address()).connect().get(10, TimeUnit.SECONDS);
                    var reset = new CompletableFuture<Throwable>();
                    var stream = connection.createStream(QuicStreamType.BIDIRECTIONAL, new ChannelInboundHandlerAdapter() {
                        @Override public void exceptionCaught(ChannelHandlerContext context, Throwable cause) { reset.complete(cause); }
                    }).get(10, TimeUnit.SECONDS);
                    stream.writeAndFlush(Unpooled.wrappedBuffer(headers(":method", "CONNECT", ":protocol", "webtransport",
                            ":scheme", "https", ":authority", "localhost", ":path", "/carrier"))).sync();
                    if (lost) {
                        // The request holds the only slot once the listener has none to give.
                        var peer = new InetSocketAddress("127.0.0.1", 1);
                        for (io.zmux.adapter.Slot free; (free = listener.adapter().reserve(peer, null)) != null; Thread.sleep(5)) free.release();
                        connection.close();
                    } else assertInstanceOf(QuicStreamResetException.class, reset.get(10, TimeUnit.SECONDS));
                    List<Long> counts;
                    do {
                        Thread.sleep(5);
                        var stats = listener.stats();
                        counts = List.of(stats.setupFailures(), stats.timedOut(), stats.admission().handshakeFailed());
                    } while (counts.equals(List.of(0L, 0L, 0L)));
                    return counts;
                } finally { socket.close().sync(); }
            }
        } finally { group.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).sync(); }
    }
}
