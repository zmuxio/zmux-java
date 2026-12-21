package io.zmux.http;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.zmux.ListenerConfig;
import io.zmux.PipeOptions;
import io.zmux.Role;
import io.zmux.Zmux;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The streaming example of zmux-http/README.md. */
final class ReadmeExampleTest {
    @Test @Timeout(10) void streamingCarrierEcho() throws Exception {
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try (var listener = Zmux.listener(ListenerConfig.defaults());
             var endpoint = HttpEndpoint.builder(listener).streaming().build();
             var http = HttpCarrierClient.builder().group(group).build()) {
            var socket = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                    .childHandler(endpoint.initializer(null, null))
                    .bind(new InetSocketAddress("localhost", 0)).sync().channel();
            try {
                int port = ((InetSocketAddress) socket.localAddress()).getPort();
                var uri = URI.create("http://localhost:" + port + "/zmux");
                var options = HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL);
                try (var client = Zmux.start(http.dial(uri, options), Role.CLIENT);
                     var server = listener.accept();
                     var request = client.openBi()) {
                    String message = "hello";
                    request.write(message.getBytes(UTF_8));
                    request.finish();
                    try (var reply = server.acceptBi()) {
                        reply.write(reply.readToEnd(64));
                        reply.finish();
                    }
                    assertEquals(message, new String(request.readToEnd(64), UTF_8));
                }
            } finally {
                socket.close().sync();
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }
}
