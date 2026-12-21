package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.zmux.ListenerConfig;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.http.HttpCarrierClient;
import io.zmux.http.HttpDialOptions;
import io.zmux.http.HttpEndpoint;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Upgrades an HTTP connection and echoes a stream over WebSocket. */
public final class WebSocket {
    private WebSocket() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(WebSocket::exchange);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String exchange() throws IOException, InterruptedException, URISyntaxException {
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try (var listener = Zmux.listener(ListenerConfig.defaults());
             var endpoint = HttpEndpoint.builder(listener).webSocket().build();
             var http = HttpCarrierClient.builder().group(group).build()) {
            var socket = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                    .childHandler(endpoint.initializer(null, null))
                    .bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)).sync().channel();
            try {
                var address = (InetSocketAddress) socket.localAddress();
                var uri = new URI("ws", null, address.getHostString(), address.getPort(), "/zmux", null, null);
                var options = HttpDialOptions.webSocket(Map.of(), List.of("qmux-02"));
                try (var client = Zmux.start(http.dial(uri, options), Role.CLIENT);
                     var server = listener.accept();
                     var request = client.openBi()) {
                    request.write("hello".getBytes(UTF_8));
                    request.finish();
                    try (var reply = server.acceptBi()) {
                        reply.write(reply.readToEnd(64));
                        reply.finish();
                    }
                    String message = new String(request.readToEnd(64), UTF_8);
                    if (!message.equals("hello")) throw new IOException("Unexpected reply");
                    return message;
                }
            } finally {
                socket.close().sync();
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }
}
