package io.zmux.http;

import static org.junit.jupiter.api.Assertions.*;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.zmux.Admission;
import io.zmux.ListenerConfig;
import io.zmux.Zmux;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.opentest4j.TestAbortedException;

/** The endpoint behind a TLS handler that the host made. */
@Timeout(60)
class HostTlsServerNameTest {
    /** A client that resumes the session of one name and asks for another is the client of the name it asks for. */
    @Test void aWatchedEngineReportsTheNameOfThisHandshake() throws Exception {
        var ssl = SslContextBuilder.forServer(Fixture.kmf()).sslProvider(SslProvider.JDK).build();
        var asked = new LinkedBlockingQueue<String>();
        var ticket = Files.createTempFile("session", ".pem");
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try (var listener = Zmux.listener(ListenerConfig.builder()
                     .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> {
                         asked.add(info.serverName());
                         return Admission.Decision.CLOSE;
                     })).build()).build());
             var endpoint = HttpEndpoint.builder(listener).webSocket().build()) {
            var server = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<Channel>() {
                        @Override protected void initChannel(Channel channel) {
                            var tls = ssl.newHandler(channel.alloc());
                            HttpEndpoint.watchServerName(tls.engine());
                            channel.pipeline().addLast(tls, new HttpServerCodec(), endpoint.handler());
                        }
                    }).bind(new InetSocketAddress("127.0.0.1", 0)).sync().channel();
            String at = "127.0.0.1:" + ((InetSocketAddress) server.localAddress()).getPort();
            var first = openssl("s_client", "-connect", at, "-servername", "a.test", "-sess_out", ticket.toString());
            try {
                // The ticket comes before the request, whose refusal closes the connection.
                long end = System.nanoTime() + 20_000_000_000L;
                while (!Files.readString(ticket).contains("END SSL SESSION")) {
                    assertTrue(System.nanoTime() - end < 0, "no session ticket");
                    Thread.sleep(10);
                }
                upgrade(first);
                assertEquals("a.test", asked.poll(20, TimeUnit.SECONDS));
            } finally { first.destroyForcibly(); }
            var second = openssl("s_client", "-connect", at, "-servername", "b.test", "-sess_in", ticket.toString());
            try {
                upgrade(second);
                assertEquals("b.test", asked.poll(20, TimeUnit.SECONDS));
            } finally { second.destroyForcibly(); }
        } finally {
            group.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).awaitUninterruptibly(5, TimeUnit.SECONDS);
            Files.deleteIfExists(ticket);
        }
    }

    private static void upgrade(Process client) throws IOException {
        client.getOutputStream().write(("GET /z HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                + "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: qmux-02\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        client.getOutputStream().flush();
    }

    private static Process openssl(String... args) {
        var command = new ArrayList<>(List.of("openssl"));
        command.addAll(List.of(args));
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        } catch (IOException missing) {
            throw new TestAbortedException("openssl is not installed", missing);
        }
    }
}
