package io.zmux.http;

import static org.junit.jupiter.api.Assertions.*;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.zmux.ListenerConfig;
import io.zmux.Zmux;
import io.zmux.ZmuxListener;
import java.net.SocketException;
import org.junit.jupiter.api.Test;

/** A peer that resets a TLS connection before ALPN completes ends that connection only. */
class TlsAbortTest {
    @Test void resetBeforeProtocolSelectionClosesQuietly() throws Exception {
        try (ZmuxListener listener = Zmux.listener(ListenerConfig.builder().build())) {
            var endpoint = HttpEndpoint.builder(listener).build();
            var ssl = HttpEndpoint.serverSsl(SslContextBuilder.forServer(Fixture.kmf()).sslProvider(SslProvider.JDK));
            var ch = new EmbeddedChannel(endpoint.initializer(ssl, null));
            ch.pipeline().fireExceptionCaught(new SocketException("Connection reset"));
            ch.checkException();
            assertFalse(ch.isOpen());
            ch.finishAndReleaseAll();
        }
    }
}
