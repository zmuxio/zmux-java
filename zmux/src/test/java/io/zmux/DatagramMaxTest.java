package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The advertised datagram maximum is delivered exactly, and one byte more is refused, over TCP and TLS. */
@Timeout(60)
class DatagramMaxTest {
    interface Dial { ZmuxSession dial(InetSocketAddress a, ZmuxConfig c) throws Exception; }

    static void check(ListenerConfig.Builder listener, ZmuxConfig cfg, Dial dial) throws Exception {
        try (ZmuxListener l = Zmux.listener(listener.session(cfg).build()).serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             ZmuxSession c = dial.dial(l.localAddress(), cfg); ZmuxSession s = l.accept(Duration.ofSeconds(5))) {
            int max = c.datagrams().maxDatagramPayload();
            assertTrue(max > 0);
            c.datagrams().trySendDatagram(ByteBuffer.allocate(max), DatagramSendOptions.INHERIT);
            assertEquals(max, s.datagrams().receiveDatagram(Duration.ofSeconds(5)).length);
            assertThrows(DatagramTooLargeException.class, () -> c.datagrams().trySendDatagram(ByteBuffer.allocate(max + 1), DatagramSendOptions.INHERIT));

            ZmuxStream st = c.openBi(Preamble.EMPTY); st.flush();
            ZmuxStream peer = s.acceptBi(Duration.ofSeconds(5));
            int smax = st.maxDatagramPayload(300);
            st.trySendDatagram(300, ByteBuffer.allocate(smax), DatagramSendOptions.INHERIT);
            StreamDatagram d = peer.receiveDatagram(Duration.ofSeconds(5));
            assertEquals(300, d.context()); assertEquals(smax, d.payload().length);
            assertThrows(DatagramTooLargeException.class, () -> st.trySendDatagram(300, ByteBuffer.allocate(smax + 1), DatagramSendOptions.INHERIT));
            c.datagrams().trySendDatagram(ByteBuffer.allocate(1), DatagramSendOptions.INHERIT);
            assertEquals(1, s.datagrams().receiveDatagram(Duration.ofSeconds(5)).length);
            st.close(); peer.close();
        }
    }

    @Test void tcp() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            check(ListenerConfig.builder(), ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).build(), (addr, config) -> Zmux.start(Zmux.dial(addr, DialOptions.from(config)), Role.CLIENT, config));
        }
    }

    @Test void tls() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            check(ListenerConfig.builder().tls(TlsOptions.server(TestTls.server())), ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).build(),
                    (a, c) -> Zmux.start(Zmux.dialTls(a, TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(c)), Role.CLIENT, c));
        }
    }
}
