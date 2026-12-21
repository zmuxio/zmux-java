package io.zmux;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.zmux.internal.platform.Alpn;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

/** Without platform ALPN (Android before API 29) every TLS entry point fails the same clear way, before dialing. */
@Timeout(30)
class TlsWithoutAlpnTest {
    private static final String MESSAGE = "TLS ALPN needs Android 10 (API 29) or newer";
    private final InetSocketAddress nowhere = new InetSocketAddress(InetAddress.getLoopbackAddress(), 1);
    private final ZmuxConfig cfg = ZmuxConfig.builder().build();
    private TlsOptions client;

    @BeforeEach void without() throws Exception {
        client = TlsOptions.client(TestTls.client(), "localhost"); Alpn.simulateUnsupported(true); }

    @AfterEach void restore() { Alpn.simulateUnsupported(false); }

    private static void same(Executable entry) {
        Throwable e = assertThrows(Throwable.class, entry);
        if (e instanceof java.util.concurrent.ExecutionException) e = e.getCause();
        assertInstanceOf(UnsupportedOperationException.class, e);
        assertEquals(MESSAGE, e.getMessage());
        assertInstanceOf(Alpn.Unsupported.class, e);
    }

    @Test void clientEntryPoints() {
        same(() -> Zmux.start(Zmux.dialTls(nowhere, client, DialOptions.from(cfg)), Role.CLIENT, cfg));
        same(() -> Zmux.dialTls(nowhere, client, DialOptions.from(cfg)));
        same(() -> Zmux.dialTlsAsync(nowhere, client, DialOptions.from(cfg)).get());
    }

    @Test void listenerEntryPoints() throws Exception {
        var loopback = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
        same(() -> Zmux.listener(ListenerConfig.builder().tls(TlsOptions.server(TestTls.server())).build()).serve(loopback));
    }
}
