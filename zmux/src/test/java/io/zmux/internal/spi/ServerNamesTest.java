package io.zmux.internal.spi;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIMatcher;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import org.junit.jupiter.api.Test;

class ServerNamesTest {
    private static SSLEngine server(List<SNIMatcher> own) throws Exception {
        var engine = SSLContext.getDefault().createSSLEngine();
        engine.setUseClientMode(false);
        var parameters = engine.getSSLParameters();
        parameters.setSNIMatchers(own);
        engine.setSSLParameters(parameters);
        ServerNames.watch(engine);
        return engine;
    }

    /** Offers name to the engine's matchers as the handshake does. */
    private static boolean asks(SSLEngine engine, String name) {
        var matchers = engine.getSSLParameters().getSNIMatchers();
        assertEquals(1, matchers.size());
        return matchers.iterator().next().matches(new SNIHostName(name));
    }

    @Test void anyNameIsAcceptedAndKept() throws Exception {
        var engine = server(List.of());
        assertEquals("", ServerNames.of(engine));
        assertTrue(asks(engine, "a.test"));
        assertEquals("a.test", ServerNames.of(engine));
    }

    /** Watching the name does not open a server that refuses some. */
    @Test void theEnginesOwnMatcherStillDecides() throws Exception {
        var engine = server(List.of(SNIHostName.createSNIMatcher("a\\.test")));
        assertFalse(asks(engine, "b.test"));
        assertTrue(asks(engine, "a.test"));
        assertEquals("a.test", ServerNames.of(engine));
    }
}
