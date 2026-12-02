package io.zmux.http;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * An HTTP request carrier gets the listener's success head and parameters only once its first
 * record shows a session; a request that is no zmux, or one the listener would refuse, gets
 * only the host's answer or the refusal.
 */
@Timeout(60)
class HttpParametersTest {
    /** The transport parameters frame type and the start of its value, as a record of a byte stream carries them. */
    private static final byte[] TP = {(byte) 0xff, 0x51, 0x53, 0x30};

    private static String read(Socket s, String until) throws Exception {
        InputStream in = s.getInputStream();
        var out = new ByteArrayOutputStream();
        byte[] b = new byte[4096];
        try {
            for (int n; (n = in.read(b)) > 0; ) {
                out.write(b, 0, n);
                if (out.toString(StandardCharsets.ISO_8859_1).contains(until)) break;
            }
        } catch (java.net.SocketTimeoutException e) {
            // What arrived is the answer.
        }
        return out.toString(StandardCharsets.ISO_8859_1);
    }

    @Test void aStreamingRequestThatIsNoZmuxReachesTheHostWithItsBodyAndNoParameters() throws Exception {
        // The success head and the parameters go out once the first record shows a session (SPEC.md
        // 6.1 rule 4 for a carrier whose adapter answers when it is taken): a request that is no
        // zmux goes to the host's handler untouched.
        var seen = new LinkedBlockingQueue<HostHandler.Seen>();
        try (var f = RefusedCarrierTest.fixture(seen); Socket s = new Socket(f.base.getHost(), f.base.getPort())) {
            s.setSoTimeout(3000);
            s.getOutputStream().write(("POST /z HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
                    + RefusedCarrierTest.chunked(RefusedCarrierTest.GARBAGE)).getBytes(StandardCharsets.ISO_8859_1));
            s.getOutputStream().flush();
            String got = read(s, "host");
            assertTrue(got.endsWith("host"), got);
            assertFalse(got.contains(new String(TP, StandardCharsets.ISO_8859_1)), "no parameters: " + got);
            var host = seen.poll(2, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(host != null && java.util.Arrays.equals(RefusedCarrierTest.GARBAGE, host.body()), "the host has the body replayed");
        }
    }

    @Test void aListenerThatWouldRefuseWritesOnlyItsRefusal() throws Exception {
        var seen = new LinkedBlockingQueue<HostHandler.Seen>();
        try (var f = RefusedCarrierTest.fixture(seen)) {
            f.listener.close();
            try (Socket s = new Socket(f.base.getHost(), f.base.getPort())) {
                s.setSoTimeout(3000);
                s.getOutputStream().write(("POST /z HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
                        + RefusedCarrierTest.chunked(RefusedCarrierTest.GARBAGE)).getBytes(StandardCharsets.ISO_8859_1));
                s.getOutputStream().flush();
                String got = read(s, "host");
                assertFalse(got.contains(new String(TP, StandardCharsets.ISO_8859_1)), "no parameters: " + got);
            }
        }
    }
}
