package io.zmux.internal.platform;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

/**
 * TLS application protocol negotiation (ALPN) through {@link SSLParameters}, which Android has from API 29 (with
 * TLS 1.3, which a TLS carrier needs anyway). Below that, asking for a protocol fails with a clear message, and the
 * negotiated protocol reads as none. tools/android-api-check.py allows this class API 29.
 */
public final class Alpn {
    private Alpn() {}

    /** What every TLS entry point throws on a platform without ALPN. */
    public static final class Unsupported extends UnsupportedOperationException {
        @java.io.Serial private static final long serialVersionUID = 1L;

        Unsupported(Throwable cause) {
            super("TLS ALPN needs Android 10 (API 29) or newer", cause);
        }
    }

    private static volatile boolean unsupportedForTest;

    /** Test hook: makes {@link #require()} fail as on a platform without ALPN. */
    public static void simulateUnsupported(boolean on) {
        unsupportedForTest = on;
    }

    /** The one platform check of every TLS path (client or server engine, listener): throws {@link Unsupported} without ALPN. */
    public static void require() {
        try {
            if (unsupportedForTest) throw new NoSuchMethodError("SSLParameters.setApplicationProtocols");
            new SSLParameters().setApplicationProtocols(new String[0]);
        } catch (NoSuchMethodError old) {
            throw new Unsupported(old);
        }
    }

    /** Offers protocols (after {@link #require()}). */
    public static void offer(SSLParameters p, String[] protocols) {
        require();
        if (protocols.length == 0) return;
        p.setApplicationProtocols(protocols);
    }

    /** The negotiated protocol, or "" when none. */
    public static String negotiated(SSLEngine engine) {
        try {
            String p = engine.getApplicationProtocol();
            return p == null ? "" : p;
        } catch (NoSuchMethodError old) {
            return "";
        }
    }
}
