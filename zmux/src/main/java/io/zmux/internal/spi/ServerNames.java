package io.zmux.internal.spi;

import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIMatcher;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.StandardConstants;

/**
 * The server name (SNI) of a TLS handshake. A server reads it out of the ClientHello ({@link #watch}): its session
 * cannot tell it, since a resumed TLS 1.3 session keeps the name of the handshake that made it, whatever name the
 * resuming client asks for. With a matcher the engine also resumes no session of another name.
 */
public final class ServerNames {
    private ServerNames() {}

    /** Makes the server engine, before its handshake, keep the name its client asks for. The engine's own matchers still decide which to refuse. */
    public static void watch(SSLEngine engine) {
        var parameters = engine.getSSLParameters();
        var matchers = new ArrayList<SNIMatcher>();
        SNIMatcher own = null;
        if (parameters.getSNIMatchers() != null) {
            for (var matcher : parameters.getSNIMatchers()) {
                if (matcher.getType() == StandardConstants.SNI_HOST_NAME) own = matcher;
                else matchers.add(matcher);
            }
        }
        matchers.add(new Asked(own)); // at most one matcher of each type
        parameters.setSNIMatchers(matchers);
        engine.setSSLParameters(parameters);
    }

    /**
     * The host name a client engine sends, or the one a server engine's client asked for, once the handshake completed;
     * "" without one. An engine made without {@link #watch} answers from its session.
     */
    public static String of(SSLEngine engine) {
        var parameters = engine.getSSLParameters();
        if (engine.getUseClientMode()) return host(parameters.getServerNames());
        var matchers = parameters.getSNIMatchers();
        if (matchers != null) for (var matcher : matchers) if (matcher instanceof Asked asked) return asked.host;
        return engine.getSession() instanceof ExtendedSSLSession session ? host(session.getRequestedServerNames()) : "";
    }

    private static String host(List<SNIServerName> names) {
        if (names != null) for (var name : names) if (name instanceof SNIHostName host) return host.getAsciiName();
        return "";
    }

    private static final class Asked extends SNIMatcher {
        /** Written by the handshake, whose completion precedes every read. */
        private String host = "";

        /** The engine's own; null accepts any name. */
        private final SNIMatcher own;

        Asked(SNIMatcher own) {
            super(StandardConstants.SNI_HOST_NAME);
            this.own = own;
        }

        @Override public boolean matches(SNIServerName name) {
            if (name instanceof SNIHostName asked) host = asked.getAsciiName();
            return own == null || own.matches(name);
        }
    }
}
