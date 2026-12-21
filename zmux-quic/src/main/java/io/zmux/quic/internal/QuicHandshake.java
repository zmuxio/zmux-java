package io.zmux.quic.internal;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.ssl.SniCompletionEvent;
import io.netty.util.AttributeKey;
import io.zmux.Admission.OuterSecurity;
import io.zmux.quic.QuicExporter;
import io.zmux.quic.QuicOptions;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;

/** What a QUIC handshake tells the admission. */
public final class QuicHandshake {
    private static final AttributeKey<OuterSecurity> STREAM = AttributeKey.valueOf(QuicHandshake.class, "admissionSecurity");

    private QuicHandshake() {}

    public static OuterSecurity security(QuicChannel channel) {
        var engine = channel == null ? null : channel.sslEngine();
        if (engine == null || !"TLSv1.3".equals(engine.getSession().getProtocol())) return OuterSecurity.EARLY_DATA;
        var status = engine.getHandshakeStatus();
        return status == HandshakeStatus.FINISHED || status == HandshakeStatus.NOT_HANDSHAKING
                ? OuterSecurity.QUIC : OuterSecurity.EARLY_DATA;
    }

    /** Remembers the evidence at the first delivery of a stream, before it can wait for the handshake. */
    public static OuterSecurity observe(QuicStreamChannel stream) {
        var value = stream.attr(STREAM);
        var earlier = value.get();
        if (earlier != null) return earlier;
        var current = security(stream.parent());
        return value.compareAndSet(null, current) ? current : value.get();
    }

    private static final AttributeKey<String> SERVER_NAME = AttributeKey.valueOf(QuicHandshake.class, "serverName");

    /** The TLS context of a server that zmux binds: no early data, the exporter's key log, and names when options ask for them. */
    public static QuicSslContext serverContext(QuicSslContextBuilder tls, QuicOptions options) {
        tls.earlyData(false).keylog(QuicExporter.KEYLOG);
        var only = new AtomicReference<QuicSslContext>();
        if (options.isServerNames()) tls.sni(name -> only.get());
        var context = tls.build();
        if (context.isClient()) throw new IllegalArgumentException("server TLS builder required");
        only.set(context);
        return context;
    }

    /** Keeps the server name the client asks for in this handshake; on the connection loop, before its activation. */
    public static void watch(QuicChannel connection) {
        if (connection.pipeline().get(ServerName.class) == null) connection.pipeline().addFirst(new ServerName());
    }

    /** The server name this connection's ClientHello asked for; "" without one or when the TLS context maps no names. */
    public static String serverName(QuicChannel connection) {
        String name = connection.attr(SERVER_NAME).get();
        return name == null ? "" : name;
    }

    private static final class ServerName extends ChannelInboundHandlerAdapter {
        @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
            if (event instanceof SniCompletionEvent asked && asked.hostname() != null) ctx.channel().attr(SERVER_NAME).set(asked.hostname());
            ctx.fireUserEventTriggered(event);
        }
    }
}
