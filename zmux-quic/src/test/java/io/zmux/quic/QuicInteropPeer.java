package io.zmux.quic;

import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.PipeAuth;
import io.zmux.Preamble;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxSession;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The QUIC modes of the scripted test peer: {@code quic-server [n]} serves n sessions, {@code
 * quic-client address} a session, then a second one whose first stream has OPEN_INFO {@code
 * early}. The adapter offers no 0-RTT, so that stream goes after the handshake and the
 * {@code EARLY} line says {@code sent=false}.
 */
public final class QuicInteropPeer {
    private static final byte[] PSK = "zmux interop pre-shared key 0123".getBytes(StandardCharsets.US_ASCII);
    private static final QuicOptions OPTIONS = QuicOptions.builder().streamWindow(2 << 20).lanes(16).build();

    private QuicInteropPeer() {}

    public static void run(String[] args, Consumer<ZmuxSession> script) throws Exception {
        // A last argument "exporter": the join secret from the exporter alone, and KEYS <hex> for each session.
        boolean exporter = args[args.length - 1].equals("exporter");
        try (var loops = EventLoops.create(2)) {
            var builder = ZmuxConfig.builder()
                    .runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                    .multipath(io.zmux.MultipathConfig.builder().steadyAttachments(4).build());
            if (exporter) builder
                    .multipath(io.zmux.MultipathConfig.builder().pipeAuth(PipeAuth.builder().exporter(true).endToEnd(true).build()).build())
                    .security(io.zmux.SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> true).build());
            else builder.multipath(io.zmux.MultipathConfig.builder().pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build());
            var config = builder.build();
            Consumer<ZmuxSession> serve = exporter ? session -> { printKeys(session); script.accept(session); } : script;
            switch (args[0]) {
                case "quic-server" -> server(args.length > 1 && !args[1].equals("exporter") ? Integer.parseInt(args[1]) : 1, config, serve);
                case "quic-client" -> client(args[1], config, serve);
                default -> throw new IllegalArgumentException("unknown mode");
            }
        }
    }

    private static void server(int sessions, ZmuxConfig config, Consumer<ZmuxSession> script) throws Exception {
        TestTls.init();
        try (var listener = io.zmux.Zmux.listener(ListenerConfig.of(config));
             var server = new QuicServer(new InetSocketAddress("127.0.0.1", 0), TestTls.server, OPTIONS, listener)) {
            System.out.println("LISTEN 127.0.0.1:" + server.address().getPort());
            for (int i = 0; i < sessions; i++) {
                ZmuxSession session = listener.accept(Duration.ofSeconds(30));
                if (session == null) throw new IOException("no session");
                script.accept(session);
            }
        }
    }

    private static void client(String address, ZmuxConfig config, Consumer<ZmuxSession> script) throws Exception {
        int split = address.lastIndexOf(':');
        var remote = new InetSocketAddress(address.substring(0, split), Integer.parseInt(address.substring(split + 1)));
        var tls = QuicSslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).applicationProtocols("qmux-02");
        try (var client = new QuicClient(tls, OPTIONS)) {
            script.accept(client.connectAsync(remote, "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS));
            ZmuxSession session = client.connectAsync(remote, "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
            try (var stream = session.openBi(Preamble.builder().openInfo("early".getBytes(StandardCharsets.UTF_8)).build())) {
                stream.write("early-data".getBytes(StandardCharsets.UTF_8));
                stream.finish();
                var reply = new ByteArrayOutputStream();
                var bytes = ByteBuffer.allocate(4096);
                for (int n; (n = stream.read(bytes.clear())) >= 0;) reply.write(bytes.array(), 0, n);
                System.out.println("EARLY sent=false accepted=false reply=" + reply.toString(StandardCharsets.UTF_8));
            }
            script.accept(session);
        }
    }

    /** Prints the exporter value after connect or accept returns an established session. */
    private static void printKeys(ZmuxSession session) {
        try {
            byte[] keys = session.security().exportKeyingMaterial("EXPORTER-interop-app", new byte[0], 16);
            System.out.println("KEYS " + java.util.HexFormat.of().formatHex(keys));
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }
}
