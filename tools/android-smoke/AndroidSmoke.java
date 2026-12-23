import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.ListenerLimits;
import io.zmux.DialOptions;
import io.zmux.Preamble;
import io.zmux.LogSink;
import io.zmux.RecordMode;
import io.zmux.Role;
import io.zmux.TlsOptions;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import io.zmux.ZmuxRuntime;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import io.zmux.carrier.Framing;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import io.zmux.seal.ClientConfig;
import io.zmux.seal.Credential;
import io.zmux.seal.Gate;
import io.zmux.seal.HandlePsk;
import io.zmux.seal.KeyAlg;
import io.zmux.seal.KeyId;
import io.zmux.seal.PinAnchor;
import io.zmux.seal.Profile;
import io.zmux.seal.Resolution;
import io.zmux.seal.Seal;
import io.zmux.seal.SecureCarrierException;
import io.zmux.seal.ServerConfig;
import io.zmux.seal.StaticKey;
import java.io.FileInputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.SocketChannel;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

/**
 * Smoke test of zmux on an Android runtime, run by tools/android-smoke/run.sh through app_process: plain TCP, Seal
 * over TCP (BouncyCastle), TLS and Seal over TLS, logging through LogSink to android.util.Log, and the thread count
 * as streams grow. Prints one line per check and "SMOKE PASS" or "SMOKE FAIL" last; exits 0 only on a pass.
 * Args: path of a PKCS#12 key store (password "zmuxsmoke") with the TLS server key, for localhost.
 */
public final class AndroidSmoke {
    private static final String TAG = "zmux-smoke";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final InetSocketAddress ANY = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
    private static final AtomicInteger SINK_LINES = new AtomicInteger();
    private static int failures;

    private AndroidSmoke() {}

    public static void main(String[] args) throws Exception {
        LogSink sink = (level, message, error) -> {
            SINK_LINES.incrementAndGet();
            int priority = switch (level) {
                case DEBUG -> android.util.Log.DEBUG;
                case INFO -> android.util.Log.INFO;
                case WARNING -> android.util.Log.WARN;
                case ERROR -> android.util.Log.ERROR;
            };
            android.util.Log.println(priority, "zmux", error == null ? message : message + "\n" + android.util.Log.getStackTraceString(error));
        };
        ZmuxRuntime.install(ZmuxRuntime.builder().log(sink).build());
        int api = android.os.Build.VERSION.SDK_INT;
        report("runtime", true, "api=" + api + " vm=" + System.getProperty("java.vm.name") + " " + System.getProperty("java.vm.version"));
        Thread watchdog = new Thread(() -> {
            try {
                Thread.sleep(TimeUnit.MINUTES.toMillis(3));
                System.out.println("SMOKE FAIL watchdog: still running after 3 minutes");
                System.exit(2);
            } catch (InterruptedException done) { /* Finished in time. */ }
        }, "smoke-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();

        try (EventLoops loops = EventLoops.create(2)) {
            ZmuxConfig cfg = ZmuxConfig.builder()
                    .runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build())
                    .hooks(io.zmux.Hooks.builder().logger(sink).build()).build();
            check("plain", () -> plain(cfg));
            check("threads", () -> threads(cfg));
            check("seal", () -> seal(cfg));
            check("log", () -> log(sink));
            if (args.length > 0) {
                SSLContext[] server = new SSLContext[1];
                check("tls-keystore", () -> {
                    server[0] = serverContext(args[0]);
                    return args[0];
                });
                if (server[0] != null) {
                    check("tls", () -> belowAlpn(api, () -> tls(cfg, server[0], api)));
                    check("seal-over-tls-sealed", () -> belowAlpn(api, () -> sealOverTls(cfg, server[0], RecordMode.SEALED, api)));
                    check("seal-over-tls-bound", () -> belowAlpn(api, () -> sealOverTls(cfg, server[0], RecordMode.BOUND, api)));
                }
            }
        }
        watchdog.interrupt();
        System.out.println(failures == 0 ? "SMOKE PASS" : "SMOKE FAIL " + failures + " check(s)");
        System.exit(failures == 0 ? 0 : 1);
    }

    /** (a) Plain TCP: a session pair, several streams, echo. */
    private static String plain(ZmuxConfig cfg) throws Exception {
        try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(WAIT).build()).build()).serve(ANY);
             // The socket setup sees each socket before it connects, as binding it to a network needs.
             ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.from(cfg)
                     .withSocketSetup(socket -> socket.setKeepAlive(true))), Role.CLIENT, cfg);
             ZmuxSession s = l.accept(WAIT)) {
            for (int i = 0; i < 4; i++) echo(c, s, 64 * 1024 + i);
            return "4 streams echoed over " + l.localAddress();
        }
    }

    /** (e) Threads follow pipes, not streams: open 200 concurrent streams and compare. */
    private static String threads(ZmuxConfig cfg) throws Exception {
        try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(WAIT).build()).build()).serve(ANY);
             ZmuxSession c = Zmux.start(Zmux.dial(l.localAddress(), DialOptions.from(cfg)), Role.CLIENT, cfg);
             ZmuxSession s = l.accept(WAIT)) {
            echo(c, s, 1024);
            int before = Thread.activeCount();
            List<ZmuxStream> open = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                ZmuxStream st = c.openBi(Preamble.EMPTY, WAIT);
                st.write(java.nio.ByteBuffer.wrap(new byte[] {(byte) i}));
                open.add(st);
            }
            List<ZmuxStream> accepted = new ArrayList<>();
            for (int i = 0; i < 200; i++) accepted.add(s.acceptBi(WAIT));
            int during = Thread.activeCount();
            for (ZmuxStream st : open) st.close();
            for (ZmuxStream st : accepted) st.close();
            String counts = "threads with 1 session: " + before + ", with 200 more open streams: " + during;
            if (during - before > 8) throw new IllegalStateException(counts + " (grew with streams)");
            return counts;
        }
    }

    /** (b) Seal (Profile XXHFS_PSK0_CHACHA, ML-KEM/X25519/ChaCha20 from BouncyCastle) over TCP. */
    private static String seal(ZmuxConfig cfg) throws Exception {
        Sealing k = new Sealing();
        ListenerConfig lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(WAIT).build()).inboundTransform(Seal.server(k.server(null))).build();
        StringBuilder done = new StringBuilder();
        try (ZmuxListener l = Zmux.listener(lc).serve(ANY)) {
            for (Profile p : List.of(Profile.XXHFS_PSK0_CHACHA, Profile.XXHFS_PSK0_AES)) {
                SocketChannel ch = SocketChannel.open(l.localAddress());
                PipeIo io = Seal.establish(PipeChannel.pipe(ch, ch, Framing.BYTE_STREAM, 1 << 16), k.client(p, RecordMode.SEALED))
                        .toCompletableFuture().get(10, TimeUnit.SECONDS);
                try (ZmuxSession c = Zmux.start(io, Role.CLIENT, cfg); ZmuxSession s = l.accept(WAIT)) {
                    echo(c, s, 100_000);
                    done.append(p).append(" peer=").append(Seal.peerOf(io).isPresent()).append(' ');
                }
            }
        }
        return done.toString().trim();
    }

    /** (d) The installed sink reaches logcat; a session's own logger is the same sink. */
    private static String log(LogSink sink) {
        sink.log(LogSink.Level.INFO, "zmux-smoke log line through LogSink", null);
        return "sink lines so far: " + SINK_LINES.get();
    }

    /** A TLS carrier negotiates ALPN, which Android has from API 29: below it the step must fail saying so. */
    private static String belowAlpn(int api, Step step) throws Exception {
        if (api >= 29) return step.run();
        try {
            step.run();
        } catch (Exception e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof UnsupportedOperationException && String.valueOf(t.getMessage()).contains("API 29")) {
                    return "refused as expected below API 29: " + e + " <- " + t.getMessage();
                }
            }
            throw e;
        }
        throw new IllegalStateException("TLS worked below API 29 without ALPN");
    }

    /** (c) Plain TLS carrier. */
    private static String tls(ZmuxConfig cfg, SSLContext server, int api) throws Exception {
        ListenerConfig lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(WAIT).build()).tls(TlsOptions.server(server)).build();
        try (ZmuxListener l = Zmux.listener(lc).serve(ANY)) {
            try (ZmuxSession c = Zmux.start(Zmux.dialTls(l.localAddress(), TlsOptions.client(trustAll(), "localhost"), DialOptions.from(cfg)), Role.CLIENT, cfg);
                 ZmuxSession s = l.accept(WAIT)) {
                echo(c, s, 100_000);
                return "TLS session echoed (api " + api + ")";
            }
        }
    }

    /**
     * (c) Seal over a TLS carrier: SEALED works on every level; BOUND (TLS declared secure on both ends) needs the
     * TLS exporter (API 31), and below it the client must refuse with INVALID_CONFIG before sending anything.
     */
    private static String sealOverTls(ZmuxConfig cfg, SSLContext server, RecordMode mode, int api) throws Exception {
        Sealing k = new Sealing();
        boolean bound = mode == RecordMode.BOUND;
        TlsOptions serverTls = bound ? TlsOptions.server(server).withSecure() : TlsOptions.server(server);
        TlsOptions clientTls = bound ? TlsOptions.client(trustAll(), "localhost").withSecure() : TlsOptions.client(trustAll(), "localhost");
        ListenerConfig lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().handshakeTimeout(WAIT).build()).tls(serverTls)
                .inboundTransform(Seal.server(k.server(mode))).build();
        try (ZmuxListener l = Zmux.listener(lc).serve(ANY)) {
            PipeIo carrier = Zmux.dialTls(l.localAddress(), clientTls, DialOptions.from(cfg));
            PipeIo io;
            try {
                io = Seal.establish(carrier, k.client(Profile.XXHFS_PSK0_CHACHA, mode)).toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException e) {
                PipeChannel.of(carrier).close();
                Throwable cause = e.getCause();
                if (mode == RecordMode.BOUND && api < 31 && cause instanceof SecureCarrierException sce) {
                    return "refused as expected below API 31: " + sce.getMessage();
                }
                throw e;
            }
            if (mode == RecordMode.BOUND && api < 31) throw new IllegalStateException("BOUND established without a TLS exporter");
            try (ZmuxSession c = Zmux.start(io, Role.CLIENT, cfg); ZmuxSession s = l.accept(WAIT)) {
                echo(c, s, 100_000);
                return mode + " over TLS echoed";
            }
        }
    }

    private static void echo(ZmuxSession c, ZmuxSession s, int size) throws Exception {
        byte[] data = new byte[size];
        new Random(size).nextBytes(data);
        Thread peer = new Thread(() -> {
            try (ZmuxStream st = s.acceptBi(WAIT)) {
                byte[] got = st.readToEnd(1 << 20);
                st.write(java.nio.ByteBuffer.wrap(got));
                st.finish();
            } catch (Exception e) {
                System.out.println("  echo peer: " + e);
            }
        }, "smoke-echo");
        peer.start();
        try (ZmuxStream st = c.openBi(Preamble.EMPTY, WAIT)) {
            st.write(java.nio.ByteBuffer.wrap(data));
            st.finish();
            byte[] back = st.readToEnd(1 << 20);
            if (!Arrays.equals(data, back)) throw new IllegalStateException("echo mismatch: " + back.length + " of " + size);
        }
        peer.join(WAIT.toMillis());
    }

    private static SSLContext serverContext(String p12) throws Exception {
        char[] pw = "zmuxsmoke".toCharArray();
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (FileInputStream in = new FileInputStream(p12)) {
            ks.load(in, pw);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, pw);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx;
    }

    /** The smoke server's self-signed certificate is trusted as is; this checks carriers, not PKI. */
    private static SSLContext trustAll() throws Exception {
        TrustManager tm = new X509TrustManager() {
            @Override public void checkClientTrusted(X509Certificate[] chain, String auth) { }
            @Override public void checkServerTrusted(X509Certificate[] chain, String auth) { }
            @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
        };
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, new TrustManager[] {tm}, null);
        return ctx;
    }

    /** One server key and one pre-shared key, as SealTest uses them. */
    private static final class Sealing {
        final HandlePsk hp;
        final StaticKey node;

        Sealing() throws SecureCarrierException {
            hp = HandlePsk.derive(new byte[32], "smoke".getBytes(java.nio.charset.StandardCharsets.UTF_8), null);
            node = StaticKey.generate();
        }

        ServerConfig server(RecordMode allowed) {
            Gate gate = new Gate() {
                @Override public Resolution resolve(byte[] handle, SocketAddress src) {
                    return Arrays.equals(handle, hp.handle()) ? Resolution.of(hp.psk()) : null;
                }
                @Override public Credential credential(byte[] handle, Profile profile, byte[] keyId, SocketAddress src) { return null; }
                @Override public Object commit(io.zmux.seal.CommitRequest request, SocketAddress src) { return "ok"; }
            };
            ServerConfig.Builder b = ServerConfig.builder(gate).staticKey(node);
            if (allowed != null) b.allowRecordMode((carrier, mode, peer) -> mode == allowed);
            return b.build();
        }

        ClientConfig client(Profile p, RecordMode mode) {
            return ClientConfig.builder().anchor(new PinAnchor(KeyId.of(KeyAlg.X25519, node.publicKey())))
                    .psk(hp.handle(), hp.psk()).allowedProfiles(p).mode(mode).handshakeTimeout(WAIT).build();
        }
    }

    private interface Step {
        String run() throws Exception;
    }

    private static void check(String name, Step step) {
        long t0 = System.nanoTime();
        try {
            String detail = step.run();
            report(name, true, detail + " (" + (System.nanoTime() - t0) / 1_000_000 + " ms)");
        } catch (Throwable e) {
            failures++;
            report(name, false, e.toString());
            e.printStackTrace(System.out);
        }
    }

    private static void report(String name, boolean ok, String detail) {
        String line = (ok ? "OK   " : "FAIL ") + name + ": " + detail;
        System.out.println(line);
        android.util.Log.i(TAG, line);
    }
}
