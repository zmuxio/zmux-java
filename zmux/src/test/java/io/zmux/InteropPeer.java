package io.zmux;

import io.zmux.helper.PacketStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Scripted test peer; command contract is shared with zmux-rs/interop/peer. No wire parser.
 * The quic- modes run io.zmux.quic.QuicInteropPeer, of the QUIC module's test classes, and the wss- modes
 * io.zmux.http.WssInteropPeer, of the HTTP module's, with this peer's script; the tls- and seal- modes are
 * {@link CarrierInteropPeer}.
 */
public final class InteropPeer {
    private static final byte[] PSK = "zmux interop pre-shared key 0123".getBytes(StandardCharsets.US_ASCII);
    private InteropPeer() {}
    public static void main(String[] args) throws Exception {
        if (args.length < 1) throw new IllegalArgumentException("server|client|mp-server|mp-client [address] | quic-server [sessions] [exporter] | quic-client address [exporter] | tls-server | tls-client|tls-split-client address | wss-server | wss-client address | seal-server profiles [address] | seal-client address profile");
        Thread watchdog = Thread.ofPlatform().daemon(true).start(() -> {
            try { Thread.sleep(Duration.ofSeconds(90)); Runtime.getRuntime().halt(124); }
            catch (InterruptedException expected) { /* completed */ }
        });
        try { run(args); } finally { watchdog.interrupt(); }
    }
    private static InetSocketAddress address(String text) {
        int split = text.lastIndexOf(':');
        return new InetSocketAddress(text.substring(0, split), Integer.parseInt(text.substring(split + 1)));
    }
    /** The QUIC drivers' contract: close replies "closing", whose FIN goes before the close that could overtake it. */
    private static volatile boolean closeReply;
    private static void delegate(String peerClass, String[] args) throws Exception {
        java.util.function.Consumer<ZmuxSession> script = session -> {
            try { serve(session, null); } catch (RuntimeException | Error e) { throw e; } catch (Exception e) { throw new IllegalStateException(e); }
        };
        try {
            Class.forName(peerClass).getMethod("run", String[].class, java.util.function.Consumer.class).invoke(null, args, script);
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }
    private static void run(String[] args) throws Exception {
        // The modes of the other modules' test classes: QUIC, and WebSocket over TLS (zmux-http).
        if (args[0].startsWith("quic-")) { closeReply = true; delegate("io.zmux.quic.QuicInteropPeer", args); return; }
        if (args[0].startsWith("wss-")) { delegate("io.zmux.http.WssInteropPeer", args); return; }
        if (args[0].startsWith("tls-") || args[0].startsWith("seal-")) { CarrierInteropPeer.run(args); return; }
        boolean mp = args[0].startsWith("mp-");
        String mode = mp ? args[0].substring(3) : args[0];
        if (!List.of("server", "client").contains(mode)) throw new IllegalArgumentException("unknown mode");
        var remote = address(args.length > 1 ? args[1] : "127.0.0.1:0");
        try (var loops = EventLoops.create(2)) {
            var builder = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).maxIncomingUniStreams(16);
            if (mp) builder.multipath(builder.multipath().toBuilder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build());
            var config = builder.build();
            try (var endpoint = mode.equals("server") ? Zmux.listener(ListenerConfig.of(config)).serve(remote) : Zmux.listener(ListenerConfig.of(config))) {
                ZmuxSession session;
                if (mode.equals("server")) {
                    var bound = endpoint.localAddress(); System.out.println("LISTEN " + bound.getHostString() + ":" + bound.getPort());
                    session = endpoint.accept(Duration.ofSeconds(20));
                    if (session == null) throw new IOException("no session");
                } else {
                    session = endpoint.open(DialOptions.tcp(remote), Role.CLIENT);
                    if (mp) session.addPipe(Zmux.dial(remote, DialOptions.DEFAULT), PipeOptions.defaults());
                }
                serve(session, null);
            }
        }
    }
    /**
     * Answers the script on session until it closes, then closes it; prints ESTABLISHED first, and
     * runs afterEstablished (if any) once that line is out.
     */
    static void serve(ZmuxSession session, java.util.function.Consumer<ZmuxSession> afterEstablished) throws Exception {
        try (session; var jobs = Executors.newVirtualThreadPerTaskExecutor()) {
            System.out.println("ESTABLISHED");
            if (afterEstablished != null) afterEstablished.accept(session);
            var failure = new AtomicReference<Throwable>();
            submit(session, jobs, failure, () -> {
                try { while (true) { var stream = session.acceptBi(); submit(session, jobs, failure, () -> handle(session, stream)); } }
                catch (IOException closed) { if (!(closed instanceof SessionClosedException)) throw closed; }
            });
            submit(session, jobs, failure, () -> {
                try {
                    while (true) {
                        var stream = session.acceptUni();
                        submit(session, jobs, failure, () -> {
                            try (stream; var output = session.openUni(Preamble.EMPTY)) {
                                output.write(read(stream)); output.finish();
                            }
                        });
                    }
                } catch (IOException closed) { if (!(closed instanceof SessionClosedException)) throw closed; }
            });
            submit(session, jobs, failure, () -> {
                try { while (true) session.datagrams().trySendDatagram(ByteBuffer.wrap(session.datagrams().receiveDatagram()), DatagramSendOptions.INHERIT); }
                catch (IOException closed) { if (!(closed instanceof SessionClosedException)) throw closed; }
            });
            var error = session.awaitClosed(); System.out.println("CLOSED " + error.message());
            jobs.shutdown();
            if (!jobs.awaitTermination(5, TimeUnit.SECONDS)) throw new IOException("peer workers did not terminate");
            if (failure.get() != null) throw new IOException("scripted peer failed", failure.get());
        }
    }
    private static byte[] read(ZmuxReceiveStream stream) throws IOException {
        var output = new ByteArrayOutputStream(); var bytes = ByteBuffer.allocate(65536);
        for (int n; (n = stream.read(bytes.clear())) >= 0;) output.write(bytes.array(), 0, n);
        return output.toByteArray();
    }
    private static void reply(ZmuxStream stream, String value) throws IOException {
        stream.write(value.getBytes(StandardCharsets.UTF_8)); stream.finish();
    }
    private static void handle(ZmuxSession session, ZmuxStream stream) throws Exception {
        try (stream) {
            String command = stream.preamble().openInfo() == null ? "" : new String(stream.preamble().openInfo(), StandardCharsets.UTF_8);
            String[] parts = command.split(":", 2); String arg = parts.length > 1 ? parts[1] : "";
            switch (parts[0]) {
                case "echo" -> {
                    var buffer = ByteBuffer.allocate(65536);
                    while (stream.read(buffer.clear()) >= 0) stream.write(buffer.flip());
                    stream.finish();
                }
                case "info" -> {
                    // Test adapter observes the core's already-decoded immutable opening metadata.
                    var preamble = stream.st.peerPreamble(); read(stream);
                    reply(stream, "info=" + command + ";prio=" + (preamble != null && preamble.hasPriority()
                            ? preamble.urgency() + "," + preamble.incremental() : "none"));
                }
                case "early" -> {
                    boolean replayable = stream.isReplayable();
                    reply(stream, "early=" + new String(read(stream), StandardCharsets.UTF_8) + ";replayable=" + replayable);
                }
                case "reset" -> {
                    String result;
                    try { read(stream); result = "fin"; }
                    catch (StreamResetException error) { result = "reset=" + error.code(); }
                    reply(stream, result);
                }
                case "stop" -> { stream.stop(Long.parseLong(arg)); reply(stream, "stopped"); }
                case "sendreset" -> { byte[] bytes = new byte[1000]; java.util.Arrays.fill(bytes, (byte) 7); stream.write(bytes); Thread.sleep(20); stream.reset(Long.parseLong(arg)); read(stream); }
                case "open-bidi" -> {
                    try (var back = session.openBi(Preamble.builder().openInfo("back".getBytes(StandardCharsets.UTF_8)).build())) {
                        back.write(arg.getBytes(StandardCharsets.UTF_8)); back.finish();
                        reply(stream, "opened=" + new String(read(back), StandardCharsets.UTF_8));
                    }
                }
                case "open-uni" -> {
                    try (var back = session.openUni(Preamble.EMPTY)) { back.write(arg.getBytes(StandardCharsets.UTF_8)); back.finish(); }
                    reply(stream, "sent");
                }
                case "dgram" -> {
                    int count = Integer.parseInt(arg);
                    for (int i = 0; i < count; i++) { var value = stream.receiveDatagram(); stream.trySendDatagram(value.context() + 1, ByteBuffer.wrap(value.payload()), DatagramSendOptions.INHERIT); }
                    read(stream); reply(stream, "dgram-done");
                }
                case "packets" -> {
                    var policy = arg.equals("stream") ? PacketStream.SendPolicy.STREAM_ONLY : PacketStream.SendPolicy.PREFER_DATAGRAM;
                    var packets = PacketStream.wrap(stream, new PacketStream.Options(policy, 1 << 20));
                    try {
                        for (StreamDatagram packet; (packet = packets.receivePacket()) != null;) packets.sendPacket(packet.context(), ByteBuffer.wrap(packet.payload()), DatagramSendOptions.INHERIT);
                        packets.finishAsync().get(10, TimeUnit.SECONDS);
                    } catch (PacketErrorException malformed) { /* the packet stream reset and stopped the stream */ }
                    finally { packets.close(); }
                }
                case "packets-bad" -> {
                    // Type 0, Length 10, Context ID 0 and one byte of the payload.
                    stream.write(new byte[] {0x00, 0x0a, 0x00, (byte) 0xab}); stream.finish();
                    String result;
                    try { read(stream); result = "fin"; }
                    catch (StreamResetException error) { result = Long.toString(error.code()); }
                    try (var back = session.openUni(Preamble.EMPTY)) { back.write(("packet-error=" + result).getBytes(StandardCharsets.UTF_8)); back.finish(); }
                }
                case "schedule" -> { if (!arg.equals("round-robin")) throw new IOException("unknown policy"); session.tuning().setScheduler(Direction.OUTBOUND, Scheduler.SPREAD_ROUND_ROBIN); reply(stream, "scheduled"); }
                case "drop-bootstrap" -> { session.pipes().stream().filter(p -> p.id().value() == 0).findFirst().orElseThrow().abort(); reply(stream, "dropped"); }
                case "goaway" -> { session.run(op -> { session.core.shutdown(Long.parseLong(arg), null); return true; }); read(stream); reply(stream, "draining"); }
                case "tail" -> System.out.println("TAIL " + read(stream).length); // all before the peer's close
                case "close-tail" -> {
                    // Writes the bytes on a new stream and closes with the code at once.
                    String[] close = arg.split(":", 2); read(stream);
                    try (var tail = session.openBi(Preamble.EMPTY)) {
                        tail.write(new byte[close.length > 1 ? Integer.parseInt(close[1]) : 0]); tail.finish();
                        session.close(Long.parseLong(close[0]), "");
                    }
                }
                case "close" -> {
                    String[] close = arg.split(":", 2); read(stream);
                    if (closeReply) { reply(stream, "closing"); Thread.sleep(50); }
                    session.abort(Long.parseLong(close[0]), close.length > 1 ? close[1] : "");
                    try { session.closed().get(3, java.util.concurrent.TimeUnit.SECONDS); } catch (Exception ended) { /* the abort hands over in the background */ }
                }
                default -> reply(stream, "unknown=" + command);
            }
        }
    }
    @FunctionalInterface private interface Work { void run() throws Exception; }
    private static void submit(ZmuxSession session, ExecutorService jobs, AtomicReference<Throwable> failure, Work work) {
        jobs.execute(() -> {
            try { work.run(); }
            catch (SessionClosedException expected) { /* pending operations end with the session */ }
            catch (Throwable error) {
                if (failure.compareAndSet(null, error))
                    System.getLogger(InteropPeer.class.getName()).log(System.Logger.Level.ERROR, "scripted peer failed", error);
                session.abort(1, "scripted peer failed");
            }
        });
    }
}
