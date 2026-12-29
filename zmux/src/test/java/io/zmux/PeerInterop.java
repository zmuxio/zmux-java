package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.helper.PacketStream;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Explicit selection only: requires a real scripted peer, never silently skips. */
@Timeout(120)
class PeerInterop {
    static final byte[] PSK = "zmux interop pre-shared key 0123".getBytes(StandardCharsets.US_ASCII);
    private static final int MIN_SPREAD_BYTES = 1 << 20;
    static InetSocketAddress address(String text) {
        int split = text.lastIndexOf(':'); return new InetSocketAddress(text.substring(0, split), Integer.parseInt(text.substring(split + 1)));
    }
    static <T> T get(Future<T> task) throws Exception { return task.get(20, TimeUnit.SECONDS); }
    static byte[] read(ZmuxReceiveStream stream) throws Exception {
        var out = new ByteArrayOutputStream();
        for (Chunk chunk; (chunk = get(stream.readChunkAsync(65536))) != null;) {
            try (Chunk owned = chunk) { out.writeBytes(owned.copy()); }
        }
        return out.toByteArray();
    }
    static String command(ZmuxSession session, String command, byte[] body) throws Exception {
        try (var stream = get(session.openBiAsync(Preamble.builder().openInfo(command.getBytes(StandardCharsets.UTF_8)).build()))) {
            var writing = stream.writeAsync(ByteBuffer.wrap(body)); var fin = stream.finishAsync();
            String result = new String(read(stream), StandardCharsets.UTF_8); get(writing); get(fin); return result;
        }
    }
    static void echo(ZmuxSession session, int size, int seed) throws Exception {
        byte[] bytes = new byte[size]; new Random(seed).nextBytes(bytes);
        try (var stream = get(session.openBiAsync(Preamble.builder().openInfo("echo".getBytes(StandardCharsets.UTF_8)).build()))) {
            var writing = stream.writeAsync(ByteBuffer.wrap(bytes)); var fin = stream.finishAsync();
            assertArrayEquals(bytes, read(stream)); get(writing); get(fin);
        }
    }
    /** Packet streams (EXTENSIONS.md Section 12) against the peer's packets commands. */
    static void packets(ZmuxSession session) throws Exception {
        var options = new PacketStream.Options(PacketStream.SendPolicy.PREFER_DATAGRAM, 1 << 20);
        // Small packets as datagrams, two above the largest datagram as capsules, Context IDs 0 and 5.
        try (var stream = session.openBi(Preamble.builder().openInfo("packets".getBytes(StandardCharsets.UTF_8)).build())) {
            var packets = PacketStream.wrap(stream, options);
            int large = stream.maxDatagramPayload(5) + 100;
            var small = new HashSet<String>(); var big = new HashSet<String>();
            for (int i = 0; i < 8; i++) { long context = 5L * (i % 2); String payload = "small-" + i; small.add(context + "/" + payload); packets.sendPacket(context, ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)), DatagramSendOptions.INHERIT); }
            for (int i = 0; i < 2; i++) { long context = 5L * i; String payload = String.valueOf((char) ('A' + i)).repeat(large + i); big.add(context + "/" + payload); packets.sendPacket(context, ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)), DatagramSendOptions.INHERIT); }
            assertEquals(8, packets.stats().sentAsDatagrams()); assertEquals(2, packets.stats().sentAsCapsules());
            // FIN may take a faster pipe. Use the echoes as the application delivery barrier.
            for (int i = 0; i < 10; i++) {
                var packet = packets.receivePacket(Duration.ofSeconds(10));
                assertNotNull(packet);
                String key = packet.context() + "/" + new String(packet.payload(), StandardCharsets.UTF_8);
                if (big.remove(key)) continue;
                assertTrue(small.remove(key), "unexpected packet of " + packet.payload().length + " bytes");
            }
            assertTrue(big.isEmpty(), "capsule packets lost");
            assertTrue(small.isEmpty(), () -> "datagram packets lost: " + packets.stats());
            assertTrue(packets.stats().receivedAsDatagrams() == 8 && packets.stats().receivedAsCapsules() == 2, packets.stats().toString());
            packets.finishAsync().get(10, TimeUnit.SECONDS);
            assertNull(packets.receivePacket(Duration.ofSeconds(10)));
            packets.close();
        }
        // Capsules only, both ways, in order.
        try (var stream = session.openBi(Preamble.builder().openInfo("packets:stream".getBytes(StandardCharsets.UTF_8)).build())) {
            var packets = PacketStream.wrap(stream, new PacketStream.Options(PacketStream.SendPolicy.STREAM_ONLY, 1 << 20));
            int[] sizes = {0, 1, 100, 1500, 20000, 65535};
            for (int i = 0; i < sizes.length; i++) { byte[] bytes = new byte[sizes[i]]; Arrays.fill(bytes, (byte) i); packets.sendPacket(5L * (i % 2), ByteBuffer.wrap(bytes), DatagramSendOptions.INHERIT); }
            packets.finishAsync().get(10, TimeUnit.SECONDS);
            for (int i = 0; i < sizes.length; i++) {
                var packet = packets.receivePacket(Duration.ofSeconds(10)); assertNotNull(packet);
                byte[] bytes = new byte[sizes[i]]; Arrays.fill(bytes, (byte) i);
                assertEquals(5L * (i % 2), packet.context()); assertArrayEquals(bytes, packet.payload());
            }
            assertNull(packets.receivePacket(Duration.ofSeconds(10)));
            assertEquals(0, packets.stats().receivedAsDatagrams());
            packets.close();
        }
        // A truncated capsule then FIN: the peer ends the stream with ZMUX_PACKET_ERROR.
        try (var stream = session.openBi(Preamble.builder().openInfo("packets".getBytes(StandardCharsets.UTF_8)).build())) {
            stream.write(new byte[] {0x00, 0x0a, 0x00, (byte) 0xab}); stream.finish();
            var failure = assertThrows(ExecutionException.class, () -> read(stream));
            assertEquals(PacketStream.PACKET_ERROR, assertInstanceOf(StreamResetException.class, failure.getCause()).code());
        }
        // The peer writes one: this side ends the stream, and the peer reports the code it saw.
        var report = session.acceptUniAsync().orTimeout(10, TimeUnit.SECONDS);
        try (var stream = session.openBi(Preamble.builder().openInfo("packets-bad".getBytes(StandardCharsets.UTF_8)).build())) {
            stream.pinId(); var packets = PacketStream.wrap(stream, options);
            assertThrows(PacketErrorException.class, () -> packets.receivePacket(Duration.ofSeconds(10)));
            try (var back = get(report)) { assertEquals("packet-error=" + PacketStream.PACKET_ERROR, new String(read(back), StandardCharsets.UTF_8)); }
            packets.close();
        }
    }
    private static void bothReady(ZmuxSession session) throws Exception {
        SessionTestSupport.await(session, session.observation()::pipeStats, () -> {
            var pipes = session.observation().pipeStats();
            return pipes.size() == 2 && pipes.stream().allMatch(p -> p.eligible() && p.writable());
        });
    }

    // Round-robin shares only among currently writable pipes. Give each pipe
    // a confirmed turn on the same stream, then echo the rest with both open.
    private static void spreadEcho(ZmuxSession session, int size, int seed) throws Exception {
        byte[] bytes = new byte[size];
        new Random(seed).nextBytes(bytes);
        var pipes = session.pipes();
        assertEquals(2, pipes.size());
        try (var stream = session.openBi(Preamble.builder().openInfo("echo".getBytes(StandardCharsets.UTF_8)).build())) {
            int offset = 0;
            for (int i = 0; i < pipes.size(); i++) {
                var active = pipes.get(i);
                var other = pipes.get(1 - i);
                other.update(PipeUpdate.builder().hold(true).build());
                try {
                    get(other.waitHeld());
                    var before = active.stats().orElseThrow();
                    var writing = stream.writeAsync(ByteBuffer.wrap(bytes, offset, MIN_SPREAD_BYTES));
                    byte[] received = stream.inputStream().readNBytes(MIN_SPREAD_BYTES);
                    get(writing);
                    assertArrayEquals(Arrays.copyOfRange(bytes, offset, offset + MIN_SPREAD_BYTES), received);
                    var after = active.stats().orElseThrow();
                    assertTrue(after.bytesSent() - before.bytesSent() >= MIN_SPREAD_BYTES, after::toString);
                    assertTrue(after.bytesReceived() - before.bytesReceived() >= MIN_SPREAD_BYTES, after::toString);
                    offset += MIN_SPREAD_BYTES;
                } finally {
                    other.update(PipeUpdate.builder().hold(false).build());
                }
                // Do not hold the last serving pipe before the peer has seen the release.
                assertEquals("unheld", command(session, "await-unheld", new byte[0]));
                bothReady(session);
            }
            var writing = stream.writeAsync(ByteBuffer.wrap(bytes, offset, bytes.length - offset));
            var fin = stream.finishAsync();
            assertArrayEquals(Arrays.copyOfRange(bytes, offset, bytes.length), read(stream));
            get(writing);
            get(fin);
        }
    }

    private static void run(boolean initiating, boolean multipath) throws Exception {
        String binary = InteropProcess.required("ZMUX_INTEROP_PEER");
        try (var loops = EventLoops.create(2); var jobs = Executors.newVirtualThreadPerTaskExecutor()) {
            var builder = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true).maxIncomingUniStreams(16);
            if (multipath) {
                // The peer joins in Trusted mode, which an end admits only when told to.
                builder
                        .multipath(builder.multipath().toBuilder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(PSK).endToEnd(true).build()).build())
                        .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> true).build());
                // Every measured byte must come from a scheduled turn, without redundant copies.
                builder.scheduling(builder.scheduling().toBuilder().spreadChunk(MIN_SPREAD_BYTES).redundancy(false).build());
            }
            var config = builder.build();
            try (var endpoint = initiating ? Zmux.listener(ListenerConfig.of(config)) : Zmux.listener(ListenerConfig.of(config)).serve(address("127.0.0.1:0"));
                 var child = initiating ? new InteropProcess(binary, multipath ? "mp-server" : "server", "127.0.0.1:0")
                         : new InteropProcess(binary, multipath ? "mp-client" : "client", endpoint.localAddress().getHostString() + ":" + endpoint.localAddress().getPort())) {
                var target = initiating ? address(child.expect("LISTEN ")) : endpoint.localAddress();
                try (var session = initiating ? endpoint.open(DialOptions.tcp(target), Role.CLIENT) : endpoint.accept(Duration.ofSeconds(15))) {
                    assertNotNull(session); child.expect("ESTABLISHED");
                    assertEquals(multipath, session.info().multipath());
                    if (multipath) {
                        if (initiating) session.addPipe(Zmux.dial(target, DialOptions.DEFAULT), PipeOptions.defaults());
                        bothReady(session);
                        session.tuning().setScheduler(Direction.OUTBOUND, Scheduler.SPREAD_ROUND_ROBIN);
                        spreadEcho(session, 16 << 20, 1);
                        assertEquals("scheduled", command(session, "schedule:round-robin", new byte[0]));
                        spreadEcho(session, 8 << 20, 2);
                        assertEquals("dropped", command(session, "drop-bootstrap", new byte[0]));
                        echo(session, 4 << 20, 3);
                        assertFalse(session.closed().toCompletableFuture().isDone());
                    }
                    var bulk = new ArrayList<Future<?>>();
                    try {
                        for (int i = 0; i < 4; i++) { int seed = i; bulk.add(jobs.submit(() -> { echo(session, 2 << 20, seed); return null; })); }
                        for (var task : bulk) get(task);
                    } finally { for (var task : bulk) if (!task.isDone()) task.cancel(true); }
                    try (var stream = session.openBi(Preamble.builder().openInfo("info".getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.setPeerPriority(new Priority(5, true)); stream.finish();
                        assertEquals("info=info;prio=5,true", new String(read(stream), StandardCharsets.UTF_8));
                    }
                    try (var stream = session.openBi(Preamble.builder().openInfo("reset".getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.write(new byte[] {1}); stream.setReliableBoundary(); stream.reset(77);
                        assertEquals("reset=77", new String(read(stream), StandardCharsets.UTF_8));
                    }
                    try (var stream = session.openBi(Preamble.builder().openInfo("stop:9".getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.pinId(); assertEquals("stopped", new String(read(stream), StandardCharsets.UTF_8));
                        var stopped = assertThrows(StreamStoppedException.class, () -> stream.write(new byte[] {1})); assertEquals(9, stopped.code());
                    }
                    try (var stream = session.openBi(Preamble.builder().openInfo("sendreset:33".getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.finish(); var failure = assertThrows(ExecutionException.class, () -> read(stream));
                        var reset = assertInstanceOf(StreamResetException.class, failure.getCause()); assertEquals(33, reset.code());
                    }
                    var back = jobs.submit(() -> {
                        try (var stream = get(session.acceptBiAsync().orTimeout(10, java.util.concurrent.TimeUnit.SECONDS))) {
                            assertEquals("back", new String(stream.preamble().openInfo(), StandardCharsets.UTF_8));
                            byte[] bytes = read(stream); stream.write(("back:" + new String(bytes, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8)); stream.finish();
                        }
                        return null;
                    });
                    try { assertEquals("opened=back:hello", command(session, "open-bidi:hello", new byte[0])); get(back); }
                    finally { if (!back.isDone()) back.cancel(true); }
                    var uni = session.acceptUniAsync().orTimeout(10, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals("sent", command(session, "open-uni:uni", new byte[0]));
                    try (var stream = get(uni)) { assertArrayEquals("uni".getBytes(StandardCharsets.UTF_8), read(stream)); }
                    var returned = session.acceptUniAsync().orTimeout(10, java.util.concurrent.TimeUnit.SECONDS);
                    try (var stream = get(session.openUniAsync(Preamble.EMPTY))) { get(stream.writeAsync(ByteBuffer.wrap(new byte[] {4, 5}))); get(stream.finishAsync()); }
                    try (var stream = get(returned)) { assertArrayEquals(new byte[] {4, 5}, read(stream)); }
                    session.datagrams().trySendDatagram(ByteBuffer.wrap(new byte[] {3}), DatagramSendOptions.INHERIT); assertArrayEquals(new byte[] {3}, session.datagrams().receiveDatagram());
                    try (var stream = session.openBi(Preamble.builder().openInfo("dgram:1".getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.pinId(); stream.trySendDatagram(4, ByteBuffer.wrap(new byte[] {7}), DatagramSendOptions.INHERIT);
                        var value = stream.receiveDatagram(); assertEquals(5, value.context()); assertArrayEquals(new byte[] {7}, value.payload());
                        stream.finish(); assertEquals("dgram-done", new String(read(stream), StandardCharsets.UTF_8));
                    }
                    packets(session);
                    // Multipath: the peer writes a tail and closes at once; its close must not overtake the tail on another pipe.
                    String close = multipath ? "close-tail:42:" + TAIL : "close:42:bye";
                    try (var stream = session.openBi(Preamble.builder().openInfo(close.getBytes(StandardCharsets.UTF_8)).build())) {
                        stream.finish();
                    }
                    if (multipath) try (var tail = session.acceptBi(Duration.ofSeconds(10))) { assertEquals(TAIL, read(tail).length); }
                    var closed = assertInstanceOf(SessionError.ApplicationClosed.class, session.awaitClosed());
                    assertEquals(42, closed.code()); assertEquals(multipath ? "" : "bye", closed.reason()); assertTrue(closed.remote());
                    child.expect("CLOSED"); child.awaitExit();
                }
            }
            Leaks.none(loops, () -> io.zmux.internal.diag.Diagnostics.outstandingTrace(loops));
        }
    }
    private static final int TAIL = 256 << 10;
    @Test void javaInitiates() throws Exception { run(true, false); }
    @Test void javaAccepts() throws Exception { run(false, false); }
    @Test void javaInitiatesMultipath() throws Exception { run(true, true); }
    @Test void javaAcceptsMultipath() throws Exception { run(false, true); }
}
