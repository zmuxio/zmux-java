package io.zmux;

import io.zmux.helper.Splice;
import io.zmux.helper.SpliceController;
import io.zmux.helper.SpliceEnd;
import io.zmux.helper.SpliceHooks;
import io.zmux.helper.SpliceOptions;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.helper.Limiter;
import io.zmux.helper.Permit;
import io.zmux.helper.PacketStream;
import io.zmux.helper.PacketStream.Options;
import io.zmux.helper.PacketStream.SendPolicy;
import io.zmux.hosttest.Json;
import io.zmux.internal.core.PacketSend;
import io.zmux.internal.core.Session.DatagramAdmission;
import io.zmux.internal.core.Waiter;
import io.zmux.internal.loop.Operation;
import io.zmux.testutil.SpecFixtures;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60)
class PacketStreamTest {
    static final Preamble HELLO = Preamble.builder().openInfo(new byte[] {'p'}).build();
    static ZmuxConfig config(EventLoops loops, boolean datagrams) {
        return ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(datagrams).build();
    }
    static ByteBuffer bytes(int n, int seed) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) b[i] = (byte) (i * 31 + seed);
        return ByteBuffer.wrap(b);
    }
    static byte[] array(ByteBuffer b) { byte[] a = new byte[b.remaining()]; b.duplicate().get(a); return a; }

    /** EXTENSIONS.md Section 12 capsule vectors of zmux-spec/fixtures/capsules.json. */
    @Test void capsuleVectorsDecodeAndEncode() throws Exception {
        @SuppressWarnings("unchecked") // parsed JSON: the vector file's schema fixes the type
        var cases = (List<Map<String, Object>>) Json.object(Files.readString(SpecFixtures.root().resolve("fixtures/capsules.json"))).get("cases");
        assertFalse(cases.isEmpty());
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            for (var c : cases) {
                String id = (String) c.get("id");
                byte[] wire = SpecFixtures.hex(c.get("hex"));
                int max = ((Long) c.get("max_payload")).intValue();
                // Parsed JSON: the vector file's schema fixes the type.
                @SuppressWarnings("unchecked") var expected = (List<Map<String, Object>>) c.get("packets");
                Object error = c.get("error");

                ZmuxStream raw = pair.client().openBi(HELLO);
                raw.write(wire); raw.finish();
                var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)), new Options(SendPolicy.STREAM_ONLY, max));
                var got = new ArrayList<StreamDatagram>();
                PacketErrorException failure = null;
                try {
                    for (StreamDatagram p; (p = receiver.receivePacket(Duration.ofSeconds(3))) != null; ) got.add(p);
                } catch (PacketErrorException e) { failure = e; }
                assertEquals(expected.size(), got.size(), id);
                for (int i = 0; i < got.size(); i++) {
                    assertEquals(((Number) expected.get(i).get("context")).longValue(), got.get(i).context(), id);
                    assertArrayEquals(SpecFixtures.hex(expected.get(i).get("payload")), got.get(i).payload(), id);
                }
                assertEquals((Long) c.get("skipped"), receiver.stats().capsulesSkipped(), id);
                if (error == null) assertNull(failure, id);
                else {
                    assertNotNull(failure, id);
                    var reset = assertThrows(StreamResetException.class, () -> SessionTest.readAll(raw), id);
                    assertEquals(PacketStream.PACKET_ERROR, reset.code(), id);
                }
                receiver.close(); raw.close();

                if (Boolean.TRUE.equals(c.get("encode"))) {
                    var sender = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.STREAM_ONLY, max));
                    for (var p : expected) sender.sendPacket(((Number) p.get("context")).longValue(), ByteBuffer.wrap(SpecFixtures.hex(p.get("payload"))), DatagramSendOptions.INHERIT);
                    sender.close();
                    try (var peer = pair.server().acceptBi(Duration.ofSeconds(3))) {
                        assertEquals(HexFormat.of().formatHex(wire), HexFormat.of().formatHex(SessionTest.readAll(peer)), id);
                    }
                }
            }
        }
    }

    /** finishAsync is a half-close: the FIN follows the queued capsules and the reply is still received. */
    @Test void finishKeepsReceiving() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, true))) {
            var client = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.STREAM_ONLY, 1 << 16));
            var queued = client.sendPacketAsync(3, bytes(40000, 1), DatagramSendOptions.INHERIT);
            client.finishAsync().get(5, TimeUnit.SECONDS);
            queued.get(5, TimeUnit.SECONDS);
            var server = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)), new Options(SendPolicy.STREAM_ONLY, 1 << 16));
            var got = server.receivePacket(Duration.ofSeconds(3));
            assertEquals(3, got.context()); assertArrayEquals(array(bytes(40000, 1)), got.payload());
            assertNull(server.receivePacket(Duration.ofSeconds(3)));
            server.sendPacket(4, bytes(10, 2), DatagramSendOptions.INHERIT); server.close();
            var reply = client.receivePacket(Duration.ofSeconds(3));
            assertEquals(4, reply.context()); assertArrayEquals(array(bytes(10, 2)), reply.payload());
            assertNull(client.receivePacket(Duration.ofSeconds(3)));
            client.close();
        }
    }

    @ParameterizedTest
    @EnumSource(value = SendPolicy.class, names = {"STREAM_ONLY", "PREFER_DATAGRAM"})
    void budgetRefusalsAreCountedOnceForOwnerAndStaging(SendPolicy policy) throws Exception {
        var budget = MemoryBudget.unlimited();
        try (var loops = EventLoops.create(2);
             var pair = Pair.memory(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build())
                             .enableDatagrams(true).memoryBudget(budget).build(),
                     config(loops, true), io.zmux.carrier.Framing.BYTE_STREAM);
             var stream = pair.client().openBi()) {
            var client = pair.client();
            budget.setLimit(budget.used());
            int size = Math.toIntExact(budget.limit()) + 1;
            var payload = ByteBuffer.allocate(size);
            try (var packets = PacketStream.wrap(stream, new Options(policy, size))) {
                assertEquals(0, client.stats().packetResourceRefusals());
                assertThrows(MemoryBudgetException.class,
                        () -> packets.sendPacket(0, payload, DatagramSendOptions.INHERIT, Duration.ofSeconds(3)));
                // The sender can wake before the owner publishes its counters for this round.
                SessionTestSupport.await(client, () -> client.stats().packetResourceRefusals() > 0);
                assertEquals(1, client.stats().packetResourceRefusals());

                assertThrows(MemoryBudgetException.class, () -> packets.trySendPacket(0, payload));
                SessionTestSupport.await(client, () -> client.stats().packetResourceRefusals() > 1);
                assertEquals(2, client.stats().packetResourceRefusals());
                assertEquals(0, payload.position());
            }
        }
    }

    @Test void policiesChooseTheFormAtEachSend() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, true))) {
            ZmuxStream underlying = pair.client().openBi(HELLO); underlying.flush();
            var prefer = PacketStream.wrap(underlying);
            var peer = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            int mtu = underlying.maxDatagramPayload(9);
            assertTrue(mtu > 1000 && mtu < 65535);
            prefer.sendPacket(9, bytes(100, 1), DatagramSendOptions.INHERIT);
            prefer.sendPacket(9, bytes(mtu + 1, 2), DatagramSendOptions.INHERIT); // Above the datagram limit: a capsule.
            var first = new ArrayList<StreamDatagram>();
            first.add(peer.receivePacket(Duration.ofSeconds(3))); first.add(peer.receivePacket(Duration.ofSeconds(3)));
            first.sort((x, y) -> Integer.compare(x.payload().length, y.payload().length));
            assertEquals(9, first.getFirst().context()); assertArrayEquals(array(bytes(100, 1)), first.getFirst().payload());
            assertArrayEquals(array(bytes(mtu + 1, 2)), first.get(1).payload());
            assertEquals(1, prefer.stats().sentAsDatagrams()); assertEquals(1, prefer.stats().sentAsCapsules());
            assertEquals(1, peer.stats().receivedAsDatagrams()); assertEquals(1, peer.stats().receivedAsCapsules());
            assertThrows(IllegalArgumentException.class, () -> prefer.sendPacket(0, ByteBuffer.allocate(PacketStream.DEFAULT_MAX_PACKET + 1), DatagramSendOptions.INHERIT));
            prefer.close();
            assertNull(peer.receivePacket(Duration.ofSeconds(3)));
            peer.close();

            var only = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.STREAM_ONLY, PacketStream.DEFAULT_MAX_PACKET));
            var onlyPeer = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            for (int i = 0; i < 20; i++) only.sendPacket(i, bytes(10, i), DatagramSendOptions.INHERIT);
            for (int i = 0; i < 20; i++) assertEquals(i, onlyPeer.receivePacket(Duration.ofSeconds(3)).context(), "capsules stay in order");
            assertEquals(20, only.stats().sentAsCapsules()); assertEquals(0, only.stats().sentAsDatagrams());
            only.close(); onlyPeer.close();

            var datagrams = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.DATAGRAM_ONLY, PacketStream.DEFAULT_MAX_PACKET));
            var datagramPeer = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            datagrams.sendPacket(3, bytes(50, 3), DatagramSendOptions.INHERIT);
            assertEquals(3, datagramPeer.receivePacket(Duration.ofSeconds(3)).context());
            ByteBuffer big = bytes(mtu + 1, 4);
            assertThrows(DatagramTooLargeException.class, () -> datagrams.sendPacket(9, big, DatagramSendOptions.INHERIT));
            assertEquals(mtu + 1, big.remaining(), "a refused packet is not consumed");
            assertEquals(1, datagrams.stats().droppedTooLarge()); assertEquals(1, datagrams.stats().dropped());
            datagrams.close(); datagramPeer.close();
        }
    }

    @Test void limiterRefusalDropsWithoutACapsule() throws Exception {
        Limiter refuse = new Limiter() {
            @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(max); }
            @Override public long tryAcquire(long min, long max) { return 0; }
            @Override public void refund(long n) {}
        };
        try (EventLoops loops = EventLoops.create(2);
             var pair = Pair.memory(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                     .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(refuse, null)).build()).build())) {
            var s = PacketStream.open(pair.client(), HELLO, Options.defaults());
            var peer = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            assertEquals(DatagramDroppedException.Reason.LIMITER,
                    assertThrows(DatagramDroppedException.class, () -> s.sendPacket(0, ByteBuffer.wrap(new byte[] {1}), DatagramSendOptions.INHERIT)).reason());
            assertEquals(1, s.stats().droppedLimited()); assertEquals(0, s.stats().sentAsCapsules());
            s.close();
            assertNull(peer.receivePacket(Duration.ofSeconds(3)), "nothing went as a capsule");
            peer.close();
        }
    }

    @Test void idleWriterNeverReservesCapsuleRoom() throws Exception {
        try (var loops = EventLoops.create(1)) {
            for (int limit : new int[] {4096, 4 << 20}) {
                try (var pair = Pair.memory(ZmuxConfig.builder()
                        .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                        .windows(Windows.builder().sendBuffer(limit).build()).build())) {
                    var raw = pair.client().openBi(HELLO);
                    raw.flush();
                    var peer = pair.server().acceptBi(Duration.ofSeconds(5));
                    var session = pair.client();
                    assertEquals(0L, session.run(op -> {
                        for (int i = 0; i < 64; i++) session.driver.lanes.flushSending(raw.st);
                        return session.core.sending().leased(raw.st);
                    }));
                    var options = new Options(SendPolicy.STREAM_ONLY, 128 << 10);
                    try (var sender = PacketStream.wrap(raw, options); var receiver = PacketStream.wrap(peer, options)) {
                        var payload = bytes(128 << 10, 7);
                        var expected = array(payload);
                        var sent = sender.sendPacketAsync(42, payload, DatagramSendOptions.INHERIT);
                        assertArrayEquals(expected, receiver.receivePacket(Duration.ofSeconds(10)).payload());
                        sent.get(5, TimeUnit.SECONDS);
                        assertEquals(0L, session.run(op -> session.core.sending().leased(raw.st)));
                    }
                }
            }
        }
    }

    @Test void capsuleOnlyRejectsInheritedAndExplicitStrictNativeBeforeWriting() throws Exception {
        try (var loops = EventLoops.create(1); var pair = Pair.memory(config(loops, true))) {
            var st = pair.client().openBi(HELLO);
            st.flush();
            var sender = PacketStream.wrap(st, new Options(SendPolicy.STREAM_ONLY, 100));
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(30)));
            var strict = DatagramSendOptions.builder().carriage(DatagramSendOptions.Carriage.REQUIRE_NATIVE).build();
            var prefer = DatagramSendOptions.builder().carriage(DatagramSendOptions.Carriage.PREFER_NATIVE).build();
            ByteBuffer payload = ByteBuffer.wrap(new byte[] {7});
            assertThrows(IllegalArgumentException.class, () -> sender.sendPacket(0, payload, strict));
            st.setDatagramDefaults(strict);
            var failure = assertThrows(ExecutionException.class, () -> sender.sendPacketAsync(0, payload, DatagramSendOptions.INHERIT).get(30, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertEquals(0, payload.position());
            sender.sendPacketAsync(42, payload, prefer).get(30, TimeUnit.SECONDS);
            assertEquals(42, receiver.receivePacket(Duration.ofSeconds(30)).context());
            assertEquals(1, sender.stats().sentAsCapsules());
            sender.close();
            receiver.close();
        }
    }

    @Test void expiredPacketRefundsOnlyTheGrantAndDoesNotFallBack() throws Exception {
        var taken = new java.util.concurrent.atomic.AtomicLong();
        Limiter half = new Limiter() {
            @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(tryAcquire(min, max)); }
            @Override public long tryAcquire(long min, long max) { long grant = max / 2; taken.addAndGet(grant); return grant; }
            @Override public void refund(long n) { taken.addAndGet(-n); }
        };
        var expiry = DatagramSendOptions.builder().deadline(new DatagramSendOptions.Deadline.After(Duration.ZERO)).build();
        assertEquals(Duration.ofSeconds(Long.MAX_VALUE), new DatagramSendOptions.Deadline.After(Duration.ofSeconds(Long.MAX_VALUE)).ttl());
        try (var loops = EventLoops.create(1);
             var pair = Pair.memory(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(true)
                     .datagram(DatagramConfig.builder().limiter(new io.zmux.helper.DatagramLimiter(half, null)).build()).build())) {
            var sender = PacketStream.open(pair.client(), HELLO, Options.defaults());
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(30)));
            var payload = ByteBuffer.wrap(new byte[] {1, 2, 3, 4});
            var failure = assertThrows(ExecutionException.class, () -> sender.sendPacketAsync(0, payload, expiry).get(30, TimeUnit.SECONDS));
            assertEquals(DatagramDroppedException.Reason.DEADLINE,
                    assertInstanceOf(DatagramDroppedException.class, failure.getCause()).reason());
            assertEquals(0, taken.get());
            assertEquals(0, payload.position());
            assertEquals(1, sender.stats().dropped());
            sender.finishAsync().get(30, TimeUnit.SECONDS);
            assertNull(receiver.receivePacket(Duration.ofSeconds(30)));
            sender.close();
            receiver.close();
        }
    }

    @Test void withoutDatagramsEverythingGoesAsCapsules() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            var s = PacketStream.open(pair.client(), HELLO, Options.defaults());
            var peer = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            for (int i = 0; i < 10; i++) s.sendPacket(i, bytes(1000, i), DatagramSendOptions.INHERIT);
            for (int i = 0; i < 10; i++) {
                var p = peer.receivePacket(Duration.ofSeconds(3));
                assertEquals(i, p.context()); assertArrayEquals(array(bytes(1000, i)), p.payload());
            }
            assertEquals(10, s.stats().sentAsCapsules());
            var datagramOnly = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.DATAGRAM_ONLY, 100));
            assertThrows(NotNegotiatedException.class, () -> datagramOnly.sendPacket(0, ByteBuffer.allocate(1), DatagramSendOptions.INHERIT));
            datagramOnly.abort(0); s.close(); peer.close();
        }
    }

    @Test void oversizedCapsuleResetsAndStopsWithPacketError() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            ZmuxStream raw = pair.client().openBi(HELLO); raw.flush();
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)), new Options(SendPolicy.STREAM_ONLY, 100));
            byte[] header = new byte[8];
            int n = io.zmux.internal.wire.Capsule.putDatagramHeader(header, 0, 0, 101);
            raw.write(header, 0, n); raw.write(new byte[101]);
            assertThrows(PacketErrorException.class, () -> receiver.receivePacket(Duration.ofSeconds(3)));
            assertThrows(PacketErrorException.class, () -> receiver.receivePacket(Duration.ofSeconds(3)), "the error stays");
            var reset = assertThrows(StreamResetException.class, () -> SessionTest.readAll(raw));
            assertEquals(PacketStream.PACKET_ERROR, reset.code());
            var stopped = assertThrows(StreamStoppedException.class, () -> { for (int i = 0; i < 100; i++) { raw.write(new byte[1000]); raw.flush(); } });
            assertEquals(PacketStream.PACKET_ERROR, stopped.code());
            receiver.close(); raw.close();
        }
    }

    @Test void unknownCapsulesAreSkippedBetweenPackets() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            ZmuxStream raw = pair.client().openBi(HELLO); raw.flush();
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)));
            // Type 0x4040 (2-byte), 3 bytes; DATAGRAM context 0x1234 "x"; type 0x21, empty.
            raw.write(HexFormat.of().parseHex("40400361626300035234782100"));
            var p = receiver.receivePacket(Duration.ofSeconds(3));
            assertEquals(0x1234, p.context()); assertArrayEquals(new byte[] {'x'}, p.payload());
            raw.finish();
            assertNull(receiver.receivePacket(Duration.ofSeconds(3)));
            assertEquals(2, receiver.stats().capsulesSkipped());
            receiver.close(); raw.close();
        }
    }

    @Test void bothDirectionsAsyncTimeoutsAndClose() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, true))) {
            var a = PacketStream.open(pair.client(), HELLO, Options.defaults());
            var b = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(3)), new Options(SendPolicy.STREAM_ONLY, PacketStream.DEFAULT_MAX_PACKET));
            assertThrows(java.net.SocketTimeoutException.class, () -> a.receivePacket(Duration.ZERO));
            var pending = a.receivePacketAsync();
            var futures = new ArrayList<CompletableFuture<Void>>();
            for (int i = 0; i < 50; i++) futures.add(b.sendPacketAsync(i, bytes(3000, i), DatagramSendOptions.INHERIT));
            assertEquals(0, pending.get(3, TimeUnit.SECONDS).context());
            for (var f : futures) f.get(3, TimeUnit.SECONDS);
            for (int i = 1; i < 50; i++) {
                var p = a.receivePacket(Duration.ofSeconds(3));
                assertEquals(i, p.context(), "async capsules keep their order"); assertArrayEquals(array(bytes(3000, i)), p.payload());
            }
            a.sendPacket(77, ByteBuffer.wrap(new byte[] {5}), DatagramSendOptions.INHERIT);
            assertEquals(77, b.receivePacketAsync().get(3, TimeUnit.SECONDS).context());
            var cancelled = b.receivePacketAsync(); assertTrue(cancelled.cancel(true));
            a.sendPacket(78, ByteBuffer.wrap(new byte[] {6}), DatagramSendOptions.INHERIT);
            assertEquals(78, b.receivePacket(Duration.ofSeconds(3)).context(), "a cancelled receive takes nothing");
            b.close();
            assertNull(a.receivePacket(Duration.ofSeconds(3)));
            assertNull(a.receivePacketAsync().get(3, TimeUnit.SECONDS));
            a.close(); a.close();
            assertThrows(StreamClosedException.class, () -> a.sendPacket(0, ByteBuffer.allocate(1), DatagramSendOptions.INHERIT));
            assertThrows(StreamClosedException.class, () -> a.receivePacket());
        }
    }

    @Test void concurrentSendersFrameEveryCapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false));
             var tasks = Executors.newVirtualThreadPerTaskExecutor();
             var s = PacketStream.open(pair.client(), HELLO, Options.defaults());
             var peer = PacketStream.wrap(pair.server().acceptBi())) {
            try {
                var all = new ArrayList<Future<?>>();
                for (int t = 0; t < 8; t++) {
                    int sender = t;
                    all.add(tasks.submit(() -> {
                        for (int i = 0; i < 200; i++) {
                            if (i % 2 == 0) s.sendPacket(sender, bytes(500 + i, i), DatagramSendOptions.INHERIT);
                            else s.sendPacketAsync(sender, bytes(500 + i, i), DatagramSendOptions.INHERIT).get();
                        }
                        return null;
                    }));
                }
                var seen = new int[8];
                for (int k = 0; k < 1600; k++) {
                    var p = peer.receivePacket();
                    assertNotNull(p, "premature end of capsules");
                    int i = seen[(int) p.context()]++;
                    assertArrayEquals(array(bytes(500 + i, i)), p.payload());
                }
                for (var f : all) f.get();
                s.finishAsync().get();
                assertNull(peer.receivePacket());
            } finally {
                // If reception stops, writers can be waiting for receive credit.
                tasks.shutdownNow();
            }
        }
    }

    @Test void relayWritesADatagramTheNextHopCannotTakeAsACapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, false))) {
            var endpoint = PacketStream.open(left.client(), HELLO, Options.defaults());
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(30));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var splice = Splice.splicePackets(a, b, SpliceOptions.DEFAULT).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(30)));
            var capsule = bytes(PacketStream.DEFAULT_MAX_PACKET, 9); // Above the datagram limit: a capsule.
            endpoint.sendPacket(1, ByteBuffer.wrap(new byte[] {1, 2, 3}), DatagramSendOptions.INHERIT);
            assertEquals(1, endpoint.stats().sentAsDatagrams());
            var received = destination.receivePacket(Duration.ofSeconds(30));
            assertEquals(1, received.context()); assertArrayEquals(new byte[] {1, 2, 3}, received.payload());
            assertEquals(1, destination.stats().receivedAsCapsules());
            // More than the windows on the way hold: sent while the destination receives.
            var sending = new CompletableFuture<Void>();
            Thread.ofVirtual().start(() -> {
                try {
                    for (int i = 0; i < 20; i++) {
                        endpoint.sendPacket(100 + i, capsule.duplicate(), DatagramSendOptions.INHERIT);
                        endpoint.sendPacket(200 + i, ByteBuffer.wrap(new byte[] {(byte) i}), DatagramSendOptions.INHERIT);
                    }
                    sending.complete(null);
                } catch (Throwable failure) { sending.completeExceptionally(failure); }
            });
            int capsules = 0, small = 0;
            for (int k = 0; k < 40; k++) {
                var p = destination.receivePacket(Duration.ofSeconds(30));
                if (p.context() >= 200) { assertArrayEquals(new byte[] {(byte) (p.context() - 200)}, p.payload()); small++; }
                else { assertArrayEquals(array(capsule), p.payload()); capsules++; }
            }
            assertEquals(20, capsules); assertEquals(20, small);
            sending.get(30, TimeUnit.SECONDS);
            endpoint.close();
            assertNull(destination.receivePacket(Duration.ofSeconds(30)));
            destination.close();
            var result = splice.get(30, TimeUnit.SECONDS);
            assertEquals(new SpliceEnd.Finished(), result.aToB().end());
            assertEquals(3 + 20 + 20L * PacketStream.DEFAULT_MAX_PACKET, result.aToB().datagramBytes(),
                    "converted datagrams and forwarded capsules count their payload as datagrams");
            assertEquals(0, result.aToB().bytes(), "no capsule header counts");
            assertEquals(21, result.aToB().datagramsAsCapsules(), "every datagram went as a capsule");
            assertEquals(0, result.aToB().datagramsDropped());
        }
    }

    @Test void relayResetsANextHopWhenTheSourceEndsInsideACapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, false)); var right = Pair.memory(config(loops, false))) {
            ZmuxStream raw = left.client().openBi(HELLO);
            raw.write(HexFormat.of().parseHex("000300"));
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(30));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var splice = Splice.splicePackets(a, b, SpliceOptions.DEFAULT).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(30)));
            raw.finish();
            var reset = assertThrows(StreamResetException.class, () -> destination.receivePacket(Duration.ofSeconds(30)));
            assertEquals(PacketStream.PACKET_ERROR, reset.code());
            destination.close();
            assertNull(raw.readChunk(1));
            var result = splice.get(30, TimeUnit.SECONDS);
            assertEquals(new SpliceEnd.PacketError(), result.aToB().end());
            assertEquals(new SpliceEnd.Finished(), result.bToA().end());
            raw.close();
        }
    }

    @Test void packetSpliceAcquiresEachWholeCapsuleAndPolicesDatagrams() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, true))) {
            ZmuxStream endpoint = left.client().openBi(HELLO); endpoint.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(30));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var calls = new java.util.concurrent.CopyOnWriteArrayList<long[]>();
            var charged = new java.util.concurrent.atomic.AtomicLong();
            Limiter limiter = new Limiter() {
                @Override public long maxBurstBytes() { return Long.MAX_VALUE; }
                @Override public CompletionStage<Long> acquire(long min, long max) {
                    calls.add(new long[] {min, max}); charged.addAndGet(max); return CompletableFuture.completedFuture(max);
                }
                @Override public long tryAcquire(long min, long max) { calls.add(new long[] {min, max}); charged.addAndGet(max); return max; }
                @Override public void refund(long n) { charged.addAndGet(-n); }
            };
            var splice = Splice.splicePackets(a, b, SpliceOptions.builder().aToB(limiter).build()).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(30)));
            int[] sizes = {100, 0, 3000};
            long expected = 0;
            for (int i = 0; i < sizes.length; i++) {
                ByteBuffer head = ByteBuffer.allocate(io.zmux.internal.wire.Capsule.MAX_DATAGRAM_HEADER);
                io.zmux.internal.wire.Capsule.putDatagramHeader(head, i, sizes[i]); head.flip();
                expected += head.remaining() + sizes[i];
                endpoint.write(head); endpoint.write(bytes(sizes[i], i));
            }
            for (int i = 0; i < sizes.length; i++) {
                var p = destination.receivePacket(Duration.ofSeconds(30));
                assertEquals(i, p.context()); assertEquals(bytes(sizes[i], i), ByteBuffer.wrap(p.payload()));
            }
            endpoint.trySendDatagram(9, bytes(10, 9), DatagramSendOptions.INHERIT);
            var d = destination.receivePacket(Duration.ofSeconds(30));
            assertEquals(9, d.context()); assertEquals(10, d.payload().length);
            endpoint.finish(); destination.close();
            var result = splice.get(30, TimeUnit.SECONDS);
            // Forwarded DATAGRAM capsules count their payload as datagram bytes; no capsule header counts.
            assertEquals(0, result.aToB().bytes());
            assertEquals(100 + 3000 + 10, result.aToB().datagramBytes());
            assertTrue(expected > 3100);
            assertEquals(List.of(104L, 3L, 3004L, 10L), calls.stream().map(c -> c[1]).toList(), "acquire per capsule, tryAcquire per datagram");
            for (long[] c : calls) assertEquals(c[0], c[1], "acquire(n, n)");
            assertEquals(104 + 3 + 3004 + 10, charged.get(), "grants stay with their forwarded units");
            endpoint.close();
        }
    }

    @Test void packetSpliceDropsADatagramWhoseLimiterFailsAndKeepsRelayingCapsules() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, true))) {
            ZmuxStream endpoint = left.client().openBi(HELLO); endpoint.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(30));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var tries = new AtomicInteger(); var refunded = new java.util.concurrent.atomic.AtomicLong();
            var firstThree = new java.util.concurrent.CountDownLatch(3);
            Limiter limiter = new Limiter() {
                @Override public long maxBurstBytes() { return Long.MAX_VALUE; }
                @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(max); }
                // Datagram 1 throws, 2 grants more than asked, 3 grants a negative amount: each counts as nothing taken.
                @Override public long tryAcquire(long min, long max) {
                    int attempt = tries.incrementAndGet();
                    firstThree.countDown();
                    return switch (attempt) {
                        case 1 -> throw new IllegalStateException("datagram limiter broke");
                        case 2 -> max + 1;
                        case 3 -> -7;
                        default -> max;
                    };
                }
                @Override public void refund(long n) { refunded.addAndGet(n); }
            };
            var options = SpliceOptions.builder().aToB(limiter);
            var settled = io.zmux.helper.RelayTestAccess.settled(options);
            var splice = Splice.splicePackets(a, b, options.build()).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(30)));
            for (int i = 1; i <= 3; i++) endpoint.trySendDatagram(i, bytes(10, i), DatagramSendOptions.INHERIT);
            assertTrue(firstThree.await(30, TimeUnit.SECONDS));
            // Each grant is called on its own thread and handled later on the splice's context: wait until the three
            // refusals are handled (no group queued, no cleanup slot held), or datagram 6 could overtake one of them
            // and the finish below would end that one as flow-closed instead of limited.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            for (;;) {
                if (settled.get().toCompletableFuture().get(30, TimeUnit.SECONDS)) break;
                assertTrue(System.nanoTime() < deadline, "the three refused grants were never handled");
                Thread.sleep(1);
            }
            ByteBuffer head = ByteBuffer.allocate(io.zmux.internal.wire.Capsule.MAX_DATAGRAM_HEADER);
            io.zmux.internal.wire.Capsule.putDatagramHeader(head, 5, 20); head.flip();
            endpoint.write(head); endpoint.write(bytes(20, 5));
            var capsule = destination.receivePacket(Duration.ofSeconds(30));
            assertEquals(5, capsule.context()); assertEquals(20, capsule.payload().length);
            endpoint.trySendDatagram(6, bytes(10, 6), DatagramSendOptions.INHERIT);
            var d = destination.receivePacket(Duration.ofSeconds(30));
            assertEquals(6, d.context());
            endpoint.finish(); destination.close();
            var result = splice.get(30, TimeUnit.SECONDS);
            assertEquals(3, result.aToB().datagramsLimited()); assertEquals(3, result.aToB().datagramsDropped());
            assertEquals(10 + 20, result.aToB().datagramBytes(), "the datagram and the forwarded capsule's payload");
            assertEquals(11, refunded.get(), "only the over-large grant is given back");
            endpoint.close();
        }
    }

    @Test void spliceCountsDatagramDropsByCause() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, false))) {
            ZmuxStream endpoint = left.client().openBi(HELLO); endpoint.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(30));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var dropped = new AtomicInteger();
            var both = new java.util.concurrent.CountDownLatch(2);
            Limiter limiter = new Limiter() {
                @Override public long maxBurstBytes() { return Long.MAX_VALUE; }
                @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(max); }
                @Override public long tryAcquire(long min, long max) {
                    int attempt = dropped.incrementAndGet();
                    both.countDown();
                    return attempt == 1 ? 0 : max;
                }
                @Override public void refund(long n) {}
            };
            var splice = Splice.splice(a, b, SpliceOptions.builder().aToB(limiter).build()).toCompletableFuture();
            try (var peer = right.server().acceptBi(Duration.ofSeconds(30))) {
                endpoint.trySendDatagram(1, ByteBuffer.wrap(new byte[] {1}), DatagramSendOptions.INHERIT);
                endpoint.trySendDatagram(2, ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT);
                assertTrue(both.await(30, TimeUnit.SECONDS));
                endpoint.finish(); peer.finish();
                assertNull(peer.readChunk(1));
                var result = splice.get(30, TimeUnit.SECONDS);
                assertEquals(1, result.aToB().datagramsLimited());
                assertEquals(0, result.aToB().datagramsTooLarge(), "the next hop has no datagram capability");
                assertEquals(2, result.aToB().datagramsDropped());
            }
            endpoint.close();
        }
    }

    @Test void datagramsQueuedBeforeTheEndAreDeliveredFirst() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, true))) {
            for (int round = 0; round < 20; round++) {
                var sender = PacketStream.open(pair.client(), HELLO, new Options(SendPolicy.DATAGRAM_ONLY, 1000));
                var raw = pair.server().acceptBi(Duration.ofSeconds(30));
                var receiver = PacketStream.wrap(raw);
                for (int i = 0; i < 5; i++) sender.sendPacket(i, bytes(10, i), DatagramSendOptions.INHERIT);
                var datagrams = raw.session.core.datagrams();
                raw.session.call(op -> {
                    if (raw.st.stats().datagramsReceived() == 5) return true;
                    datagrams.waitReceive(raw.st, op);
                    return io.zmux.internal.loop.Operation.PENDING;
                }, op -> datagrams.cancelReceiveWait(raw.st, op), ZmuxSession.deadline(Duration.ofSeconds(30)));
                sender.close();
                assertEquals(-1, raw.in.awaitReadable(ZmuxSession.deadline(Duration.ofSeconds(30))));
                var seen = new java.util.TreeSet<Long>();
                for (StreamDatagram p; (p = receiver.receivePacket(Duration.ofSeconds(3))) != null; ) seen.add(p.context());
                assertEquals(java.util.Set.of(0L, 1L, 2L, 3L, 4L), seen, "round " + round);
                assertNull(receiver.receivePacketAsync().get(3, TimeUnit.SECONDS));
                receiver.close();
            }
        }
    }

    @Test void withdrawalDuringAdmissionCannotPublishSuccessBeforeCancelReturns() throws Exception {
        var refunded = new AtomicInteger();
        Limiter limiter = new Limiter() {
            @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(max); }
            @Override public long tryAcquire(long min, long max) { return max; }
            @Override public void refund(long n) { refunded.addAndGet(Math.toIntExact(n)); }
        };
        for (var admission : List.of(DatagramAdmission.CAPSULE, DatagramAdmission.QUEUED)) {
            var entry = PacketSend.Entry.packet(1, bytes(1, 0), false);
            assertTrue(entry.withdraw());
            try (var permit = Permit.tryAcquireExact(limiter, 1)) {
                assertSame(Operation.PENDING, ZmuxSession.packetOutcome(entry, admission, Waiter.inert(), permit));
            }
        }
        assertEquals(2, refunded.get());
    }

    @Test void aCancelledSendThatWroteNothingIsNeverSentLater() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .windows(Windows.builder().sendBuffer(4096).initialStreamReceiveWindow(4096).maxStreamReceiveWindow(4096).build()).build();
            int maxPacket = 128 << 10;
            var options = new Options(SendPolicy.STREAM_ONLY, maxPacket);
            try (var pair = Pair.memory(config); var sender = PacketStream.open(pair.client(), HELLO, options)) {
                var peer = pair.server().acceptBi(Duration.ofSeconds(30));
                // The first capsule is larger than the available send buffer and the peer's window.
                // Committed whole at once (nothing unsent yet); what follows waits in the capsule queue.
                var blocker = sender.sendPacketAsync(1, bytes(maxPacket, 0), DatagramSendOptions.INHERIT);
                blocker.get(30, TimeUnit.SECONDS);
                var cancelled = sender.sendPacketAsync(998, ByteBuffer.wrap(new byte[] {1}), DatagramSendOptions.INHERIT);
                assertTrue(cancelled.cancel(true));
                var interrupted = new CompletableFuture<Throwable>();
                var entered = new java.util.concurrent.CountDownLatch(1);
                Thread sending = Thread.ofVirtual().start(() -> {
                    entered.countDown();
                    try { sender.sendPacket(999, ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT); interrupted.complete(null); }
                    catch (Throwable error) { interrupted.complete(error); }
                });
                assertTrue(entered.await(30, TimeUnit.SECONDS));
                sending.interrupt();
                assertInstanceOf(java.io.InterruptedIOException.class, interrupted.get(30, TimeUnit.SECONDS));
                var after = sender.sendPacketAsync(997, ByteBuffer.wrap(new byte[] {3}), DatagramSendOptions.INHERIT);
                sender.finishAsync();
                try (var receiver = PacketStream.wrap(peer, options)) {
                    assertEquals(1, receiver.receivePacket(Duration.ofSeconds(30)).context());
                    assertEquals(997, receiver.receivePacket(Duration.ofSeconds(30)).context());
                    assertNull(receiver.receivePacket(Duration.ofSeconds(30)));
                    blocker.get(30, TimeUnit.SECONDS);
                    after.get(30, TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test void relayCountsDatagramsStillWaitingAtAnEndAsDropped() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, false))) {
            ZmuxStream raw = left.client().openBi(HELLO);
            raw.write(HexFormat.of().parseHex("000300")); // A capsule header, one of its three bytes: mid-capsule.
            raw.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(3));
            ZmuxStream b = right.client().openBi(HELLO); b.flush();
            var relay = Splice.startSplicePackets(a, b, SpliceOptions.DEFAULT);
            var destination = right.server().acceptBi(Duration.ofSeconds(30));
            assertArrayEquals(new byte[] {0, 3, 0}, destination.inputStream().readNBytes(3));
            var injection = relay.aToB().injectDatagram(1, ByteBuffer.wrap(new byte[] {1, 2}));
            assertInstanceOf(SpliceController.Accepted.class, injection.admission().toCompletableFuture().get(30, TimeUnit.SECONDS));
            relay.aToB().replaceHooks(SpliceHooks.NONE).toCompletableFuture().get(30, TimeUnit.SECONDS);
            raw.finish();
            destination.finish();
            var result = relay.result().toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(new SpliceEnd.PacketError(), result.aToB().end());
            assertEquals(0, result.aToB().datagramBytes(), "never written: not forwarded");
            assertEquals(0, result.aToB().datagramsTooLarge(), "dropped for the end, not for its size");
            assertEquals(1, result.aToB().datagramsDropped());
            destination.close(); raw.close();
        }
    }

    /*
     * Z3-T1, Z3-T2, Z3-T9, Z3-T11 through the helper: trySend never waits at a zero window, the
     * stream's budget drops the oldest queued capsules, a blocking send keeps its queue place,
     * and the statistics project the core's counters in their scopes.
     */
    @Test void trySendIsBoundedAtAZeroWindowAndBlockingSendsKeepTheirPlace() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .windows(Windows.builder().initialStreamReceiveWindow(4096).maxStreamReceiveWindow(4096).build())
                    .datagram(DatagramConfig.builder().streamReceiveBytes(8000).build()).build();
            var options = new Options(SendPolicy.STREAM_ONLY, 1000);
            try (var pair = Pair.memory(config); var sender = PacketStream.open(pair.client(), HELLO, options)) {
                var peer = pair.server().acceptBi(Duration.ofSeconds(30)); // not read: the window closes
                int n = 40;
                assertNotEquals(PacketStream.PacketForm.DATAGRAM, sender.trySendPacket(0, bytes(1000, 0)));
                for (int i = 1; i < n; i++) {
                    var form = sender.trySendPacket(i, bytes(1000, i));
                    assertNotEquals(PacketStream.PacketForm.DATAGRAM, form);
                    assertTrue(sender.stats().pendingCapsuleBytes() <= 8000 + 1000, sender.stats().toString());
                }
                pair.client().run(op -> null); // Observe the owner after all immediate admissions.
                var queued = sender.stats();
                assertTrue(queued.droppedOverflow() > 0);
                assertTrue(queued.queuedCapsules() > 0);
                assertEquals(queued.droppedOverflow(), queued.dropped());
                long before = queued.queuedCapsules();
                var blocking = new CompletableFuture<Throwable>();
                Thread.ofVirtual().start(() -> {
                    try { sender.sendPacket(n, bytes(1000, n), DatagramSendOptions.INHERIT); blocking.complete(null); }
                    catch (Throwable error) { blocking.complete(error); }
                });
                while (sender.stats().queuedCapsules() == before) Thread.onSpinWait(); // it is queued
                for (int i = n + 1; i < n + 20; i++) sender.trySendPacket(i, bytes(1000, i));
                assertFalse(blocking.isDone());
                pair.client().run(op -> null);
                var session = pair.client().stats();
                var stats = sender.stats();
                assertEquals(stats.droppedOverflow(), session.capsulesDroppedSend().queueOverflow());
                assertEquals(0, session.datagramsDroppedSend(), "capsule drops are not datagram drops");
                sender.finishAsync();
                var got = new ArrayList<Long>();
                try (var receiver = PacketStream.wrap(peer, options)) {
                    for (StreamDatagram p; (p = receiver.receivePacket(Duration.ofSeconds(30))) != null; ) {
                        assertArrayEquals(array(bytes(1000, (int) p.context())), p.payload());
                        got.add(p.context());
                    }
                }
                assertNull(blocking.get(30, TimeUnit.SECONDS));
                for (int i = 1; i < got.size(); i++) assertTrue(got.get(i) > got.get(i - 1), "in order, no duplicate");
                assertTrue(got.contains((long) n), "the blocking send is never evicted");
                var end = sender.stats();
                assertEquals(n + 20 - end.droppedOverflow(), got.size());
                assertEquals(got.size(), end.sentAsCapsules());
                assertEquals(end.sentAsCapsules(), pair.client().stats().capsulesSent());
                assertEquals(1000L * got.size(), pair.client().stats().capsuleBytesSent());
            }
        }
    }

    // ---- receiving without threads ----

    /** Capsules of size payload bytes with contexts from (inclusive) to (exclusive). */
    private static byte[] capsules(int from, int to, int size) {
        var wire = new java.io.ByteArrayOutputStream();
        for (int i = from; i < to; i++) {
            var head = io.zmux.internal.wire.Capsule.encodeHeader(0, i, size);
            wire.writeBytes(array(head)); wire.writeBytes(array(bytes(size, i)));
        }
        return wire.toByteArray();
    }

    @Test void aSlowReceiverBackPressuresCapsulesAndLosesNone() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .windows(Windows.builder().sendBuffer(4096).initialStreamReceiveWindow(4096).maxStreamReceiveWindow(4096).build()).build();
            try (var pair = Pair.memory(config)) {
                var raw = pair.client().openBi(HELLO); raw.flush();
                var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(30)));
                // One chunk, the window and the send buffer hold far less than this.
                var sent = raw.writeAsync(ByteBuffer.wrap(capsules(0, 100, 1000)));
                for (int i = 0; i < 100; i++) {
                    assertEquals(i, receiver.receivePacket(Duration.ofSeconds(30)).context());
                    if (i <= 50) assertFalse(sent.isDone(), "written ahead of the receiver");
                    assertEquals(i + 1, receiver.stats().receivedAsCapsules(), "parsed ahead of the receiver");
                }
                sent.get(30, TimeUnit.SECONDS);
                raw.finish();
                assertNull(receiver.receivePacket(Duration.ofSeconds(30)));
                receiver.close(); raw.close();
            }
        }
    }

    /** What arrived before malformed bytes is delivered before they are reported, and the report repeats. */
    @Test void packetsBeforeMalformedBytesAreDeliveredFirst() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, true))) {
            var raw = pair.client().openBi(HELLO);
            var wire = new java.io.ByteArrayOutputStream();
            wire.writeBytes(capsules(0, 3, 10)); wire.write(0); wire.write(0); // a DATAGRAM capsule without a context
            raw.write(wire.toByteArray());
            var stream = pair.server().acceptBi(Duration.ofSeconds(30));
            var receiver = PacketStream.wrap(stream);
            pair.server().run(op -> {
                io.zmux.internal.core.DatagramTestAccess.arrive(pair.server().core, stream.st, new byte[] {9});
                return null;
            });
            int capsules = 0, datagrams = 0;
            for (int i = 0; i < 4; i++) {
                if (receiver.receivePacket(Duration.ofSeconds(30)).payload().length == 1) datagrams++; else capsules++;
            }
            assertEquals(3, capsules); assertEquals(1, datagrams);
            for (int i = 0; i < 2; i++) {
                assertThrows(PacketErrorException.class, () -> receiver.receivePacket(Duration.ofSeconds(30)));
                assertInstanceOf(PacketErrorException.class,
                        assertThrows(ExecutionException.class, () -> receiver.receivePacketAsync().get(30, TimeUnit.SECONDS)).getCause());
            }
            receiver.close(); raw.close();
        }
    }

    /** Close and abort with a half-parsed chunk held, with both operations waiting, and racing data that arrives. */
    @Test void closeAndAbortReleaseWhatReceivingHoldsAndFailItsReceivers() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = config(loops, true);
            try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0));
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config);
                 var server = listener.accept(Duration.ofSeconds(30))) {
                for (int round = 0; round < 60; round++) {
                    var raw = client.openBi(HELLO); raw.flush();
                    var receiver = PacketStream.wrap(server.acceptBi(Duration.ofSeconds(30)));
                    var waiting = new ArrayList<ZmuxFuture<StreamDatagram>>();
                    switch (round % 3) {
                        case 0 -> { // the rest of the chunk is held
                            raw.write(capsules(0, 20, 100));
                            assertEquals(0, receiver.receivePacket(Duration.ofSeconds(30)).context());
                        }
                        case 1 -> { waiting.add(receiver.receivePacketAsync()); waiting.add(receiver.receivePacketAsync()); }
                        default -> { // the read completes while the packet stream closes
                            waiting.add(receiver.receivePacketAsync());
                            raw.write(capsules(0, 20, 100));
                        }
                    }
                    if (round % 2 == 0) receiver.close(); else receiver.abort(0);
                    for (var receive : waiting) {
                        try { assertEquals(0, receive.get(30, TimeUnit.SECONDS).context()); assertEquals(2, round % 3); }
                        catch (ExecutionException closed) { assertInstanceOf(StreamClosedException.class, closed.getCause()); }
                    }
                    assertThrows(StreamClosedException.class, receiver::receivePacket);
                    raw.close();
                }
            }
            Leaks.none(loops, () -> io.zmux.internal.diag.Diagnostics.outstandingTrace(loops));
        }
    }

    /** A receive loop that lives in its own completions: no stack growth, in order, and close from inside a completion. */
    @Test void completionsMayReceiveAndCloseAgain() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            int n = 100_000;
            var raw = pair.client().openBi(HELLO); raw.flush();
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(30)));
            var done = new CompletableFuture<Integer>();
            new Object() {
                int next;
                void receive() {
                    receiver.receivePacketAsync().whenComplete((packet, failure) -> {
                        try {
                            if (failure != null) { assertInstanceOf(StreamClosedException.class, failure); done.complete(next); return; }
                            assertEquals(next++, packet.context());
                            if (next == n) receiver.close();
                            receive();
                        } catch (Throwable error) { done.completeExceptionally(error); }
                    });
                }
            }.receive();
            var sent = raw.writeAsync(ByteBuffer.wrap(capsules(0, n, 1)));
            assertEquals(n, done.get(30, TimeUnit.SECONDS));
            sent.get(30, TimeUnit.SECONDS);
            raw.close();
        }
    }

    /** Whichever wins, a cancel or the packet, no packet is lost and the order holds. */
    @Test void aCancelRacingAPacketLosesNone() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false));
             var blocking = Executors.newVirtualThreadPerTaskExecutor()) {
            var raw = pair.client().openBi(HELLO); raw.flush();
            var receiver = PacketStream.wrap(pair.server().acceptBi(Duration.ofSeconds(30)));
            for (int i = 0; i < 300; i++) {
                var receive = receiver.receivePacketAsync();
                raw.write(capsules(i, i + 1, 10));
                StreamDatagram packet;
                if (i % 2 == 0) {
                    packet = receive.cancel(true) ? receiver.receivePacket(Duration.ofSeconds(30)) : receive.get(30, TimeUnit.SECONDS);
                } else { // a blocking receive behind the asynchronous one takes over when that is cancelled
                    var second = blocking.submit(() -> receiver.receivePacket());
                    if (receive.cancel(true)) packet = second.get(30, TimeUnit.SECONDS);
                    else {
                        packet = receive.get(30, TimeUnit.SECONDS);
                        raw.write(capsules(1000, 1001, 10));
                        assertEquals(1000, second.get(30, TimeUnit.SECONDS).context());
                    }
                }
                assertEquals(i, packet.context());
            }
            receiver.close(); raw.close();
        }
    }

    /** A packet decided for a future that is then completed from outside goes to the next receive. */
    @Test void aPacketItsFutureCannotTakeGoesToTheNextReceive() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var pair = Pair.memory(config(loops, false))) {
            var raw = pair.client().openBi(HELLO); raw.write(capsules(0, 200, 1));
            var stream = pair.server().acceptBi(Duration.ofSeconds(30));
            var receiver = PacketStream.wrap(stream);
            int next = 0;
            assertEquals(next++, receiver.receivePacket(Duration.ofSeconds(30)).context());
            var release = new java.util.concurrent.CountDownLatch(1);
            pair.server().driver.publishCompletion(() -> {
                try { release.await(); } catch (InterruptedException error) { Thread.currentThread().interrupt(); }
            });
            // With the completion context held, the first receive that is not completed in its call is decided and unpublished.
            var decided = receiver.receivePacketAsync();
            while (decided.isDone()) {
                assertEquals(next++, decided.join().context());
                decided = receiver.receivePacketAsync();
            }
            assertTrue(next < 200);
            assertFalse(decided.cancel(true));
            assertTrue(decided.complete(null));
            release.countDown();
            var published = new CompletableFuture<Void>();
            pair.server().driver.publishCompletion(() -> published.complete(null)); // behind the decided one
            published.get(30, TimeUnit.SECONDS);
            for (; next < 200; next++) assertEquals(next, receiver.receivePacket(Duration.ofSeconds(30)).context());
            receiver.close(); raw.close();
        }
    }
}
