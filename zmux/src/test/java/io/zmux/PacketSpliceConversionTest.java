package io.zmux;

import io.zmux.helper.Splice;
import io.zmux.helper.SpliceOptions;
import io.zmux.helper.SpliceResult;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.helper.PacketStream;
import io.zmux.helper.PacketStream.SendPolicy;
import io.zmux.internal.core.CoreConfig;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Packet relay representation and capsule ordering. */
@Timeout(60)
class PacketSpliceConversionTest {
    private static final long GUARD = 30;

    static ZmuxConfig config(EventLoops loops, boolean datagrams) {
        return ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).enableDatagrams(datagrams).build();
    }

    /** The next hop: its server advertises peerMaxDatagram as its DATAGRAM frame limit; the client's records are capped at maxRecord (0: none). */
    static Pair nextHop(EventLoops loops, int peerMaxDatagram, int maxRecord) throws Exception {
        var config = config(loops, true);
        PipeIo[] p = MemoryPipe.pair(Framing.BYTE_STREAM);
        PipeIo client = maxRecord == 0 ? p[0] : p[0].withCapabilities(capabilitiesBuilder -> capabilitiesBuilder.maxRecord(maxRecord));
        var accepting = CompletableFuture.supplyAsync(() -> {
            try {
                var core = config.toCore(CoreConfig.Role.RESPONDER, CoreConfig.Role.RESPONDER);
                core.local().maxDatagramFrameSize = peerMaxDatagram;
                var peer = Zmux.started(io.zmux.internal.loop.Bootstrap.external(() -> config.runtime().eventLoops().group().next(), core, p[1], config.driverHooks));
                peer.awaitEstablished(Long.MAX_VALUE);
                return peer;
            } catch (IOException e) { throw new CompletionException(e); }
        }, r -> Thread.ofVirtual().start(r));
        return new Pair(Zmux.start(client, Role.CLIENT, config), accepting.get(GUARD, TimeUnit.SECONDS));
    }

    record Relay(PacketStream endpoint, PacketStream destination, CompletableFuture<SpliceResult> splice) {}

    static Relay relay(Pair left, Pair right) throws Exception {
        return relay(left, right, SpliceOptions.DEFAULT);
    }

    private static Relay relay(Pair left, Pair right, SpliceOptions options) throws Exception {
        var endpoint = PacketStream.open(left.client(), PacketStreamTest.HELLO, PacketStream.Options.defaults());
        ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(GUARD));
        ZmuxStream b = right.client().openBi(PacketStreamTest.HELLO);
        b.flush();
        var splice = Splice.splicePackets(a, b, options).toCompletableFuture();
        var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(GUARD)));
        return new Relay(endpoint, destination, splice);
    }

    static SpliceResult end(Relay r) throws Exception {
        // close() stops an unfinished reader. A STOP can reach the relay
        // after delivery but before it accounts for the reverse capsule.
        r.endpoint().finishAsync().get(GUARD, TimeUnit.SECONDS);
        assertNull(r.destination().receivePacket(Duration.ofSeconds(GUARD)));
        r.destination().finishAsync().get(GUARD, TimeUnit.SECONDS);
        assertNull(r.endpoint().receivePacket(Duration.ofSeconds(GUARD)));
        r.endpoint().close();
        r.destination().close();
        return r.splice().get(GUARD, TimeUnit.SECONDS);
    }

    /** L9-off: without datagrams at the next hop every datagram becomes a capsule. */
    @Test void withoutDatagramsAtTheNextHopEveryDatagramIsACapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = Pair.memory(config(loops, false))) {
            var r = relay(left, right);
            for (int i = 0; i < 3; i++) r.endpoint().sendPacket(i, ByteBuffer.wrap(new byte[] {(byte) i}), DatagramSendOptions.INHERIT);
            for (int i = 0; i < 3; i++) assertNotNull(r.destination().receivePacket(Duration.ofSeconds(GUARD)));
            assertEquals(3, r.destination().stats().receivedAsCapsules());
            var result = end(r).aToB();
            assertEquals(3, result.datagramsAsCapsules());
            assertEquals(0, result.datagramsDropped());
        }
    }

    /** L9-peer-bound: above the next hop's negotiated structural limit a datagram becomes a capsule, not a drop. */
    @Test void aboveTheNegotiatedStructuralLimitADatagramBecomesACapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = nextHop(loops, 1200, 0)) {
            var r = relay(left, right);
            r.endpoint().sendPacket(7, ByteBuffer.wrap(new byte[2000]), DatagramSendOptions.INHERIT);
            assertEquals(1, r.endpoint().stats().sentAsDatagrams(), "a datagram on the first hop");
            var got = r.destination().receivePacket(Duration.ofSeconds(GUARD));
            assertEquals(7, got.context());
            assertEquals(2000, got.payload().length);
            assertEquals(1, r.destination().stats().receivedAsCapsules());
            var result = end(r).aToB();
            assertEquals(1, result.datagramsAsCapsules());
            assertEquals(0, result.datagramsDropped());
            assertTrue(result.dropCounts().values().stream().allMatch(n -> n == 0), result.dropCounts().toString());
        }
    }

    /** L9-record-only (Z17): above only the next hop's record limit a datagram cannot be sent as one, so it becomes a capsule. */
    @Test void aboveOnlyTheRecordLimitADatagramBecomesACapsule() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true));
             var right = nextHop(loops, io.zmux.internal.wire.TransportParams.DEFAULT_DATAGRAM_FRAME_CAP, PipeIo.MIN_RECORD)) {
            var r = relay(left, right);
            r.endpoint().sendPacket(1, ByteBuffer.wrap(new byte[10_000]), DatagramSendOptions.INHERIT);
            var got = r.destination().receivePacket(Duration.ofSeconds(GUARD));
            assertEquals(1, got.context(), "the oversized one arrives");
            r.endpoint().sendPacket(2, ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT);
            assertEquals(2, r.destination().receivePacket(Duration.ofSeconds(GUARD)).context());
            var result = end(r).aToB();
            assertEquals(0, result.datagramsTooLarge());
            assertEquals(0, result.datagramsDropped());
            assertEquals(1, result.datagramsAsCapsules());
            assertEquals(10_001, result.datagramBytes());
            assertEquals(1, r.destination().stats().receivedAsCapsules());
        }
    }

    @Test void datagramOnlyDropsAboveTheRecordLimitAndForwardsAFittingDatagram() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true));
             var right = nextHop(loops, io.zmux.internal.wire.TransportParams.DEFAULT_DATAGRAM_FRAME_CAP, PipeIo.MIN_RECORD)) {
            var r = relay(left, right, SpliceOptions.builder().aToBPackets(SendPolicy.DATAGRAM_ONLY).build());
            r.endpoint().sendPacket(1, ByteBuffer.wrap(new byte[10_000]), DatagramSendOptions.INHERIT);
            r.endpoint().sendPacket(2, ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT);
            assertEquals(2, r.endpoint().stats().sentAsDatagrams());
            assertPacket(r.destination(), 2, new byte[] {2});
            assertEquals(1, r.destination().stats().receivedAsDatagrams());
            var result = end(r).aToB();
            assertEquals(1, result.datagramsTooLarge());
            assertEquals(1, result.datagramsDropped());
            assertEquals(0, result.datagramsAsCapsules());
        }
    }

    @Test void streamOnlyConvertsAFittingDatagramInItsDirection() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true));
             var right = Pair.memory(config(loops, true))) {
            var r = relay(left, right, SpliceOptions.builder().bToAPackets(SendPolicy.STREAM_ONLY).build());
            r.endpoint().sendPacket(1, ByteBuffer.wrap(new byte[] {1}), DatagramSendOptions.INHERIT);
            assertPacket(r.destination(), 1, new byte[] {1});
            assertEquals(1, r.destination().stats().receivedAsDatagrams());
            r.destination().sendPacket(2, ByteBuffer.wrap(new byte[] {2}), DatagramSendOptions.INHERIT);
            assertEquals(1, r.destination().stats().sentAsDatagrams());
            assertPacket(r.endpoint(), 2, new byte[] {2});
            assertEquals(1, r.endpoint().stats().receivedAsCapsules());
            var result = end(r).bToA();
            assertEquals(1, result.datagramsAsCapsules());
            assertEquals(0, result.datagramsDropped());
        }
    }

    /** L9-order: a converted datagram goes in at a capsule boundary, never inside the reliable capsules around it. */
    @Test void aConvertedDatagramNeverSplitsTheCapsulesAroundIt() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = nextHop(loops, 1200, 0)) {
            ZmuxStream raw = left.client().openBi(PacketStreamTest.HELLO);
            raw.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(GUARD));
            ZmuxStream b = right.client().openBi(PacketStreamTest.HELLO);
            b.flush();
            var splice = Splice.splicePackets(a, b, SpliceOptions.DEFAULT).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(GUARD)));
            byte[] x = PacketStreamTest.array(PacketStreamTest.bytes(60_000, 1)), y = PacketStreamTest.array(PacketStreamTest.bytes(60_000, 2));
            byte[] d = PacketStreamTest.array(PacketStreamTest.bytes(2000, 3));
            capsule(raw, 1, x);
            raw.trySendDatagram(5, ByteBuffer.wrap(d), DatagramSendOptions.INHERIT); // above the next hop's structural limit: converted
            capsule(raw, 3, y);
            var order = new ArrayList<Long>();
            for (int i = 0; i < 3; i++) {
                var p = destination.receivePacket(Duration.ofSeconds(GUARD));
                assertArrayEquals(p.context() == 1 ? x : p.context() == 3 ? y : d, p.payload(), "whole, never split");
                order.add(p.context());
            }
            assertTrue(order.indexOf(1L) < order.indexOf(3L), "reliable order kept: " + order);
            assertEquals(3, destination.stats().receivedAsCapsules(), "the converted datagram is a capsule between them");
            raw.finish();
            assertNull(destination.receivePacket(Duration.ofSeconds(GUARD)));
            destination.close();
            var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
            assertEquals(1, result.datagramsAsCapsules());
            raw.close();
        }
    }

    /**
     * L9-order with explicit sync points: each packet is written once the previous one arrived, so the receiver
     * sees exactly X, the converted datagram as a capsule, then Y.
     */
    @Test void aConvertedDatagramArrivesBetweenTheReliablePacketsWrittenAroundIt() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var left = Pair.memory(config(loops, true)); var right = nextHop(loops, 1200, 0)) {
            ZmuxStream raw = left.client().openBi(PacketStreamTest.HELLO);
            raw.flush();
            ZmuxStream a = left.server().acceptBi(Duration.ofSeconds(GUARD));
            ZmuxStream b = right.client().openBi(PacketStreamTest.HELLO);
            b.flush();
            var splice = Splice.splicePackets(a, b, SpliceOptions.DEFAULT).toCompletableFuture();
            var destination = PacketStream.wrap(right.server().acceptBi(Duration.ofSeconds(GUARD)));
            byte[] x = {'X'}, y = {'Y'}, d = PacketStreamTest.array(PacketStreamTest.bytes(4000, 3));
            capsule(raw, 1, x);
            assertPacket(destination, 1, x);
            raw.trySendDatagram(2, ByteBuffer.wrap(d), DatagramSendOptions.INHERIT); // above the next hop's structural limit: converted
            assertPacket(destination, 2, d);
            capsule(raw, 3, y);
            assertPacket(destination, 3, y);
            assertEquals(3, destination.stats().receivedAsCapsules());
            raw.finish();
            assertNull(destination.receivePacket(Duration.ofSeconds(GUARD)));
            destination.close();
            var result = splice.get(GUARD, TimeUnit.SECONDS).aToB();
            assertEquals(1, result.datagramsAsCapsules());
            assertEquals(0, result.datagramsDropped());
            raw.close();
        }
    }

    private static void assertPacket(PacketStream destination, long context, byte[] payload) throws Exception {
        var p = destination.receivePacket(Duration.ofSeconds(GUARD));
        assertNotNull(p);
        assertEquals(context, p.context());
        assertArrayEquals(payload, p.payload());
    }

    private static void capsule(ZmuxStream stream, long context, byte[] payload) throws IOException {
        var head = io.zmux.internal.wire.Capsule.encodeHeader(io.zmux.internal.wire.Capsule.DATAGRAM, context, payload.length);
        stream.write(head);
        stream.write(ByteBuffer.wrap(payload));
    }
}
