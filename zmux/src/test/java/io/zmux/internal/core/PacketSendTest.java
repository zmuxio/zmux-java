package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.DatagramSendOptions;
import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.Session.DatagramMode;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.wire.TransportParams;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Each packet stream has one capsule queue that shares the stream's datagram budget.
 * the session clock is set by hand, a zero window is a receiver that does not read, and records
 * move only when the test pumps them.
 */
@Timeout(30)
class PacketSendTest {
    static final int MAX = 65535;
    static final int WINDOW = 4096;

    /** Two sessions; b grants a WINDOW bytes per stream until it reads. */
    static final class Link {
        final Session a, b;
        final MemoryBudget budget = new MemoryBudget(64 << 20, null);
        long now;
        Stream st, rs;
        /** The packet stream's maxPacket: its largest capsule bounds the committed unsent bytes. */
        int maxPacket = 3000;
        final ByteArrayOutputStream got = new ByteArrayOutputStream();
        final List<Datagrams.StreamDatagram> datagrams = new ArrayList<>();

        Link(boolean datagrams, long streamBytes, int peerMaxDatagram, int maxRecord) {
            a = session(CoreConfig.Role.INITIATOR, datagrams, streamBytes, 65535, maxRecord, budget);
            b = session(CoreConfig.Role.RESPONDER, datagrams, streamBytes, peerMaxDatagram, 0, null);
            pump();
        }

        static Session session(CoreConfig.Role role, boolean datagrams, long streamBytes, int maxDatagram, int maxRecord,
                               MemoryBudget budget) {
            CoreConfig.Builder c = CoreConfig.builder().role(role).transportRole(role).datagrams(datagrams)
                    .datagramStreamBytes(streamBytes).noAutotune(true);
            if (budget != null) c.budget(budget);
            TransportParams l = c.local();
            if (datagrams) {
                l.present |= TransportParams.DATAGRAM;
                l.maxDatagramFrameSize = maxDatagram;
            }
            l.maxStreamDataBidiRemote = WINDOW;
            l.maxStreamDataBidiLocal = WINDOW;
            Session s = new Session(c.build(), 0);
            CarrierInfo info = new CarrierInfo(Framing.BYTES, false, true, false, true, null, null, null, 0, "", maxRecord, false, 0, false);
            s.attachBootstrap(info, info);
            return s;
        }

        void open() throws CoreException {
            st = a.streams().openStream(true);
        }

        /** Moves records both ways until quiet. */
        void pump() {
            a.setNow(now);
            b.setNow(now);
            Batch batch = new Batch();
            for (int round = 0; round < 200; round++) {
                boolean moved = false;
                for (Session from : new Session[] {a, b}) {
                    Session to = from == a ? b : a;
                    while (from.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, now)) {
                        byte[] bytes = BatchFixture.flat(batch);
                        from.writeDone(batch, null, now);
                        ByteBuffer bb = ByteBuffer.wrap(bytes);
                        assertEquals(bytes.length, to.receive(0, 0, new ReadBuf(bb, null), bb, 0, bytes.length, now));
                        moved = true;
                    }
                }
                if (!moved) return;
            }
            fail("pump does not converge");
        }

        /** The receiver reads what arrived (opening the window), until nothing moves. */
        void drain() throws CoreException {
            ByteBuffer buf = ByteBuffer.allocate(1 << 16);
            for (int round = 0; round < 10_000; round++) {
                pump();
                if (rs == null) rs = b.streams().acceptStream(true);
                int read = 0;
                if (rs != null) {
                    for (int n; (n = b.receiving().read(rs, buf.clear()).n()) > 0; ) {
                        got.write(buf.array(), 0, n);
                        read += n;
                    }
                    for (Datagrams.StreamDatagram d; (d = b.datagrams().receive(rs)) != null; ) datagrams.add(d);
                }
                if (read == 0) { pump(); if (rs == null || b.receiving().read(rs, buf.clear()).n() <= 0) return; }
            }
            fail("drain does not converge");
        }

        Session.DatagramOptions options(DatagramSendOptions o) throws CoreException { return a.resolveDatagram(st, o, now); }

        PacketSend.Entry trySend(int seq, int size, DatagramMode mode) throws CoreException {
            return send(seq, size, mode, true, DatagramSendOptions.INHERIT);
        }

        PacketSend.Entry send(int seq, int size, DatagramMode mode, boolean evictable, DatagramSendOptions o)
                throws CoreException {
            a.setNow(now);
            var e = PacketSend.Entry.packet(seq, ByteBuffer.wrap(packet(seq, size)), evictable);
            a.admitPacket(st, e, maxPacket, options(o), mode, false);
            return e;
        }

        PacketSend.Counters counters() { return PacketSend.counters(st); }

        /** Context IDs of the capsules received, in order (each test uses the sequence as the context). */
        List<Long> capsules() {
            byte[] b = got.toByteArray();
            var out = new ArrayList<Long>();
            int i = 0;
            while (i < b.length) {
                long[] type = varint(b, i); i += (int) type[1];
                long[] len = varint(b, i); i += (int) len[1];
                long[] cx = varint(b, i);
                assertEquals(0, type[0]);
                out.add(cx[0]);
                i += (int) len[0];
            }
            assertEquals(b.length, i, "capsules end at a boundary");
            return out;
        }
    }

    static long[] varint(byte[] b, int i) {
        int n = 1 << ((b[i] & 0xff) >>> 6);
        long v = b[i] & 0x3f;
        for (int k = 1; k < n; k++) v = v << 8 | (b[i + k] & 0xff);
        return new long[] {v, n};
    }

    static byte[] packet(int seq, int size) {
        byte[] p = new byte[size];
        for (int i = 0; i < size; i++) p[i] = (byte) (seq * 31 + i);
        return p;
    }

    /**
     * Drop-oldest: what arrived is what was committed before the window closed (a prefix, never
     * evicted) and then the newest packets (a suffix); everything between was evicted.
     */
    static void assertPrefixAndSuffix(List<Long> arrived, int n) {
        int p = 0;
        while (p < arrived.size() && arrived.get(p) == p) p++;
        assertTrue(p > 0, "the first capsule commits at once");
        assertEquals(range(n - (arrived.size() - p), n), arrived.subList(p, arrived.size()), "a suffix: " + arrived);
    }

    static List<Long> range(int from, int to) {
        var out = new ArrayList<Long>();
        for (long i = from; i < to; i++) out.add(i);
        return out;
    }

    /** Z3-T1, Z3-T2: try writes never wait at a zero window, stay within the budget and arrive in order. */
    @Test void tryWritesAtAZeroWindowStayBoundedAndArriveInOrder() throws Exception {
        long budget = 8000;
        var l = new Link(true, budget, 65535, 0);
        l.open();
        int n = 40, size = 1000;
        l.maxPacket = size;
        for (int i = 0; i < n; i++) {
            var e = l.trySend(i, size, DatagramMode.CAPSULE_ONLY);
            assertTrue(e.committed() || e.queued(), "settled at once");
            l.pump(); // the receiver does not read: the window stays closed
            var c = l.counters();
            assertTrue(c.pendingCapsuleBytes() <= budget + size, "charge " + c.pendingCapsuleBytes());
            assertTrue(l.st.unsent() <= size + 17, "at most one largest capsule committed unsent");
        }
        var c = l.counters();
        assertTrue(c.droppedOverflow() > 0);
        l.drain();
        var arrived = l.capsules();
        for (int i = 1; i < arrived.size(); i++) assertTrue(arrived.get(i) > arrived.get(i - 1), "strictly increasing");
        assertEquals(n - c.droppedOverflow(), arrived.size(), "everything but the evicted, no duplicate");
        assertEquals(arrived.size(), l.counters().sentCapsules());
        assertEquals(0, l.counters().pendingCapsuleBytes());
        assertPrefixAndSuffix(arrived, n);
    }

    /** Z3-T3, Z3-T11: datagrams and capsules share the budget; the oldest evictable entry goes first. */
    @Test void datagramsAndCapsulesShareOneBudgetOldestFirst() throws Exception {
        long budget = 6000;
        var l = new Link(true, budget, 1200, 0); // b's structural datagram limit: about 1200 bytes
        l.open();
        l.pump();
        // The first capsule commits at once; the window then closes and datagrams stay queued (never pumped).
        l.send(0, 2000, DatagramMode.DATAGRAM_OR_CAPSULE, true, DatagramSendOptions.INHERIT);
        l.send(1, 2000, DatagramMode.DATAGRAM_OR_CAPSULE, false, DatagramSendOptions.INHERIT); // blocking: never evicted
        int n = 30;
        for (int i = 2; i < n; i++) {
            l.send(i, i % 2 == 0 ? 500 : 2000, DatagramMode.DATAGRAM_OR_CAPSULE, true, DatagramSendOptions.INHERIT);
        }
        var c = l.counters();
        assertTrue(c.droppedOverflow() > 0);
        var stats = l.a.statsSnapshot();
        assertTrue(stats.datagramsDroppedSend() > 0, "evicted datagrams count in the session total");
        assertEquals(stats.capsulesDroppedOverflow() + stats.datagramsDroppedSend(), c.droppedOverflow(),
                "each eviction in exactly one session scope");
        l.drain();
        var capsules = l.capsules();
        assertEquals(0L, capsules.getFirst());
        assertEquals(1L, capsules.get(1), "the blocking entry is never evicted and keeps its place");
        var survivors = new ArrayList<>(capsules.subList(2, capsules.size()));
        for (var d : l.datagrams) survivors.add(d.context());
        survivors.sort(null);
        assertEquals(range(n - survivors.size(), n), survivors, "the evicted were the oldest evictable entries");
        long payload = 0;
        for (long cx : capsules) payload += cx % 2 == 0 && cx > 1 ? 500 : 2000;
        assertEquals(payload, l.a.statsSnapshot().capsuleBytesSent(), "capsule bytes count payload only");
    }


    /** Z3-T4, Z3-T5: a lone packet above the budget is accepted, and stages within the direction limit. */
    @Test void aPacketAboveTheBudgetOrTheBufferLimitCommitsAlone() throws Exception {
        var l = new Link(true, 4096, 65535, 0);
        l.open();
        l.a.sending().setSendBuffer(l.st, 1);
        l.maxPacket = MAX;
        var e = l.trySend(7, MAX, DatagramMode.CAPSULE_ONLY);
        assertTrue(e.committed());
        assertEquals(16 << 10, l.st.unsent());
        assertEquals(MAX, l.a.datagrams().sendBytes());
        assertEquals(0, l.a.sending().sendRoom(l.st));
        l.drain();
        assertEquals(List.of(7L), l.capsules());
        assertEquals(1, l.counters().sentCapsules());
    }

    /** Z3-T6: without datagrams every packet is a bounded, ordered capsule. */
    @Test void withoutDatagramsPreferredPacketsAreBoundedCapsules() throws Exception {
        long budget = 5000;
        var l = new Link(false, budget, 0, 0);
        l.open();
        int n = 30;
        for (int i = 0; i < n; i++) {
            l.trySend(i, 1000, DatagramMode.DATAGRAM_OR_CAPSULE);
            assertTrue(l.counters().pendingCapsuleBytes() <= budget + 1000);
        }
        l.drain();
        var arrived = l.capsules();
        assertEquals(n - l.counters().droppedOverflow(), arrived.size());
        assertPrefixAndSuffix(arrived, n);
    }

    /** Z3-T7: an entry expired at dequeue is dropped as deadline and never sent. */
    @Test void anExpiredQueuedCapsuleIsDroppedAtDequeue() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        l.open();
        l.trySend(0, 3000, DatagramMode.CAPSULE_ONLY);
        l.trySend(1, 3000, DatagramMode.CAPSULE_ONLY);
        var soon = DatagramSendOptions.builder().deadline(new DatagramSendOptions.Deadline.After(Duration.ofMillis(10))).build();
        l.send(2, 100, DatagramMode.CAPSULE_ONLY, true, soon);
        l.trySend(3, 100, DatagramMode.CAPSULE_ONLY);
        l.now += Duration.ofMillis(20).toNanos();
        l.drain();
        assertEquals(List.of(0L, 1L, 3L), l.capsules());
        assertEquals(1, l.counters().droppedDeadline());
        assertEquals(1, l.a.statsSnapshot().capsulesDroppedDeadline());
        assertEquals(0, l.a.statsSnapshot().datagramSendDrops(CoreException.DatagramDrop.DEADLINE), "a capsule drop is not a datagram drop");
    }

    @Test void captureWaitsWithoutCopyOrEvictionAndTryReportsResource() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        l.open();
        long spare = l.budget.limit() - l.budget.used();
        assertTrue(l.budget.tryCharge(spare));
        var source = ByteBuffer.allocate(1024);
        var entry = PacketSend.Entry.packet(3, source, false);
        var options = l.options(DatagramSendOptions.INHERIT);
        assertEquals(Session.DatagramAdmission.WAITING, l.a.admitPacket(l.st, entry, l.maxPacket,
                options, DatagramMode.CAPSULE_ONLY, false));
        assertFalse(entry.holdsBacking());
        assertEquals(0, l.a.statsSnapshot().packetResourceRefusals());
        assertEquals(0, source.position());
        var error = assertThrows(CoreException.class, () -> l.trySend(4, 1024, DatagramMode.CAPSULE_ONLY));
        assertEquals(CoreException.Reason.MEMORY_BUDGET, error.reason());
        assertEquals(1, l.a.statsSnapshot().packetResourceRefusals());
        assertEquals(0, l.a.statsSnapshot().capsulesDroppedOverflow());
        l.budget.release(spare);
        assertEquals(Session.DatagramAdmission.CAPSULE, l.a.admitPacket(l.st, entry, l.maxPacket,
                options, DatagramMode.CAPSULE_ONLY, false));
        assertTrue(entry.committed());
        assertEquals(0, source.position());
        l.a.finishClose();
        l.b.finishClose();
        assertEquals(0, l.budget.used());
    }

    /** Z3-T8: a reset or the session's end drops every queued try entry as flow_closed and releases its memory. */
    @Test void terminationDropsQueuedEntriesAsFlowClosed() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        l.open();
        l.trySend(0, 3000, DatagramMode.CAPSULE_ONLY);
        long base = l.budget.used();
        var queued = new ArrayList<PacketSend.Entry>();
        queued.add(l.trySend(1, 3000, DatagramMode.CAPSULE_ONLY));
        for (int i = 2; i < 6; i++) queued.add(l.trySend(i, 1000, DatagramMode.CAPSULE_ONLY));
        var blocking = l.send(6, 1000, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        for (var e : queued) assertTrue(e.holdsBacking());
        l.a.sending().reset(l.st, 9);
        for (var e : queued) {
            assertTrue(e.removed());
            assertEquals(CoreException.DatagramDrop.FLOW_CLOSED, e.error().datagramDrop());
        }
        assertTrue(blocking.removed());
        assertEquals(CoreException.Reason.STREAM, blocking.error().reason(), "a blocking caller gets the stream error");
        assertEquals(queued.size(), l.counters().droppedClosed(), "every queued try entry");
        assertEquals(queued.size(), l.a.statsSnapshot().capsulesDroppedClosed());
        for (var e : queued) assertFalse(e.holdsBacking(), "queued backing returned");
        assertTrue(l.budget.used() <= base, "the memory budget is back at its baseline");

        var s = new Link(true, -1, 65535, 0);
        s.open();
        s.trySend(0, 3000, DatagramMode.CAPSULE_ONLY);
        s.trySend(1, 3000, DatagramMode.CAPSULE_ONLY);
        var last = s.trySend(2, 1000, DatagramMode.CAPSULE_ONLY);
        var waiter = s.send(3, 1000, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        s.a.close(0, new byte[0]);
        assertTrue(last.removed());
        assertTrue(waiter.removed());
        assertEquals(2, s.counters().droppedClosed());
    }

    /** Z3-T9, Z3-T10: a blocking entry keeps its place among try writes; one withdrawn before commit is never sent. */
    @Test void blockingEntriesKeepTheirPlaceAndAWithdrawnOneIsNeverSent() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        l.open();
        l.trySend(0, 3000, DatagramMode.CAPSULE_ONLY);
        l.trySend(1, 3000, DatagramMode.CAPSULE_ONLY);
        int k = 4;
        for (int i = 2; i < 2 + k; i++) l.trySend(i, 500, DatagramMode.CAPSULE_ONLY);
        var blocking = l.send(2 + k, 500, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        var withdrawn = l.send(3 + k, 500, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        assertTrue(withdrawn.withdraw());
        l.a.withdrawPacket(l.st, withdrawn);
        for (int i = 4 + k; i < 10 + k; i++) l.trySend(i, 500, DatagramMode.CAPSULE_ONLY);
        assertTrue(blocking.queued());
        l.drain();
        assertTrue(blocking.committed());
        var expected = range(0, 10 + k);
        expected.remove(Long.valueOf(3 + k));
        assertEquals(expected, l.capsules(), "the blocking entry at its place, the withdrawn never sent, the stream not reset");
        assertFalse(withdrawn.withdraw(), "decided");
    }

    /** Z3-T12 and lock 6: one per-stream budget, 512 KiB and 32 entries by default, bounding both directions. */
    @Test void oneBudgetAuthorityBoundsBothDirections() throws Exception {
        assertEquals(512 << 10, CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES);
        assertEquals(32, CoreConfig.DEFAULT_STREAM_DATAGRAMS);
        var defaults = CoreConfig.builder().build();
        assertEquals(CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES, defaults.datagramStreamBytes());
        assertEquals(CoreConfig.DEFAULT_STREAM_DATAGRAMS, defaults.datagramStreamQueue());
        assertEquals(io.zmux.ZmuxConfig.DEFAULT_DATAGRAM_STREAM_BYTES, CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES);
        assertEquals(io.zmux.ZmuxConfig.DEFAULT_DATAGRAM_STREAM_QUEUE, CoreConfig.DEFAULT_STREAM_DATAGRAMS);

        long x = 3000;
        var l = new Link(true, x, 65535, 0);
        l.open();
        l.pump();
        for (int i = 0; i < 10; i++) l.send(i, 1000, DatagramMode.DATAGRAM_ONLY, true, DatagramSendOptions.INHERIT);
        assertEquals(7, l.counters().droppedOverflow(), "send side: drop-oldest at X");
        assertEquals(3, l.counters().sentDatagrams() - l.counters().droppedOverflow());
        l.drain();
        assertEquals(3, l.datagrams.size());
    }

    /** A relay group's datagrams share the stream's one send budget with its queued capsules. */
    @Test void aDatagramGroupCountsTheStreamsCapsules() throws Exception {
        var l = new Link(true, 6000, 1200, 0);
        l.open();
        l.pump();
        for (int i = 0; i < 3; i++) l.send(i, 2000, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        long capsules = l.st.packet().charge();
        assertTrue(capsules >= 2000, "capsules held: " + capsules);
        var data = ByteBuffer.wrap(new byte[4000]);
        var chunks = new StreamRecv.Chunk[4];
        for (int i = 0; i < 4; i++) chunks[i] = new StreamRecv.Chunk(data.slice(i * 1000, 1000), null, false);
        var thrown = assertThrows(CoreException.class, () -> l.a.admitDatagramGroup(l.st, 0, chunks, 1000, 4000,
                l.options(DatagramSendOptions.INHERIT), DatagramMode.DATAGRAM_ONLY, false, new CarrierCharge[4]));
        assertEquals(CoreException.DatagramDrop.QUEUE_OVERFLOW, thrown.datagramDrop());
    }

    @Test void sessionLimitIncludesProtectedCapsulesFromOtherStreams() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        l.open();
        l.trySend(0, 3000, DatagramMode.CAPSULE_ONLY);
        var dg = l.a.datagrams();
        assertEquals(3000, dg.sendBytes());
        var other = l.a.streams().openStream(true);
        assertFalse(dg.sendFits(null, 1, (1 << 20) - 2999, false));
        assertTrue(dg.sendFits(other, 1, (1 << 20) - 3000, false));
        l.drain();
        assertEquals(0, dg.sendBytes());
    }

    @Test void protectedCapsulesRefuseSessionDatagramsButNeverEvictForARefusal() throws Exception {
        var l = new Link(true, -1, 65535, 0);
        var dg = l.a.datagrams();
        int slots = l.a.cfg.datagramSendQueue();
        for (int i = 0; i < slots; i++) {
            if (i % 8 == 0) l.open();
            l.send(i, 100, DatagramMode.CAPSULE_ONLY, false, DatagramSendOptions.INHERIT);
        }
        var refused = assertThrows(CoreException.class, () -> l.a.sendDatagram(null, 0, new byte[1]));
        assertEquals(CoreException.DatagramDrop.QUEUE_OVERFLOW, refused.datagramDrop());
        assertEquals(slots * 100L, dg.sendBytes());
        l.trySend(42, 100, DatagramMode.DATAGRAM_ONLY);
        assertEquals(slots * 100L + 100, dg.sendBytes());
        l.trySend(43, 200, DatagramMode.CAPSULE_ONLY);
        assertEquals(slots * 100L + 200, dg.sendBytes());
    }

    /** Z3-T13 and lock 9 (Z17): a preferred packet above only the record limit cannot be a datagram, so it is a capsule. */
    @Test void aPreferredPacketAboveOnlyTheRecordLimitIsACapsule() throws Exception {
        var l = new Link(true, -1, 65535, 1000);
        l.open();
        l.pump();
        l.trySend(1, 2000, DatagramMode.DATAGRAM_OR_CAPSULE);
        l.drain();
        assertEquals(List.of(1L), l.capsules());
        assertEquals(0, l.counters().droppedTooLarge());
        assertEquals(1, l.counters().sentCapsules());
        assertTrue(l.datagrams.isEmpty());
    }

    /** The session refers to a packet stream only while it holds packets, however the stream ends. */
    @Test void aStreamIsListedOnlyWhileItHoldsPackets() throws Exception {
        for (int packets : new int[] {0, 1, 3}) {
            var l = new Link(true, -1, 65535, 0);
            l.open();
            var ended = l.st;
            PacketSend.Flow flow = l.a.packets.flow(ended, l.maxPacket);
            assertEquals(0, l.a.packets.listed(), "an idle stream");
            for (int i = 0; i < packets; i++) l.trySend(i, 3000, DatagramMode.CAPSULE_ONLY);
            l.open();
            l.trySend(9, 3000, DatagramMode.CAPSULE_ONLY);
            assertEquals(packets == 0 ? 1 : 2, l.a.packets.listed());
            l.a.sending().reset(ended, 1);
            l.pump();
            assertEquals(0, flow.entries(), packets + " packets");
            // A late packet is refused and lists nothing.
            var late = PacketSend.Entry.packet(5, ByteBuffer.wrap(packet(5, 100)), true);
            assertThrows(CoreException.class, () -> l.a.admitPacket(ended, late, 3000, l.options(DatagramSendOptions.INHERIT), DatagramMode.CAPSULE_ONLY, false));
            assertTrue(l.a.packets.listed() <= 1, "an ended stream");
            l.drain();
            assertEquals(0, l.a.packets.listed(), "everything sent");
        }
    }
}
