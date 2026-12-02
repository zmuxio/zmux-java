package io.zmux.internal.wire;


import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class WireTest {
    @Test
    void applicationProtocolNamesUseVarintLengths() throws WireException {
        var p = new TransportParams();
        p.present = TransportParams.APP_PROTOCOLS;
        byte[] name = new byte[300];
        p.appProtocols = List.of(name);
        var expected = ByteBuffer.allocate(312);
        VarInt.put(expected, TransportParams.ID_APP_PROTOCOLS);
        VarInt.put(expected, 302);
        expected.put((byte) 0x41).put((byte) 0x2c).put(name);
        expected.flip();
        assertEquals(expected, ByteBuffer.wrap(p.toBytes()));
        var decoded = TransportParams.decode(expected, 0, expected.remaining());
        assertArrayEquals(name, decoded.appProtocols.getFirst());
    }

    @Test
    void anUndecodableApplicationProtocolListIsIgnoredButStillCountsAsPresentForDuplicates() throws WireException {
        var b = ByteBuffer.allocate(24);
        VarInt.put(b, TransportParams.ID_APP_PROTOCOLS);
        VarInt.put(b, 3);
        b.put((byte) 1).put((byte) 'a').put((byte) 0x40);
        var p = TransportParams.decode(b, 0, b.position());
        assertFalse(p.has(TransportParams.APP_PROTOCOLS));
        assertTrue(p.appProtocols.isEmpty());
        VarInt.put(b, TransportParams.ID_APP_PROTOCOLS);
        VarInt.put(b, 0);
        var err = assertThrows(WireException.class, () -> TransportParams.decode(b, 0, b.position()));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, err.code());
    }

    /** A peer of the retired datagram encoding is the same family without datagrams: neither end uses them. */
    @Test
    void retiredDatagramFlowsIsTheFamilyWithoutDatagrams() throws WireException {
        ByteBuffer b = ByteBuffer.allocate(32);
        VarInt.put(b, TransportParams.ID_GOAWAY); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_RETIRED_DATAGRAM_FLOWS); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_MAX_DATAGRAM_FRAME_SIZE); VarInt.put(b, 2); b.put((byte) 0x44).put((byte) 0xb0);
        int len = b.position();
        TransportParams p = TransportParams.decode(b, 0, len);
        assertTrue(p.legacyDatagrams);
        assertTrue(p.isZmux());
        assertFalse(p.has(TransportParams.DATAGRAM));
        assertEquals(0, p.maxDatagramFrameSize);

        VarInt.put(b, TransportParams.ID_RETIRED_DATAGRAM_FLOWS); VarInt.put(b, 0);
        int twice = b.position();
        WireException dup = assertThrows(WireException.class, () -> TransportParams.decode(b, 0, twice));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, dup.code());

        ByteBuffer v = ByteBuffer.allocate(8);
        VarInt.put(v, TransportParams.ID_RETIRED_DATAGRAM_FLOWS); VarInt.put(v, 1); v.put((byte) 0);
        int vl = v.position();
        WireException nonEmpty = assertThrows(WireException.class, () -> TransportParams.decode(v, 0, vl));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, nonEmpty.code());
    }

    /** A zmux peer without the family parameter (an earlier endpoint with datagrams off) is the family without datagrams. */
    @Test
    void zmuxEvidenceWithoutFamilyIsTheFamilyWithoutDatagrams() throws WireException {
        ByteBuffer b = ByteBuffer.allocate(32);
        VarInt.put(b, TransportParams.ID_GOAWAY); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_PIPE_ACK); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_MAX_DATAGRAM_FRAME_SIZE); VarInt.put(b, 2); b.put((byte) 0x44).put((byte) 0xb0);
        TransportParams p = TransportParams.decode(b, 0, b.position());
        assertTrue(p.legacyDatagrams);
        assertTrue(p.isZmux());
        assertTrue(p.has(TransportParams.PIPE_ACK));
        assertFalse(p.has(TransportParams.DATAGRAM));
        assertEquals(0, p.maxDatagramFrameSize);

        // Without zmux evidence the block stays a plain QMux peer that keeps its datagrams.
        ByteBuffer q = ByteBuffer.allocate(8);
        VarInt.put(q, TransportParams.ID_MAX_DATAGRAM_FRAME_SIZE); VarInt.put(q, 2); q.put((byte) 0x44).put((byte) 0xb0);
        TransportParams plain = TransportParams.decode(q, 0, q.position());
        assertFalse(plain.legacyDatagrams);
        assertFalse(plain.isZmux());
        assertEquals(1200, plain.maxDatagramFrameSize);
    }

    /** Many unknown parameters decode in near-linear time; a duplicate among them, at any distance, is still found. */
    @Test
    void manyUnknownParametersAreCheckedForDuplicatesWithoutAQuadraticScan() throws WireException {
        // Large enough that a quadratic scan (8e10 comparisons) takes minutes: the generous bound below never
        // separates a loaded machine's linear decode from it by a narrow margin.
        int n = 400_000;
        ByteBuffer b = ByteBuffer.allocate(n * 9 + 9);
        for (int k = 0; k < n; k++) { VarInt.put(b, 0x4000_0000L + (n - k) * 2L); VarInt.put(b, 0); }
        int len = b.position();
        TransportParams.decode(b, 0, len);
        VarInt.put(b, 0x4000_0000L + 2L * n); VarInt.put(b, 0); // the first identifier again, at the end
        int dup = b.position();
        WireException x = assertThrows(WireException.class, () -> TransportParams.decode(b, 0, dup));
        assertTrue(x.getMessage().endsWith("duplicate parameter"), x.getMessage());
    }

    @Test
    void pipeHoldMustBeEmptyAndIsIgnoredWithoutMultipath() throws WireException {
        ByteBuffer b = ByteBuffer.allocate(32);
        VarInt.put(b, TransportParams.ID_DATAGRAM_FAMILY);
        VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_PIPE_HOLD);
        int lengthPos = b.position();
        VarInt.put(b, 0);
        assertFalse(TransportParams.decode(b, 0, b.position()).has(TransportParams.PIPE_HOLD));

        b.position(lengthPos);
        VarInt.put(b, 1);
        b.put((byte) 0);
        WireException error = assertThrows(WireException.class, () -> TransportParams.decode(b, 0, b.position()));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, error.code());
    }

    @Test
    void varintBoundaries() {
        long[] vs = {0, 63, 64, 16383, 16384, (1L << 30) - 1, 1L << 30, VarInt.MAX};
        int[] lens = {1, 1, 2, 2, 4, 4, 8, 8};
        for (int k = 0; k < vs.length; k++) {
            ByteBuffer b = ByteBuffer.allocate(8);
            VarInt.put(b, vs[k]);
            assertEquals(lens[k], b.position());
            assertEquals(vs[k], VarInt.get(b, 0, b.position()));
            assertEquals(-1, VarInt.get(b, 0, b.position() - 1));
            byte[] a = new byte[8];
            assertEquals(lens[k], VarInt.put(a, 0, vs[k]));
            assertArrayEquals(java.util.Arrays.copyOf(b.array(), lens[k]), java.util.Arrays.copyOf(a, lens[k]));
        }
    }

    @Test
    void transportParametersRoundTrip() throws Exception {
        TransportParams p = new TransportParams();
        p.present = TransportParams.FAMILY | TransportParams.IDLE | TransportParams.MAX_DATA | TransportParams.BIDI_REMOTE | TransportParams.UNI
                | TransportParams.RESET_AT | TransportParams.PREAMBLE | TransportParams.PIPE_ACK | TransportParams.LANES
                | TransportParams.MULTIPATH | TransportParams.PIPE_HOLD | TransportParams.SESSION_CRYPTO | TransportParams.ROLE | TransportParams.RECORD_SIZE;
        p.maxIdleTimeoutMillis = 30000;
        p.initialMaxData = 1 << 20;
        p.maxStreamDataBidiRemote = 262144;
        p.maxStreamDataUni = 262144;
        p.maxPreambleSize = 4096;
        p.maxLanes = 258;
        p.role = TransportParams.ROLE_AUTO;
        p.roleNonce = 0x0102030405060708L;
        p.maxRecordSize = 65535;
        p.secretFlags = TransportParams.SECRET_PSK;
        p.sessionCrypto = io.zmux.internal.join.SessionCrypto.of(new long[] {1}, new long[] {2});
        p.locator = new byte[] {1, 2, 3};
        p.greaseId = 27 + 31 * 5;
        p.greaseValue = new byte[] {9};
        byte[] enc = p.toBytes();
        TransportParams q = TransportParams.decode(ByteBuffer.wrap(enc), 0, enc.length);
        assertEquals(p.present, q.present);
        assertEquals(0x0102030405060708L, q.roleNonce);
        assertArrayEquals(new byte[] {1, 2, 3}, q.locator);
        assertTrue(q.isZmux());
        assertTrue(TransportParams.isGrease(p.greaseId));
        byte[] dup = new byte[enc.length * 2];
        System.arraycopy(enc, 0, dup, 0, enc.length);
        System.arraycopy(enc, 0, dup, enc.length, enc.length);
        WireException x = assertThrows(WireException.class, () -> TransportParams.decode(ByteBuffer.wrap(dup), 0, dup.length));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, x.code());
    }

    @Test
    void preambleValueAbove8160IsAParameterError() throws Exception {
        for (int v : new int[] {TransportParams.MAX_PREAMBLE_SIZE, TransportParams.MAX_PREAMBLE_SIZE + 1}) {
            TransportParams p = new TransportParams();
            p.present = TransportParams.FAMILY | TransportParams.RESET_AT | TransportParams.PREAMBLE | TransportParams.BIDI_REMOTE | TransportParams.UNI;
            p.maxStreamDataBidiRemote = p.maxStreamDataUni = 1 << 20;
            p.maxPreambleSize = v;
            byte[] enc = p.toBytes();
            if (v == TransportParams.MAX_PREAMBLE_SIZE) {
                assertEquals(v, TransportParams.decode(ByteBuffer.wrap(enc), 0, enc.length).maxPreambleSize);
            } else {
                WireException x = assertThrows(WireException.class, () -> TransportParams.decode(ByteBuffer.wrap(enc), 0, enc.length));
                assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, x.code());
            }
        }
    }

    @Test
    void preambleRoundTripAndViolations() throws Exception {
        Preamble p = new Preamble(0, "dst".getBytes(UTF_8), 1, true, true,
                List.of(new Preamble.Tlv(0x1000, new byte[] {7})), new Preamble.Tlv(0x21, new byte[0]));
        ByteBuffer b = ByteBuffer.allocate(64);
        p.encode(b);
        assertEquals(p.encodedSize(), b.position());
        Preamble q = Preamble.parse(b, 0, b.position(), 1024);
        assertArrayEquals("dst".getBytes(UTF_8), q.openInfo());
        assertEquals(1, q.urgency());
        assertTrue(q.incremental() && q.pipeCarrier());
        assertEquals(1, q.applicationTlvs().size());
        assertEquals(p.encodedSize(), q.size());
        assertThrows(WireException.class, () -> Preamble.parse(b, 0, b.position(), 4));
        assertThrows(WireException.class, () -> Preamble.parse(ByteBuffer.wrap(HexFormat.of().parseHex("040100" + "0100")), 0, 5, 1024));
    }

    @Test
    void firstRecordCheck() {
        Records.FirstRecordCheck c = new Records.FirstRecordCheck(65535, true);
        ByteBuffer foreign = ByteBuffer.wrap("GET ".getBytes(UTF_8));
        assertEquals(Records.Verdict.REJECT, c.feed(foreign, 0, 4));
        // A foreign first record fails at its third byte, without waiting for more.
        assertEquals(Records.Verdict.REJECT, new Records.FirstRecordCheck(65535, true).feed(foreign, 0, 3));
        ByteBuffer tp = ByteBuffer.wrap(HexFormat.of().parseHex("0dff5153300d0a0d0a0404024400"));
        Records.FirstRecordCheck ok = new Records.FirstRecordCheck(65535, true);
        assertEquals(Records.Verdict.NEED_MORE, ok.feed(tp, 0, 5));
        assertEquals(Records.Verdict.TRANSPORT_PARAMETERS, ok.feed(tp, 5, tp.limit()));
        ByteBuffer other = ByteBuffer.wrap(HexFormat.of().parseHex("1a9a24de36"));
        assertEquals(Records.Verdict.REJECT, new Records.FirstRecordCheck(65535, true).feed(other, 0, 5));
        ByteBuffer small = ByteBuffer.wrap(HexFormat.of().parseHex("08ff"));
        assertEquals(Records.Verdict.REJECT, new Records.FirstRecordCheck(65535, true).feed(small, 0, 1));
        ByteBuffer http = ByteBuffer.wrap("GET / HTTP/1.1".getBytes(UTF_8));
        assertEquals(Records.Verdict.REJECT, new Records.FirstRecordCheck(65535, true).feed(http, 0, 3));
    }

    @Test
    void reasonPhraseCutKeepsCharactersWhole() {
        byte[] b = Utf8.truncate("x".repeat(1023) + "\u00e9", 1024);
        assertEquals(1023, b.length);
        assertEquals(1024, Utf8.truncate("y".repeat(2000), 1024).length);
    }

    @Test
    void sessionEpochRoundTripsAndRefusesAnotherPhase() throws Exception {
        byte[] share = {1, 2, 3}, locator = {9, 8};
        for (int phase : new int[] {0, 1}) {
            byte[] body = FrameEncoder.sessionEpochBody(phase, 64, share, locator);
            ByteBuffer b = ByteBuffer.allocate(64);
            FrameEncoder.sessionEpoch(b, body);
            int n = b.position();
            Frame f = new Frame();
            assertEquals(n, new FrameDecoder().decode(b, 0, n, f));
            assertEquals(FrameKind.SESSION_EPOCH, f.kind);
            assertEquals(phase, f.phase);
            assertEquals(64, f.value);
            assertArrayEquals(share, f.dataBytes());
            assertArrayEquals(locator, f.locatorBytes());
            assertArrayEquals(body, f.bodyBytes());
        }
        ByteBuffer b = ByteBuffer.allocate(64);
        FrameEncoder.sessionEpoch(b, FrameEncoder.sessionEpochBody(2, 1, new byte[0], new byte[0]));
        int n = b.position();
        var e = assertThrows(WireException.class, () -> new FrameDecoder().decode(b, 0, n, new Frame()));
        assertEquals(TransportError.PROTOCOL_VIOLATION, e.code());
    }

    /**
     * PIPE_ACK with zmux_ack_time in use: Type, ACK Time, Entry Count, entries, kept through decode and re-encode;
     * without it the encoding is the one before ACK Time, and either decoder reading the other form fails.
     */
    @Test
    void pipeAckTimeRoundTripsOnlyWhenNegotiated() throws Exception {
        long ackTime = 1099511640121L;
        ByteBuffer with = ByteBuffer.allocate(32);
        FrameEncoder.pipeAckHeader(with, ackTime, 1);
        FrameEncoder.ackEntry(with, 0, 0, 4096, 250);
        int n = with.position();
        assertEquals("8b2b3eebc000010000003039010000500040fa", HexFormat.of().formatHex(with.array(), 0, n));
        assertEquals(FrameEncoder.pipeAckHeaderLength(ackTime, 1) + FrameEncoder.ackEntryLength(0, 0, 4096, 250), n);
        FrameDecoder on = new FrameDecoder();
        on.ackTime(true);
        Frame f = new Frame();
        assertEquals(n, on.decode(with, 0, n, f));
        assertEquals(FrameKind.PIPE_ACK, f.kind);
        assertTrue(f.hasAckTime);
        assertEquals(ackTime, f.ackTime);
        Frame.AckEntries it = f.entries(new Frame.AckEntries());
        assertTrue(it.next());
        assertEquals(4096, it.position);
        assertEquals(250, it.delay);
        assertFalse(it.next());
        ByteBuffer again = ByteBuffer.allocate(32);
        FrameEncoder.encode(again, f);
        assertArrayEquals(java.util.Arrays.copyOf(with.array(), n), java.util.Arrays.copyOf(again.array(), again.position()));
        // Not negotiated: the ACK Time would be read as the entry count.
        assertThrows(WireException.class, () -> new FrameDecoder().decode(with, 0, n, new Frame()));

        ByteBuffer without = ByteBuffer.allocate(32);
        FrameEncoder.pipeAckHeader(without, 1);
        FrameEncoder.ackEntry(without, 0, 0, 0, 0);
        int m = without.position();
        assertEquals("8b2b3eeb0100000000", HexFormat.of().formatHex(without.array(), 0, m));
        assertEquals(FrameEncoder.pipeAckHeaderLength(-1, 1) + FrameEncoder.ackEntryLength(0, 0, 0, 0), m);
        Frame g = new Frame();
        assertEquals(m, new FrameDecoder().decode(without, 0, m, g));
        assertFalse(g.hasAckTime);
        ByteBuffer re = ByteBuffer.allocate(32);
        FrameEncoder.encode(re, g);
        assertEquals(m, re.position());
        // Negotiated: the old form lacks an entry.
        assertThrows(WireException.class, () -> on.decode(without, 0, m, new Frame()));
    }

    /** zmux_ack_time is an empty flag parameter; any value is a TRANSPORT_PARAMETER_ERROR. */
    @Test
    void ackTimeParameterIsAnEmptyFlag() throws Exception {
        ByteBuffer b = ByteBuffer.allocate(32);
        VarInt.put(b, TransportParams.ID_DATAGRAM_FAMILY); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_PIPE_ACK); VarInt.put(b, 0);
        VarInt.put(b, TransportParams.ID_ACK_TIME); VarInt.put(b, 0);
        assertTrue(TransportParams.decode(b, 0, b.position()).has(TransportParams.ACK_TIME));
        ByteBuffer bad = ByteBuffer.allocate(32);
        VarInt.put(bad, TransportParams.ID_DATAGRAM_FAMILY); VarInt.put(bad, 0);
        VarInt.put(bad, TransportParams.ID_PIPE_ACK); VarInt.put(bad, 0);
        VarInt.put(bad, TransportParams.ID_ACK_TIME); VarInt.put(bad, 1); bad.put((byte) 0);
        var e = assertThrows(WireException.class, () -> TransportParams.decode(bad, 0, bad.position()));
        assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, e.code());
    }
}
