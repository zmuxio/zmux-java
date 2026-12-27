package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;

import java.util.Locale;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.CapacityLimits;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameKind;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A virtual-clock simulation of two sessions over one carrier, the regression base of the acknowledgement rules and
 * the carrier queue limiter. The report runs with ZMUX_ACK_SIM=1: link rate x RTT x traffic x carrier kind over
 * ZMUX_ACK_SEEDS seeds (3) with delay jitter; ZMUX_ACK_ONLY limits it to one traffic mode.
 */
@Timeout(300)
class AckSimTest {
    private static final long MS = Time.MILLISECOND;
    private static final long US = Time.MICROSECOND;

    /** One direction of a carrier: a serialising bottleneck of rate bytes per second, then a fixed delay. */
    static final class Link {
        final double rate;
        long delay;
        long jitter;
        long rnd;
        long free;
        long last;
        /**
         * A TCP below losing this share of its 1448-byte segments: a message with a lost segment arrives one round
         * trip (2 x delay) late and holds back every message after it.
         */
        double loss;
        long lrnd;
        /**
         * A TCP below whose receive window stays at window bytes: a message leaves only once the byte window bytes
         * before its end arrived and the acknowledgement of it returned (delay); 0: none.
         */
        long window;
        long bytes;
        /** [cumulative bytes through a message, its arrival] while window applies. */
        final ArrayDeque<long[]> arr = new ArrayDeque<>();
        /** From dropAt (0: never) the bottleneck runs at dropRate; maxQueue is its largest queue, as delay, from queueFrom. */
        long dropAt, queueFrom;
        double dropRate;
        long maxQueue;
        final ArrayDeque<long[]> at = new ArrayDeque<>();
        final ArrayDeque<byte[]> data = new ArrayDeque<>();

        Link(double rate, long delay) {
            this.rate = rate;
            this.delay = delay;
        }

        long extra() {
            if (jitter <= 0) return 0;
            rnd ^= rnd << 13;
            rnd ^= rnd >>> 7;
            rnd ^= rnd << 17;
            return Long.remainderUnsigned(rnd, jitter);
        }

        void send(long now, byte[] b) {
            bytes += b.length;
            long start = Math.max(free, now);
            if (window > 0 && bytes > window) {
                long lim = bytes - window;
                while (!arr.isEmpty() && arr.peek()[0] < lim) arr.poll();
                if (!arr.isEmpty()) start = Math.max(start, arr.peek()[1] + delay);
            }
            double r = dropAt > 0 && now >= dropAt ? dropRate : rate;
            if (queueFrom > 0 && now >= queueFrom) maxQueue = Math.max(maxQueue, start - now);
            free = start + (long) (b.length * 1e9 / r);
            long ex = extra();
            if (loss > 0) {
                int segs = (b.length + 1447) / 1448;
                lrnd ^= lrnd << 13;
                lrnd ^= lrnd >>> 7;
                lrnd ^= lrnd << 17;
                if (Long.remainderUnsigned(lrnd, 1_000_000_000L) / 1e9 < 1 - Math.pow(1 - loss, segs)) ex += 2 * delay;
            }
            long t = Math.max(free + delay + ex, last);
            last = t;
            at.add(new long[] {t});
            data.add(b);
            if (window > 0) arr.add(new long[] {bytes, t});
        }

        double queued(long now) {
            return Math.max(free - now, 0) * rate / 1e9;
        }

        long head() {
            return at.isEmpty() ? Time.NEVER : at.peek()[0];
        }
    }

    record Cfg(Framing framing, boolean lowWater, int maxRecord, double rate, long rtt, long dur, int appBytes,
               long appEvery, long seed, long jitter, long start, Opts opts) {
        Cfg(Framing framing, boolean lowWater, int maxRecord, double rate, long rtt, long dur, int appBytes,
            long appEvery, long seed, long jitter, long start) {
            this(framing, lowWater, maxRecord, rate, rtt, dur, appBytes, appEvery, seed, jitter, start, Opts.NONE);
        }

        static Cfg bulk(Framing f, double rate, long rtt, long dur) {
            return new Cfg(f, false, 0, rate, rtt, dur, 0, 0, 0, 0, 0);
        }

        /** A bulk transfer of 64 KiB messages. */
        static Cfg messages(double rate, long rtt, long dur, Opts o) {
            return new Cfg(Framing.RECORDS, false, 65525, rate, rtt, dur, 0, 0, 0, 0, 0, o);
        }
    }

    /**
     * bidi: the server writes back on the same stream as fast as the session allows (both directions of the one pipe
     * saturated); downRate: the server-to-client bottleneck (0: rate); multipath: a multipath session on its one
     * pipe; loss: segment loss of the TCP below both links; downWindow: a TCP receive window on the server-to-client
     * link; ackTime: both endpoints send zmux_ack_time.
     */
    record Opts(boolean bidi, double downRate, boolean multipath, double loss, long downWindow, boolean ackTime,
                long dropAt, double dropTo, long queueFrom) {
        static final Opts NONE = new Opts(false, 0, false, 0, 0, true);

        Opts(boolean bidi, double downRate, boolean multipath, double loss, long downWindow, boolean ackTime) {
            this(bidi, downRate, multipath, loss, downWindow, ackTime, 0, 0, 0);
        }

        Opts noAckTime() { return new Opts(bidi, downRate, multipath, loss, downWindow, false, dropAt, dropTo, queueFrom); }
    }

    record Result(long srtt, long minRtt, double rate, double goodput, double acksPerSec, double revGoodput, long maxQueue) {
        @Override public String toString() {
            return String.format(Locale.ROOT, "srtt %.2f ms min_rtt %.2f ms R_p %.1f MB/s goodput %.1f MB/s PIPE_ACK %.0f/s reverse goodput %.2f MB/s max queue %.1f ms",
                    srtt / 1e6, minRtt / 1e6, rate / 1e6, goodput / 1e6, acksPerSec, revGoodput / 1e6, maxQueue / 1e6);
        }
    }

    /** One endpoint with its outbound link. */
    static final class End {
        final Session s;
        final Link out;
        final Framing framing;
        final boolean lowWater;
        int acks;
        final Batch b = new Batch();
        final List<HeldControlTest.Sent> frames = new ArrayList<>();
        final FrameDecoder dec = new FrameDecoder();
        final Frame frame = new Frame();
        /** The ACK Times of the PIPE_ACKs this endpoint sent; -1 for one without. */
        final List<Long> ackTimes = new ArrayList<>();

        End(Session s, Link out, Framing framing, boolean lowWater) {
            this.s = s;
            this.out = out;
            this.framing = framing;
            this.lowWater = lowWater;
        }

        private boolean granted, shared, requested;

        /**
         * Writes only on the session's grants, as the runtime's carrier writers do: a record request of the lane, or
         * shared work the session routes to it. Without this the endpoint polls its lane at every step, a turn the
         * runtime never gives (a pipe the limiter holds gets no stream grant).
         */
        End granted() {
            granted = true;
            s.pipes().sharedWriter(() -> shared = true);
            s.pipes().writer(0, 0, () -> requested = true, () -> { });
            shared = true;
            return this;
        }

        /** Whether the writer has a turn now. */
        private boolean turn() {
            if (!granted) return true;
            if (shared) {
                shared = false;
                s.routeOutput();
            }
            if (!requested) return false;
            requested = false;
            return true;
        }

        void flush(long now) throws Exception {
            for (int i = 0; i < 1000; i++) {
                if (lowWater && out.queued(now) >= 256 << 10) return;
                if (!turn()) return;
                if (!s.pollReady(0, 0, b, Session.DEFAULT_BATCH, 0, now, () -> -1)) return;
                if (framing == Framing.RECORDS) {
                    for (ByteBuffer m : BatchFixture.messages(b)) {
                        byte[] a = new byte[m.remaining()];
                        m.get(a);
                        count(a, true);
                        out.send(now, a);
                    }
                } else {
                    byte[] a = BatchFixture.flat(b);
                    count(a, false);
                    out.send(now, a);
                }
                s.writeDone(b, null, now);
            }
            fail("writer spins");
        }

        private void count(byte[] a, boolean message) throws Exception {
            if (!message) {
                frames.clear();
                HeldControlTest.decode(a, frames, s.features().ackTime());
                for (HeldControlTest.Sent f : frames) if (f.kind() == FrameKind.PIPE_ACK) acks++;
                return;
            }
            // A message is one record's frames, without a length prefix.
            ByteBuffer bb = ByteBuffer.wrap(a);
            dec.ackTime(s.features().ackTime());
            for (int j = 0; j < a.length; ) {
                j += dec.decode(bb, j, a.length, frame);
                if (frame.kind == FrameKind.PIPE_ACK) {
                    acks++;
                    if (ackTimes.size() < 1024) ackTimes.add(frame.hasAckTime ? frame.ackTime : -1);
                }
            }
        }

        void deliver(long now, Link in) {
            while (in.head() <= now) {
                in.at.poll();
                byte[] m = in.data.poll();
                ByteBuffer bb = ByteBuffer.wrap(m);
                if (framing == Framing.RECORDS) s.receiveMessage(0, 0, new ReadBuf(bb, null), bb, 0, m.length, now);
                else assertEquals(m.length, s.receive(0, 0, new ReadBuf(bb, null), bb, 0, m.length, now));
            }
        }
    }

    private static Session session(CoreConfig.Role role, CarrierInfo info, long t0, Opts o) {
        var b = CoreConfig.builder().role(role).transportRole(role);
        var params = b.local();
        if (o.multipath()) {
            var random = new java.util.Random(role == CoreConfig.Role.INITIATOR ? 1 : 2);
            b.random(random).sessionPolicy(new CoreSessionPolicy(CapacityLimits.defaults().withSteadyAttachments(2))).psk(new byte[32])
                    .declaredEndToEnd(true);
            params.present |= io.zmux.internal.wire.TransportParams.MULTIPATH | io.zmux.internal.wire.TransportParams.SESSION_CRYPTO;
            params.secretFlags |= io.zmux.internal.wire.TransportParams.SECRET_PSK;
            params.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
            random.nextBytes(params.sessionNonce);
        }
        if (o.bidi()) {
            // Many streams in the real workload: stream credit never binds.
            params.maxStreamDataBidiLocal = 64L << 20;
            params.maxStreamDataBidiRemote = 64L << 20;
        }
        if (!o.ackTime()) params.present &= ~io.zmux.internal.wire.TransportParams.ACK_TIME;
        Session s = new Session(b.build(), t0);
        s.attachBootstrap(info, info);
        return s;
    }

    @Test void dataLaneWritesWhileLaneZeroAcknowledges() throws Exception {
        var info = new CarrierInfo(Framing.BYTES, false, true, true, true);
        Session client = session(CoreConfig.Role.INITIATOR, info, 0, MP_BIDI);
        Session peer = session(CoreConfig.Role.RESPONDER, info, 0, MP_BIDI);
        HeldControlTest.pump(client, peer);
        CloseWaitSimTest.lane(client, peer);
        Pipe pipe = client.pipes.get(0);
        long now = 50 * MS;
        client.setNow(now);
        Poke.set(pipe.mp().link, "ackPair", true);
        Stream stream = client.streams.openStream(true);
        client.send.write(stream, ByteBuffer.wrap(new byte[]{7}), false);
        int[] grants = {0};
        boolean[] shared = {false};
        client.pipes.writer(0, 1, () -> grants[0]++, null);
        client.pipes.sharedWriter(() -> shared[0] = true);
        Batch ack = new Batch();
        assertTrue(client.pollTransmit(0, 0, ack, Session.DEFAULT_BATCH, now));
        var frames = new ArrayList<HeldControlTest.Sent>();
        HeldControlTest.decode(BatchFixture.flat(ack), frames, client.features().ackTime());
        assertEquals(List.of(FrameKind.PIPE_ACK), frames.stream().map(HeldControlTest.Sent::kind).toList());

        assertTrue(shared[0], "the ACK handoff must publish the pending stream");
        client.routeOutput();
        Batch data = new Batch();
        assertEquals(1, grants[0], "lane 1 must receive the stream grant");
        assertTrue(client.pollTransmit(0, 1, data, Session.DEFAULT_BATCH, now));
        assertSame(pipe.out().lane(1), pipe.out().boundLane(stream));
        client.writeDone(data, null, now);
        client.writeDone(ack, null, now);
        client.finishClose();
        peer.finishClose();
    }

    /** Sends one stream from client to server over c and reports the client's estimates. */
    static Result run(Cfg c) throws Exception {
        return run(c, new End[2]);
    }

    /** As run(c); ends receives the client and the server. */
    static Result run(Cfg c, End[] ends) throws Exception {
        CarrierInfo info = new CarrierInfo(c.framing(), false, false, false, c.lowWater(), null, null, "", 0, "", c.maxRecord(), false, 0, false);
        long t0 = Time.SECOND;
        Opts o = c.opts();
        Link up = new Link(c.rate(), c.rtt() / 2), down = new Link(o.downRate() > 0 ? o.downRate() : c.rate(), c.rtt() / 2);
        down.window = o.downWindow();
        up.loss = o.loss();
        up.lrnd = 0x2545f4914f6cdd1dL;
        down.loss = o.loss();
        down.lrnd = 0x9e3779b97f4a7c15L;
        if (o.dropAt() > 0) {
            up.dropAt = t0 + o.dropAt();
            up.dropRate = o.dropTo();
            up.queueFrom = t0 + o.queueFrom();
        }
        if (c.seed() != 0) {
            up.jitter = c.jitter();
            up.rnd = c.seed() * 0x9e3779b97f4a7c15L | 1;
            down.jitter = c.jitter();
            down.rnd = c.seed() * 0xc2b2ae3d27d4eb4fL | 1;
        }
        End cl = new End(session(CoreConfig.Role.INITIATOR, info, t0, o), up, c.framing(), c.lowWater()).granted();
        End sv = new End(session(CoreConfig.Role.RESPONDER, info, t0, o), down, c.framing(), c.lowWater()).granted();
        ends[0] = cl;
        ends[1] = sv;
        ByteBuffer chunk = ByteBuffer.allocate(256 << 10);
        ByteBuffer rbuf = ByteBuffer.allocate(1 << 20);
        Stream st = null, rs = null;
        long read = 0, readWarm = 0, back = 0, backWarm = 0;
        int acksWarm = 0;
        long warm = t0 + c.dur() / 4, end = t0 + c.dur();
        boolean warmed = false;
        long now = t0, nextApp = t0 + c.start();
        while (now < end) {
            cl.s.setNow(now);
            sv.s.setNow(now);
            if (DeadlineFixture.next(cl.s) <= now) cl.s.handleTimeout(now);
            if (DeadlineFixture.next(sv.s) <= now) sv.s.handleTimeout(now);
            cl.deliver(now, down);
            sv.deliver(now, up);
            assertNull(cl.s.error());
            assertNull(sv.s.error());
            if (st == null && cl.s.established() && now >= t0 + c.start()) st = cl.s.streams().openStream(true);
            if (st != null && c.appBytes() > 0) {
                for (; nextApp <= now; nextApp += c.appEvery()) {
                    cl.s.sending().write(st, chunk.clear().limit(c.appBytes()), false);
                }
            } else if (st != null) {
                while (cl.s.sending().write(st, chunk.clear(), false) == chunk.capacity()) {
                    // keep the send buffer full
                }
            }
            if (rs == null) rs = sv.s.streams().acceptStream(true);
            if (rs != null) {
                for (int n; (n = sv.s.receiving().read(rs, rbuf.clear()).n()) > 0; ) read += n;
                while (o.bidi() && sv.s.sending().write(rs, chunk.clear(), false) == chunk.capacity()) {
                    // the reverse direction kept full as well
                }
            }
            if (st != null && o.bidi()) {
                for (int n; (n = cl.s.receiving().read(st, rbuf.clear()).n()) > 0; ) back += n;
            }
            cl.flush(now);
            sv.flush(now);
            if (!warmed && now >= warm) {
                warmed = true;
                readWarm = read;
                backWarm = back;
                acksWarm = sv.acks;
            }
            long next = now + 50 * US;
            if (c.appBytes() > 0) next = Math.min(next, nextApp);
            next = Math.min(next, DeadlineFixture.next(cl.s));
            next = Math.min(next, DeadlineFixture.next(sv.s));
            next = Math.min(next, up.head());
            next = Math.min(next, down.head());
            now = Math.max(next, now + 1);
        }
        AckEngine.Send ps = cl.s.pipes().get(0).out().snd;
        double secs = (c.dur() - c.dur() / 4) / 1e9;
        return new Result(ps.rtt().smoothed(), ps.rtt().min(), ps.re().value(), (read - readWarm) / secs, (sv.acks - acksWarm) / secs,
                (back - backWarm) / secs, up.maxQueue);
    }

    /**
     * A carrier paced by the limiter carries a bulk transfer at the link rate on a long path: the pacing deadline must
     * not move with the events that read it (pacing then degenerates to bursts released by acknowledgements).
     */
    @Test void pacedBulkFillsTheLink() throws Exception {
        for (long rtt : new long[] {10, 80}) {
            Cfg c = Cfg.bulk(Framing.BYTES, 20e6, rtt * MS, 3 * Time.SECOND);
            Result r = run(c);
            assertTrue(r.goodput() >= 0.95 * c.rate(), "rtt " + rtt + " ms: " + r);
        }
    }

    /**
     * A sparse record below the threshold is acknowledged at once (MULTIPATH.md 6.3 rule 2a): the smoothed and the
     * minimum RTT are the path's, not the path's plus zmux_max_ack_delay.
     */
    @Test void aSparseRecordKeepsTheRttOfThePath() throws Exception {
        Cfg c = new Cfg(Framing.RECORDS, false, 65525, 50e6, 10 * MS, 2 * Time.SECOND, 4 << 10, 40 * MS, 0, 0, 0);
        Result r = run(c);
        assertTrue(r.minRtt() <= 11 * MS && r.srtt() <= 12 * MS, r.toString());
    }

    private static final Opts BIDI = new Opts(true, 0, false, 0, 0, true);
    private static final Opts MP_BIDI = new Opts(true, 0, true, 0, 0, true);

    /**
     * A pipe loaded in both directions on a carrier that never refuses a write leaves its initial R_p although its
     * writer is given turns while the limiter holds the pipe (arriving data wakes it): such a turn that ends while
     * data waits is a bottleneck moment, not an application-limited one. Marking one
     * application-limited left every byte in flight in a bubble, so no bottleneck sample ever moved R_p off 1 MB/s.
     */
    @Test void heldTurnsKeepSamples() throws Exception {
        Cfg c = Cfg.messages(50e6, 200 * MS, 20 * Time.SECOND, MP_BIDI);
        Result r = run(c);
        assertTrue(r.goodput() >= 0.85 * c.rate() && r.revGoodput() >= 0.85 * c.rate(), r.toString());
    }

    /**
     * Acknowledgements that wait behind the peer's data (a slow reverse bottleneck, a small reverse TCP window) or
     * behind loss repair on the reverse path stretch the RTT without any queue of the pipe's own. With zmux_ack_time
     * in use the limiter takes the forward delay from PIPE_ACK's ACK Time and widens its in-flight cap by the reverse
     * excess; counting that delay as a forward queue held these pipes to 0.7 to 14 of 50 MB/s.
     */
    @Test void reverseDelayIsNotAQueue() throws Exception {
        record Case(String name, Cfg c, double min) {}
        for (Case k : List.of(
                new Case("reverse 2 MB/s", Cfg.messages(50e6, 200 * MS, 30 * Time.SECOND, new Opts(true, 2e6, false, 0, 0, true)), 0.85),
                new Case("reverse window 109 KB", Cfg.messages(50e6, 200 * MS, 30 * Time.SECOND, new Opts(true, 0, false, 0, 109184, true)), 0.85),
                new Case("multipath, reverse 545 kB/s", Cfg.messages(50e6, 200 * MS, 30 * Time.SECOND, new Opts(true, 545e3, true, 0, 0, true)), 0.75),
                new Case("1 % loss both ways, 50 ms", Cfg.messages(50e6, 50 * MS, 20 * Time.SECOND, new Opts(true, 0, true, 0.01, 0, true)), 0.8))) {
            Result r = run(k.c());
            assertTrue(r.goodput() >= k.min() * k.c().rate(), k.name() + ": " + r);
        }
    }

    /**
     * zmux_ack_time negotiated: every PIPE_ACK carries ACK Time, increasing with the clock. Sent by one endpoint only
     * (a peer that predates it): PIPE_ACK keeps the encoding without it, and the limiter has no forward delay, so it
     * takes the whole RTT sample as the queue's (u_q = u) and keeps no reverse excess.
     */
    @Test void ackTimeOnlyWhenNegotiated() throws Exception {
        Cfg on = Cfg.messages(50e6, 20 * MS, 2 * Time.SECOND, BIDI);
        End[] ends = new End[2];
        run(on, ends);
        for (End e : ends) {
            assertFalse(e.ackTimes.isEmpty());
            long prev = 0;
            for (long t : e.ackTimes) {
                assertTrue(t >= prev, "ACK Time " + t + " after " + prev);
                prev = t;
            }
            assertTrue(e.s.features().ackTime());
            assertTrue((boolean) Poke.get(limiter(e), "fwdHas"));
        }
        run(Cfg.messages(50e6, 20 * MS, 2 * Time.SECOND, BIDI.noAckTime()), ends);
        for (End e : ends) {
            assertFalse(e.ackTimes.isEmpty());
            for (long t : e.ackTimes) assertEquals(-1, t, "a PIPE_ACK with ACK Time without zmux_ack_time");
            assertFalse(e.s.features().ackTime());
            Limiter l = limiter(e);
            assertFalse((boolean) Poke.get(l, "fwdHas"));
            assertFalse(l.rev.has(), "a reverse excess without a forward delay");
            assertEquals(0L, (long) Poke.get(l, "revOnly"));
        }
    }

    /**
     * A bottleneck that drops to a fifth builds a queue until the estimates follow; R_p is a maximum over 10 round
     * trips, so the cap and the variable-delay term of D_p must not let that queue grow past the latency bound of a
     * probe.
     */
    @Test void rateDropIsBoundedWithinAProbe() throws Exception {
        Cfg c = Cfg.messages(12.5e6, 100 * MS, 15 * Time.SECOND,
                new Opts(false, 0, false, 0, 0, true, 5 * Time.SECOND, 2.5e6, 7500 * MS));
        Result r = run(c);
        assertTrue(r.maxQueue() <= 300 * MS && r.goodput() >= 0.6 * 2.5e6, "queue from 2.5 s after the drop: " + r);
    }

    private static Limiter limiter(End e) {
        Limiter l = (Limiter) Poke.get(e.s.pipes().get(0).out().pace, "lim");
        assertNotNull(l);
        return l;
    }

    /** The matrix report (ZMUX_ACK_SIM=1). */
    @Test void matrix() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(System.getenv("ZMUX_ACK_SIM") != null, "set ZMUX_ACK_SIM=1");
        String seedsEnv = System.getenv("ZMUX_ACK_SEEDS");
        int seeds = seedsEnv != null ? Integer.parseInt(seedsEnv) : 3;
        String only = System.getenv("ZMUX_ACK_ONLY");
        String[] modes = {"bulk", "app-4k/10ms", "app-60k/30ms", "msg-64k"};
        for (boolean qb : new boolean[] {false, true}) {
            for (String m : modes) {
                if (only != null && !only.equals(m)) continue;
                for (double rate : new double[] {5e6, 20e6, 50e6, 200e6}) {
                    for (long rtt : new long[] {1, 10, 20, 80}) {
                        StringBuilder line = new StringBuilder();
                        double minG = Double.MAX_VALUE, maxG = 0;
                        for (int seed = 1; seed <= seeds; seed++) {
                            Framing f = m.startsWith("bulk") || m.startsWith("app-4k") ? Framing.BYTES : Framing.RECORDS;
                            int maxRec = f == Framing.RECORDS ? 65525 : 0;
                            int app = m.equals("app-4k/10ms") ? 4 << 10 : m.equals("app-60k/30ms") ? 60 << 10 : 0;
                            long every = m.equals("app-4k/10ms") ? 10 * MS : m.equals("app-60k/30ms") ? 30 * MS : 0;
                            Cfg c = new Cfg(f, qb, maxRec, rate, rtt * MS, 4 * Time.SECOND, app, every, seed,
                                    (seed - 1L) * 150 * US, (seed - 1L) * 7 * MS);
                            Result r = run(c);
                            minG = Math.min(minG, r.goodput());
                            maxG = Math.max(maxG, r.goodput());
                            line.append(String.format(Locale.ROOT, " | srtt %5.1f min %5.1f R %6.1f G %6.1f ack %4.0f",
                                    r.srtt() / 1e6, r.minRtt() / 1e6, r.rate() / 1e6, r.goodput() / 1e6, r.acksPerSec()));
                        }
                        System.out.printf("qb=%-5s %-12s %3.0fMB/s %2dms G[%6.1f..%6.1f]%s%n", qb, m, rate / 1e6, rtt,
                                minG / 1e6, maxG / 1e6, line);
                    }
                }
            }
        }
    }
}
