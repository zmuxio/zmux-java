package io.zmux.internal.core;

import static io.zmux.internal.core.Time.MILLISECOND;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** Deterministic S-ETA and S-5-auto evidence on the receiving and sending cores. */
class ArrivalEstimateTest {
    private static final long MS = MILLISECOND;
    private static final CarrierInfo INFO = new CarrierInfo(Framing.BYTES, false, false, false, true);

    private static void seed(Pipe p, int min, int smooth, double rate) {
        var rtt = p.mp().rtt();
        rtt.update(min * MS, 0, 0, 0, false);
        Poke.set(rtt, "smoothed", smooth * MS);
        p.out().snd.re().sample(rate, false, 0, true, 0);
    }

    private static Pipe add(Session s, boolean local, long fate, boolean outbound) {
        var pipe = new Pipe(2L * s.pipes.all().size(), new Pipe.InDir(new Pipe.InLane(0, true, false)),
                outbound ? new Pipe.OutDir(INFO) : null,
                new Attach(local, 2, fate, 0, 0, -1, Double.NaN, outbound ? Attach.OUT_ACTIVE : Attach.OUT_NONE,
                        Attach.IN_OPEN, false, 0), null);
        s.pipes.add(pipe);
        return pipe;
    }

    @Test void rttArithmeticDoesNotWrapAndARealZeroCannotProveInflation() {
        RttEstimator rtt = new RttEstimator();
        rtt.update(Long.MAX_VALUE - 3, 0, 0, 0, false);
        rtt.update(Long.MAX_VALUE - 1, 0, 0, 1, false);
        assertEquals(Long.MAX_VALUE - 3, rtt.smoothed());
        assertFalse(rtt.inflated());
        rtt.update(0, 0, 0, 2, false);
        assertTrue(rtt.has());
        assertFalse(rtt.severe(Long.MAX_VALUE));
    }

    @Test void visibleAndResidualDelayAreChargedOnceAndSpreadExcludesVisibleWait() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
        var fast = s.pipes.get(0);
        var slow = add(s, true, 0, true);
        var scheduler = s.mp().scheduler;
        s.conn.sendLimit(100_000_000);
        seed(fast, 277, 277, 2e6);
        seed(slow, 295, 2770, 2e6);
        assertEquals(2.6315, scheduler.eta(slow, 0), 1e-10);
        assertEquals(2.632, scheduler.eta(slow, 1000), 1e-10);
        s.tx.setUnsent(slow.id, 0, 200000);
        assertEquals(2.6315, scheduler.eta(slow, 0), 1e-10);
        s.tx.setUnsent(slow.id, 0, 6_000_000);
        assertEquals(3.1565, scheduler.eta(slow, 0), 1e-10);
        seed(slow, 277, 277, 2e6);
        var d = scheduler.decision();
        scheduler.newDecision(d, slow);
        assertEquals(s.cfg.spreadChunk(), scheduler.reorderBudget(d));
        s.tx.setUnsent(slow.id, 0, 0);
        seed(slow, 277, 377, 2e6);
        scheduler.newDecision(d, slow);
        assertEquals(800000 + s.cfg.spreadChunk(), scheduler.reorderBudget(d), 1.0);
        s.finishClose();
    }

    @Test void onlyExplicitCarrierRefusalRaisesTheQueueFloor() {
        var s = PipeTargetTest.session();
        var p = s.pipes.get(0);
        var metrics = s.mp().metrics;
        var tx = p.out().lane(0).tx;
        Poke.set(p.out().pace, "gated", true);
        assertFalse(metrics.open(p));
        assertEquals(0, metrics.queued(p));
        Poke.set(p.out().pace, "gated", false);
        Poke.set(tx, "active", new Batch());
        Poke.set(tx, "inCall", 4096L);
        s.tx.setUnsent(0, 0, 1024);
        assertEquals(5120, metrics.queued(p));
        s.setWriteReadiness(0, 0, WriteReadiness.HELD, 0);
        assertEquals(5120, metrics.queued(p));
        s.setWritable(0, 0, false, 0);
        assertEquals(32 << 10, metrics.queued(p));
        Poke.set(p.out().pace, "gated", true);
        metrics.openAs(p);
        assertFalse(metrics.open(p));
        assertEquals(5120, metrics.queued(p));
        assertEquals(5120, metrics.queueBytes(p));
        Poke.set(p.out().pace, "gated", false);
        metrics.openAs(null);
        s.tx.setUnsent(0, 0, 32768);
        assertEquals(36864, metrics.queued(p));
        s.tx.setUnsent(0, 0, 1024);
        s.setWriteReadiness(0, 0, WriteReadiness.HELD, 0);
        assertFalse(metrics.open(p));
        assertEquals(5120, metrics.queued(p));
        s.finishClose();
    }

    @Test void onlyStreamLanesCountTowardCarrierAvailability() {
        var s = PipeTargetTest.session();
        var pipe = s.pipes.get(0);
        var metrics = s.mp().metrics;
        s.setWritable(0, 0, false, 0);
        var data = new Pipe.OutLane(1, INFO, false);
        pipe.out().add(data);
        assertFalse(metrics.open(pipe));
        assertEquals(PathMetrics.NOTSENT_LOWAT, metrics.queued(pipe));
        Poke.set(data.st, "confirmed", true);
        assertTrue(metrics.open(pipe));
        assertFalse(metrics.laneZeroOpen(pipe));
        assertEquals(0, metrics.queued(pipe));
        Poke.set(data.tx, "active", new Batch());
        assertFalse(metrics.open(pipe));
        assertEquals(0, metrics.queued(pipe));
        Poke.set(data.tx, "active", null);
        Poke.set(pipe.mp().ret, "copyLane", data);
        assertFalse(metrics.open(pipe));
        assertEquals(PathMetrics.NOTSENT_LOWAT, metrics.queued(pipe));
        Poke.set(pipe.mp().ret, "copyLane", null);
        Lanes.shut(data);
        assertFalse(metrics.open(pipe));
        assertEquals(PathMetrics.NOTSENT_LOWAT, metrics.queued(pipe));
        s.finishClose();
    }

    @Test void agedTierWaitsUntilThePreferredDataLaneIsBusy() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
        var high = s.pipes.get(0);
        var low = add(s, true, 0, true);
        Poke.set(low.mp().tier, "peerPrio", 1L);
        var data = new Pipe.OutLane(1, INFO, true);
        high.out().add(data);
        seed(high, 10, 10, 1e6);
        ready(s, 100, 100);
        s.conn.sendLimit(1000);
        s.setNow(s.cfg.overflowDelay() + 1);
        s.setWritable(high.id, 0, false, s.now());
        var tiers = s.mp().tiers;
        var gate = tiers.buildGate();
        assertTrue(tiers.admits(gate, low));
        assertFalse(tiers.takes(gate, low), "the preferred data lane is idle");
        Poke.set(data.tx, "active", new Batch());
        assertTrue(tiers.takes(gate, low), "the preferred data lane is writing");
        Poke.set(data.tx, "active", null);
        int[] wakes = {0};
        s.pipes.sharedWriter(() -> wakes[0]++);
        s.setWritable(high.id, 1, false, s.now());
        assertTrue(wakes[0] > 0, "a refusal must wake the waiting tier");
        assertTrue(tiers.takes(tiers.buildGate(), low));
        s.finishClose();
    }

    private static Stream ready(Session s, long bytes, long credit) {
        var st = new Stream(true, true);
        st.urgency = 3;
        st.incremental = true;
        st.idSet = true;
        Poke.set(st.snd, "maxData", credit);
        Poke.set(st.snd.q(), "end", bytes);
        s.sched.ensure(st);
        return st;
    }

    private static boolean allowed(Session s, Pipe p, Stream st, boolean probe) {
        var scheduler = s.mp().scheduler;
        if (probe) return scheduler.anyStreamOn(p, p.out().lane(0), s.mp().tiers.buildGate());
        var d = scheduler.decision();
        scheduler.newDecision(d, p);
        assertTrue(d.takes());
        return scheduler.onPipe(d, st);
    }

    @Test void spreadEtaRefreshAfterRejection() {
        for (boolean probe : new boolean[]{false, true}) {
            var s = PipeTargetTest.session(CoreConfig.builder().probation(0).policy(CoreConfig.Policy.SPREAD_ETA));
            var slow = add(s, true, 0, true);
            seed(s.pipes.get(0), 70, 70, 80e6);
            seed(slow, 90, 90, 35e6);
            s.conn.sendLimit(8 << 20);
            var st = ready(s, s.cfg.spreadChunk(), 4 << 20);
            assertFalse(allowed(s, slow, st, probe), "ECF waits at the tail");
            Poke.set(st.snd.q(), "end", 1L << 20);
            assertTrue(allowed(s, slow, st, probe), "refill after ECF rejection");
            Poke.set(st.snd, "maxData", 1L << 20);
            assertFalse(allowed(s, slow, st, probe), "one stream cannot cover F");
            var other = ready(s, 1 << 20, 1 << 20);
            assertTrue(allowed(s, slow, st, probe), "new sharer");
            s.sched.remove(other);
            assertFalse(allowed(s, slow, st, probe), "departed sharer");
            s.finishClose();
        }
    }

    @Test void blestCommonResidual() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0)
                .policy(CoreConfig.Policy.SPREAD_ETA).overflowDelay(Time.SECOND));
        var fast = s.pipes.get(0);
        var slow = add(s, true, 0, true);
        seed(fast, 2, 16, 125e6);
        seed(slow, 5, 19, 125e6);
        long credit = 8L << 20;
        s.conn.sendLimit(credit);
        var st = ready(s, 4 << 20, credit);
        var scheduler = s.mp().scheduler;
        var d = scheduler.decision();
        assertTrue(allowed(s, slow, st, false), "only 391384 of 2141384 bytes can overtake");
        assertEquals(1516384, scheduler.reorderBudget(d), 1e-6);
        assertEquals(.014, d.commonResidual(), 1e-12);
        Poke.set(st.snd.q(), "end", (long) s.cfg.spreadChunk());
        assertTrue(allowed(s, slow, st, false), "ECF uses absolute arrival times");
        Poke.set(st.snd.q(), "end", 4L << 20);
        s.conn.sendLimit(2_000_000);
        assertFalse(allowed(s, slow, st, false), "session credit");
        s.conn.sendLimit(credit);
        Poke.set(st.snd, "maxData", 2_000_000L);
        assertFalse(allowed(s, slow, st, false), "stream credit");
        Poke.set(st.snd, "maxData", credit);
        s.tx.setUnsent(slow.id, 0, 250000);
        assertFalse(allowed(s, slow, st, false), "2 ms already visible");
        assertEquals(.012, d.commonResidual(), 1e-12);
        s.tx.setUnsent(slow.id, 0, 0);
        var third = add(s, true, 0, true);
        Poke.set(fast.mp().tier, "peerPrio", 0L);
        Poke.set(slow.mp().tier, "peerPrio", 0L);
        Poke.set(third.mp().tier, "peerPrio", 1L);
        seed(third, 17, 17, 1e6);
        assertFalse(allowed(s, slow, st, false), "zero residual in an ineligible tier");
        assertEquals(0, d.g().last());
        Poke.set(third.mp().tier, "peerStandby", true);
        assertTrue(allowed(s, slow, st, false), "standby");
        Poke.set(third.mp().tier, "peerStandby", false);
        Poke.set(third.mp().ret, "penalized", true);
        assertTrue(allowed(s, slow, st, false), "penalized");
        Poke.set(fast.mp().rtt(), "smoothed", 7 * MS);
        Poke.set(slow.mp().rtt(), "smoothed", 7500 * Time.MICROSECOND);
        assertFalse(allowed(s, slow, st, false), "only the common part cancels");
        assertEquals(.0025, d.commonResidual(), 1e-12);
        scheduler.newDecision(d, slow, null, null);
        assertEquals(s.cfg.spreadChunk(), scheduler.reorderBudget(d));
        assertEquals(0, d.commonResidual());
        s.finishClose();
    }

    @Test void outstandingAgeHonorsSeparateLaneAcksAndExcludesControlsAndOldEpochs() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
        var pipe = s.pipes.get(0);
        seed(pipe, 10, 10, 2e6);
        var metrics = s.mp().metrics;
        var a = pipe.out().lane(0);
        var b = new Pipe.OutLane(1, INFO, true);
        pipe.out().add(b);
        a.log.add(new Retained(10, FrameDesc.id(FrameDesc.Kind.MAX_DATA, 0), 0, null));
        assertEquals(0, metrics.outstandingAge(pipe, 500 * MS));
        b.log.add(new Retained(20, FrameDesc.stream(1, 0, 2, false), 10 * MS, null));
        a.log.add(new Retained(30, FrameDesc.stream(1, 2, 3, false), 30 * MS, null));
        assertEquals(490 * MS, metrics.outstandingAge(pipe, 500 * MS));
        assertEquals(.455, metrics.residual(pipe, 0, 500 * MS), 1e-10);
        Poke.set(b.ack, "acked", 20L);
        assertEquals(470 * MS, metrics.outstandingAge(pipe, 500 * MS));
        Poke.set(pipe.mp().health, "noSample", true);
        Poke.set(pipe.mp().health, "noSampleAt", 30 * MS);
        assertEquals(0, metrics.outstandingAge(pipe, 500 * MS));
        Poke.set(a.ack, "acked", 30L);
        assertEquals(0, metrics.residual(pipe, 0, 500 * MS));
        s.finishClose();
    }

    @Test void probesCannotRefreshAnInflatedMaximumAndNeitherSideCanBorrow() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
        var p = s.pipes.get(0);
        var q = add(s, true, 0, true);
        var scheduler = s.mp().scheduler;
        var rtt = p.mp().rtt();
        var re = p.out().snd.re();
        seed(p, 10, 50, 2e6);
        assertTrue(rtt.inflated());
        assertEquals(1e6, scheduler.placementRate(q));
        var control = new Pipe.Sample(1, 0, 0, 0, 0, 0, true, 0, true);
        var data = new Pipe.Sample(1, 0, 0, 0, 0, 0, true, 0, false, 1, 0, 0, 0, 0, true, 20000, 0, false);
        assertEquals(0, re.acknowledge(3e6, control, false, rtt, 100 * MS, true, 0));
        assertEquals(2e6, re.value());
        re.acknowledge(120, data, false, rtt, 60 * MS, false, 0);
        re.acknowledge(120, data, false, rtt, 59 * MS, true, 0);
        assertEquals(2e6, re.value());
        assertEquals(0, re.acknowledge(120, data, false, rtt, 60 * MS, true, 0));
        assertEquals(16384 / 0.06, re.value(), 1e-6, "one chunk per delay, however short the range");
        Poke.set(rtt, "smoothed", 10 * MS);
        re.acknowledge(4e6, data, false, rtt, 10 * MS, true, MS);
        re.acknowledge(12, data, false, rtt, 10 * MS, true, 2 * MS);
        assertEquals(4e6, re.value());
        assertEquals(1e6, scheduler.placementRate(q), "no bottleneck sample gave the rate since the collapse");
        re.acknowledge(4e6, data, true, rtt, 10 * MS, true, 3 * MS);
        assertEquals(4e6, scheduler.placementRate(q));
        q.mp().rtt().update(10 * MS, 0, 0, 0, false);
        Poke.set(q.mp().rtt(), "smoothed", 50 * MS);
        assertEquals(1e6, scheduler.placementRate(q));
        s.finishClose();
    }

    @Test void coldTierContributesThroughFastDataAndGapFillUsesOnlyTheReceiversClass() {
        for (boolean carrier : new boolean[] {true, false}) {
            var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
            var fast = s.pipes.get(0);
            var slow = add(s, true, 0, true);
            var other = add(s, true, 0, true);
            var spare = add(s, true, 0, true);
            seed(fast, 10, 10, 125e6);
            seed(slow, carrier ? 60 : 110, 110, 125e6);
            if (carrier) s.pipes.carrierMinimum(slow.id, 110 * MS);
            seed(other, 500, 500, 125e6);
            seed(spare, 700, 700, 125e6);
            Poke.set(other.mp().tier, "recvPrio", 5L);
            Poke.set(spare.mp().tier, "recvStandby", true);
            assertEquals(110 * MS, s.pipes.classRtt(fast));
            assertEquals(700 * MS, s.pipes.classRtt(spare));
            var stream = new Stream(true, true);
            long n = s.conn.window() / 4;
            StreamRecv.initWindow(stream, n);
            Poke.set(s.rx, "rxPipe", fast);
            assertTrue(s.conn.received(n));
            s.tuner.data(stream, 0, n, 0, n, 0);
            assertEquals(110 * MS, stream.rcv.tune().maxRttSeen());
            assertEquals(110 * MS, s.conn.tuner().maxRttSeen());
            Poke.set(s.rx, "rxPipe", other);
            s.tuner.data(stream, n, n, n, 1, MS);
            assertEquals(500 * MS, stream.rcv.tune().maxRttSeen());
            assertEquals(500 * MS, s.conn.tuner().maxRttSeen());
            Poke.set(s.rx, "rxPipe", spare);
            s.tuner.data(stream, n, n, n, 0, 2 * MS);
            assertEquals(500 * MS, stream.rcv.tune().maxRttSeen());
            Poke.set(slow.mp().tier, "recvPrio", 6L);
            Poke.set(s.rx, "rxPipe", fast);
            s.tuner.data(stream, n, n, n, 1, 2 * MS);
            assertEquals(10 * MS, stream.rcv.tune().maxRttSeen());
            assertEquals(10 * MS, s.conn.tuner().maxRttSeen());
            s.finishClose();
        }
    }

    @Test void inboundOnlyNeedsALiveReturnPartnerWithTheSameJoinerAndNonzeroFate() {
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0));
        var inbound = add(s, true, 8, false);
        Poke.set(inbound.mp().tier, "recvStandby", true);
        seed(add(s, false, 8, true), 500, 500, 2e6);
        seed(add(s, true, 9, true), 300, 300, 2e6);
        assertEquals(-1, s.pipes.classRtt(inbound));
        var partner = add(s, true, 8, true);
        seed(partner, 60, 60, 2e6);
        assertEquals(60 * MS, s.pipes.classRtt(inbound));
        s.pipes.carrierMinimum(partner.id, 0);
        assertEquals(0, s.pipes.classRtt(inbound));
        s.finishClose();
    }

    @Test void fundedTargetsGrowOnFastDataAloneBeforeSlowDispatch() {
        var budget = new io.zmux.internal.memory.MemoryBudget(256L << 20, null);
        var s = PipeTargetTest.session(CoreConfig.builder().probation(0).budget(budget));
        var fast = s.pipes.get(0);
        seed(fast, 10, 10, 125e6);
        Poke.set(s.rx, "rxPipe", fast);
        var stream = new Stream(true, true);
        StreamRecv.initWindow(stream, CoreConfig.DEFAULT_STREAM_WINDOW);
        long idle = budget.used();
        var writer = new RecordWriter();
        try {
            for (int tick = 0; tick < 1000; tick++) {
                if (tick == 500) {
                    assertEquals(5_000_000, stream.rcv.window());
                    assertEquals(7_500_000, s.conn.window());
                    seed(add(s, true, 0, true), 110, 110, 125e6);
                }
                long at = tick * MS;
                s.setNow(at);
                long before = s.conn.received();
                int n = 125000;
                assertTrue(s.conn.received(n));
                s.tuner.data(stream, before, before + n, before, n, at);
                s.conn.retire(n, 0);
                s.conn.releaseUnbuffered(n);
                s.tuner.streamUpdate(stream);
                s.tuner.connUpdate();
                s.conn.maxDataSent(s.conn.maxDataValue(), writer);
                writer.firstWrite().dispatched(at);
            }
            assertEquals(110 * MS, stream.rcv.tune().maxRttSeen());
            assertEquals(110 * MS, s.conn.tuner().maxRttSeen());
            assertEquals(55_000_000, stream.rcv.window());
            assertEquals(82_500_000, s.conn.window());
            long credit = (82_500_000 - CoreConfig.DEFAULT_CONNECTION_WINDOW) * ConnFlow.RECEIVE_COST;
            assertEquals(idle + credit + 2 * Tuner.CHARGE, budget.used());
            StreamRecv.stopTuning(stream);
            assertEquals(idle + credit + Tuner.CHARGE, budget.used());
        } finally { s.finishClose(); }
        assertEquals(0, budget.used());
    }

    @Test void oneHundredInteractiveExchangesKeepThePrefixWithTheFastTail() throws Exception {
        var ends = CounterSemanticsTest.establishedPair(b -> b.probation(0).policy(CoreConfig.Policy.SPREAD_ETA));
        var s = ends[0];
        try {
            var fast = s.pipes.get(0);
            var high = add(s, true, 0, true);
            var impaired = add(s, true, 0, true);
            seed(fast, 277, 277, 2e6);
            seed(high, 970, 970, 2e6);
            seed(impaired, 295, 2770, 2e6);
            Stream stream = s.streams.openStream(true);
            s.streams.setPriority(stream, 3, true);
            s.streams.pinId(stream);
            var scheduler = s.mp().scheduler;
            long[] roundTrips = new long[100];
            int gaps = 0;
            for (int k = 0; k < 100; k++) {
                long now = k * Time.SECOND;
                s.setNow(now);
                int length = 256 + 64 * (k / 16);
                assertEquals(length, s.send.write(stream, ByteBuffer.allocate(length), false));
                long prefix = 0;
                if (k % 16 == 15) for (var p : new Pipe[]{high, impaired}) {
                    var candidate = new PathScheduler.Decision();
                    scheduler.newDecision(candidate, p);
                    assertTrue(candidate.takes());
                    var offer = new Batch();
                    long queued = stream.unsent();
                    if (s.pollTransmit(p.id, 0, offer, Session.DEFAULT_BATCH, now)) {
                        if (stream.unsent() < queued) {
                            long propagation = (p == high ? 485 : 1385) * MS;
                            double rate = p == high ? 2e6 : 12;
                            prefix = Math.max(prefix, propagation + (long) Math.ceil(offer.bytes() * 1e9 / rate));
                        }
                        s.writeDone(offer, null, now);
                    }
                }
                s.setNow(now + MS);
                assertEquals(32, s.send.write(stream, ByteBuffer.allocate(32), false));
                var batch = new Batch();
                assertTrue(s.pollTransmit(0, 0, batch, Session.DEFAULT_BATCH, now + MS));
                assertEquals(0, stream.unsent());
                long serialization = (long) Math.ceil(batch.bytes() * 1e9 / 2e6);
                long tail = MS + 277 * MS / 2 + serialization;
                if (prefix > tail) gaps++;
                roundTrips[k] = Math.max(prefix, tail) + 277 * MS / 2;
                s.writeDone(batch, null, now + MS);
                var lane = fast.out().lane(0);
                s.mp().retention.ackLog(lane, lane.tx.pos());
            }
            Arrays.sort(roundTrips);
            assertEquals(0, gaps);
            assertEquals(278, roundTrips[98] / MS);
        } finally {
            for (var end : ends) end.finishClose();
        }
    }
}
