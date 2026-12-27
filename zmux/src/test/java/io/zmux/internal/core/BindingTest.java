package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.buffer.ReadBuf;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** When a direction is bound to another pipe, and when it leaves a slow one with what that still holds. */
class BindingTest {
    private static final long MS = Time.MILLISECOND, S = Time.SECOND;
    private static final int KIB = 1 << 10, MIB = 1 << 20;

    private Session s;
    private Pipe near, far;
    private long now = 20 * S;

    /** A near pipe and a farther one, unmeasured. */
    private void start(long overflowDelay) throws Exception {
        var ends = CounterSemanticsTest.establishedPair(c -> {
            c.policy(CoreConfig.Policy.AFFINITY).overflowDelay(overflowDelay).probation(0).sendBuffer(8L * MIB);
            c.local().locator = new byte[] {1};
            c.local().initialMaxData = 8L * MIB;
            c.local().maxStreamDataBidiRemote = 8L * MIB;
        });
        s = ends[0];
        RetainedRecoveryTest.join(s, ends[1], TraceRunner.INFO);
        exchange(ends);
        near = s.pipes().all().get(0);
        far = s.pipes().all().get(1);
        for (Pipe p : s.pipes().all()) {
            assertEquals(Attach.OUT_ACTIVE, p.mp().out());
            rtt(p, "min", p == near ? 10 * MS : 11 * MS);
            rtt(p, "smoothed", p == near ? 12 * MS : 13 * MS);
        }
    }

    /** Carries what both ends have to say after the join, without delay. */
    private void exchange(Session[] ends) throws Exception {
        var batch = new Batch();
        for (int turn = 0; turn < 20; turn++) {
            Session from = ends[turn & 1], to = ends[1 - (turn & 1)];
            from.setNow(now);
            for (Pipe p : from.pipes().all()) {
                while (from.pollTransmit(p.id, 0, batch, Session.DEFAULT_BATCH, now)) {
                    var data = ByteBuffer.wrap(BatchFixture.flat(batch));
                    from.writeDone(batch, null, now);
                    to.receive(p.id, 0, new ReadBuf(data, null), data, 0, data.limit(), now);
                }
            }
        }
    }

    private static void rtt(Pipe p, String name, long value) {
        Poke.set(p.mp().rtt(), "has", true);
        Poke.set(p.mp().rtt(), name, value);
    }

    /** One bottleneck sample idle ago, the first one ago. */
    private void measured(Pipe p, double rate, long ago, long idle) {
        p.out().snd.re().sample(rate, false, 0, true, now - idle);
        Poke.set(p.out().snd.re(), "measuredAt", now - ago);
    }

    /** A direction bound to p that has size bytes to send. */
    private Stream bound(Pipe p, int size) throws Exception {
        Stream st = s.streams().openStream(true);
        assertEquals(size, s.sending().write(st, ByteBuffer.allocate(size), false));
        s.mp().scheduler.bindOnSend(p, st, 0);
        return st;
    }

    private Pipe judge(Stream st) {
        s.mp().scheduler.refreshBindings(s.mp().tiers.buildGate());
        return s.mp().scheduler.boundPipe(st);
    }

    @ParameterizedTest
    @CsvSource({
            "bulk, 4194304, true",
            "tail of a bulk transfer, 204800, true",
            "small, 1024, false",
            "similar rate, 4194304, false",
            "behind the bytes of others, 32768, true",
            "less than a round trip sooner, 32768, false",
            "unusable pipe, 1024, true",
            "other tier, 4194304, false"})
    void aDirectionMovesWhenItGainsMoreThanARoundTrip(String name, int size, boolean moves) throws Exception {
        start(name.equals("other tier") ? 10 * S : CoreConfig.DEFAULT_OVERFLOW_DELAY);
        measured(near, 1e6, 0, 0);
        measured(far, name.equals("similar rate") ? 1e6 : name.startsWith("behind") ? 1.5e6 : 100e6, 0, 0);
        Stream st = bound(near, size);
        switch (name) {
            case "behind the bytes of others" -> Poke.set(near.out().snd, "so", near.out().snd.so() + MIB);
            case "less than a round trip sooner" -> rtt(near, "smoothed", 100 * MS);
            case "unusable pipe" -> Poke.set(near.mp().health, "out", Attach.OUT_DRAINING);
            case "other tier" -> s.setPipe(far.id, Tiers.PipeSettings.builder().sendPriority(200L).build());
            default -> { }
        }
        assertSame(moves ? far : near, judge(st));
    }

    /** A pipe of unknown rate gets a direction that has much to send. No sample at all: ago is negative. */
    @ParameterizedTest
    @CsvSource({
            "never measured, 4194304, -1, 0, true",
            "just measured, 4194304, 0, 0, true",
            "known, 4194304, 15000, 0, false",
            "long unused, 4194304, 15000, 10001, true",
            "little to send, 16384, -1, 0, false"})
    void anUnknownPipeGetsATry(String name, int size, long ago, long idle, boolean moves) throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        measured(near, 1e6, 10 * S, 0);
        if (ago >= 0) measured(far, 1e6, ago * MS, idle * MS);
        assertSame(moves ? far : near, judge(bound(near, size)), name);
    }

    /** A direction in a less-preferred tier is offered the room of a better one, but not at every batch. */
    @Test void theRoomOfABetterTierIsOfferedWithTheNextJudgement() throws Exception {
        start(20 * MS);
        for (Pipe p : s.pipes().all()) measured(p, 100e6, 10 * S, 0);
        s.setPipe(near.id, Tiers.PipeSettings.builder().sendPriority(200L).build());
        Stream st = bound(near, MIB), load = bound(far, 4 * MIB);
        assertSame(near, judge(st), "the better tier is full");
        s.sending().reset(load, 0);
        now += 20 * MS - 1;
        s.setNow(now);
        assertSame(near, judge(st), "judged again too soon");
        s.setNow(++now);
        assertSame(far, judge(st), "the better tier has room");
    }

    /**
     * What a direction sent on a pipe that became slow goes out once more in one copy with its FIN, though that followed
     * alone; not while the target is unusable, nor when the slow pipe delivers first. A policy that spreads leaves the
     * slow pipe only while the credit, negative without new data, lets the direction send no useful piece of its 100 bytes.
     */
    @ParameterizedTest
    @CsvSource({
            "AFFINITY, true, -1, 10, true",
            "AFFINITY, true, -1, 100000, false",
            "AFFINITY, false, -1, 10, false",
            "SPREAD_ETA, true, -1, 10, true",
            "SPREAD_ETA, true, 100, 10, false",
            "SPREAD_ETA, true, 99, 10, true"})
    void aDirectionLeavesASlowPipeWithItsData(CoreConfig.Policy policy, boolean usable, long credit, long rtt, boolean leaves) throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        Stream st = bound(near, 8 * KIB);
        transmit();
        if (credit < 0) {
            s.sending().finish(st);
            transmit();
            assertTrue(st.snd.finSent());
        }
        long end = st.snd.sent();
        assertTrue(end >= 8 * KIB);
        s.setPolicy(policy);
        if (policy == CoreConfig.Policy.AFFINITY) s.mp().scheduler.bindOnSend(far, st, 0);
        if (credit >= 0) {
            s.sending().write(st, ByteBuffer.allocate(100), false);
            Poke.set(st.snd, "maxData", end + credit);
        }
        if (!usable) Poke.set(far.mp().health, "out", Attach.OUT_SUSPECT);
        near.mp().service.observe(16 * KIB, 10 * S, 10 * S, 0);
        rtt(far, "min", rtt * MS);
        s.mp().retention.checkLeaving();
        s.mp().retention.prefixTimers(s.mp().tiers.buildGate(), true);
        var slot = st.snd.mps().ret;
        if (!leaves) {
            assertNull(slot.leaving());
            return;
        }
        assertNotNull(slot.leaving());
        assertSame(far, slot.leaving().to());
        assertEquals(0, slot.leaving().at());
        assertEquals(end, slot.leaving().end());
        assertEquals(credit < 0, slot.finOwed(st.snd, end), "the last byte brings the FIN");

        // Once the slow pipe is lost, its data must go out again whatever becomes of the copies.
        s.mp().retention.reinjectPipe(near);
        assertEquals(end, slot.history.resendBytes());
    }

    @Test void exhaustedCreditRechecksTheRateAtTheFirstEligibleNanosecond() throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        Stream st = bound(near, 8 * KIB);
        transmit();
        s.setPolicy(CoreConfig.Policy.SPREAD_ROUND_ROBIN);
        s.sending().write(st, ByteBuffer.allocate(100), false);
        Poke.set(st.snd, "maxData", st.snd.sent());

        var paths = s.mp();
        var oldest = near.out().snd.samples().getFirst();
        double limit = paths.scheduler.bindingRate(far) / 2;
        long at = oldest.sent() + paths.metrics.pto(near) + (long) ((oldest.backlog() + oldest.lead()) * 1e9 / limit) + 1;
        s.setNow(at - 1);
        var gate = paths.tiers.buildGate();
        paths.retention.checkLeaving();
        paths.retention.prefixTimers(gate, true);
        assertNull(st.snd.mp().ret.leaving());
        assertEquals(at, paths.retention.prefixTimers(gate, false));
        s.setNow(at);
        paths.retention.prefixTimers(gate, true);
        assertSame(far, st.snd.mp().ret.leaving().to());
        assertTrue(paths.retention.prefixTimers(gate, false) > at);
    }

    @ParameterizedTest
    @CsvSource({"32, 5, false", "96, 5, true", "32, 350, true"})
    void equalRatesCanSeparateAsTheOldestSamplesAge(int farKiB, int farRttVarMs, boolean canLeave) throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        for (Pipe p : s.pipes().all()) {
            measured(p, 1e6, 0, 0);
            rtt(p, "smoothed", 20 * MS);
            rtt(p, "rttvar", (p == near ? 5 : farRttVarMs) * MS);
            var send = p.out().snd;
            Poke.set(send, "so", send.cum() + 256 * KIB);
            int volume = (p == near ? 32 : farKiB) * KIB;
            send.samples().clear();
            send.samples().add(new Pipe.Sample(send.cum() + volume, now, 0, now, now, 0, false, volume, false));
        }
        var scheduler = s.mp().scheduler;
        assertEquals(scheduler.bindingRate(near), scheduler.bindingRate(far));
        assertEquals(canLeave, scheduler.mayLeaveSlowPipe());
        assertEquals(canLeave, scheduler.leaveAt(near, far, 256 * KIB) != Time.NEVER);
    }

    @Test void cancellingAnUnopenedDirectionConsumesItsBindingProjection() throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        bound(near, 8 * KIB);
        transmit();
        Stream waiting = bound(near, 8 * KIB);
        s.setNow(now += PathScheduler.JUDGE_EVERY);
        var paths = s.mp();
        paths.retention.prefixTimers(paths.tiers.buildGate(), true);
        long at = paths.scheduler.bindingDeadline();
        assertTrue(at > now && at < Time.NEVER);
        assertFalse(waiting.idSet);
        s.sending().reset(waiting, 0);
        assertTrue(waiting.snd.cancelled());
        s.setNow(at);
        paths.retention.prefixTimers(paths.tiers.buildGate(), true);
        assertTrue(paths.protocolDeadline(ProtocolTimeline.Reason.PREFIX_REPAIR, at) > at);
    }

    @ParameterizedTest
    @CsvSource({
            "AFFINITY, remove", "AFFINITY, suspect", "AFFINITY, failure", "AFFINITY, reset",
            "AFFINITY, policy", "AFFINITY, close", "AFFINITY, no gate",
            "SPREAD_ROUND_ROBIN, remove", "SPREAD_ROUND_ROBIN, suspect", "SPREAD_ROUND_ROBIN, failure",
            "SPREAD_ROUND_ROBIN, reset", "SPREAD_ROUND_ROBIN, policy", "SPREAD_ROUND_ROBIN, close",
            "SPREAD_ROUND_ROBIN, no gate"})
    void anObsoleteProjectionDoesNotKeepThePrefixTimerDue(CoreConfig.Policy policy, String transition) throws Exception {
        start(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        Stream st = bound(near, 8 * KIB);
        transmit();
        s.sending().write(st, ByteBuffer.allocate(8 * KIB), false);
        var paths = s.mp();
        if (policy == CoreConfig.Policy.AFFINITY) {
            now += PathScheduler.JUDGE_EVERY;
        } else {
            s.setPolicy(policy);
            Poke.set(st.snd, "maxData", st.snd.sent());
            now = near.out().snd.samples().getFirst().sent() + paths.metrics.pto(near);
        }
        s.setNow(now);
        var gate = paths.tiers.buildGate();
        paths.retention.checkLeaving();
        paths.retention.prefixTimers(gate, true);
        long due = policy == CoreConfig.Policy.AFFINITY ? paths.scheduler.bindingDeadline()
                : paths.retention.prefixTimers(gate, false);
        assertTrue(due > now && due < Time.NEVER, "armed a future comparison");
        if (policy != CoreConfig.Policy.AFFINITY) assertEquals(due, Poke.get(paths.retention, "leavingAt"));

        switch (transition) {
            case "remove" -> paths.health.retire(far);
            case "suspect" -> paths.health.makeSuspect(far);
            case "failure" -> s.removePipe(far.id, false);
            case "reset" -> s.sending().reset(st, 0);
            case "policy" -> s.setPolicy(policy == CoreConfig.Policy.AFFINITY
                    ? CoreConfig.Policy.SPREAD_ROUND_ROBIN : CoreConfig.Policy.AFFINITY);
            case "close" -> s.close(0, new byte[0]);
            case "no gate" -> {
                near.mp().topologyExcluded(Action.DIR_OUT);
                far.mp().topologyExcluded(Action.DIR_OUT);
                assertNull(paths.tiers.buildGate());
            }
            default -> throw new AssertionError(transition);
        }
        s.setNow(due);
        paths.onTimeout(due);
        assertTrue(paths.protocolDeadline(ProtocolTimeline.Reason.PREFIX_REPAIR, due) > due,
                "expired comparison was consumed");
        if (transition.equals("no gate")) {
            near.mp().topologyExcluded(0);
            far.mp().topologyExcluded(0);
            paths.retention.prefixTimers(paths.tiers.buildGate(), true);
            assertTrue(paths.protocolDeadline(ProtocolTimeline.Reason.PREFIX_REPAIR, due) > due);
        }
    }

    private void transmit() {
        var batch = new Batch();
        assertTrue(s.pollTransmit(near.id, 0, batch, Session.DEFAULT_BATCH, now));
        s.writeDone(batch, null, now);
    }
}
