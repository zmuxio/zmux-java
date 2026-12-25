package io.zmux.internal.core;

import static io.zmux.internal.core.CoreConfig.Policy.AFFINITY;
import static io.zmux.internal.core.CoreConfig.Policy.SPREAD_ETA;
import static io.zmux.internal.core.CoreConfig.Policy.SPREAD_ROUND_ROBIN;
import static io.zmux.internal.core.SlowPipeSim.KIB;
import static io.zmux.internal.core.SlowPipeSim.MIB;
import static io.zmux.internal.core.SlowPipeSim.MS;
import static io.zmux.internal.core.SlowPipeSim.drop;
import static io.zmux.internal.core.SlowPipeSim.steady;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.Direction;
import io.zmux.DirectionHealth;
import io.zmux.internal.core.SlowPipeSim.Rate;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Slow pipes are not taken for dead ones, and dead ones are found, on a virtual clock. */
@Timeout(120)
class SlowPipeTest {
    private static final long S = Time.SECOND;
    private static final Rate SLOW = steady(64 * KIB), FAST = steady(8 * MIB);

    /** Until the first record is acknowledged, nothing tells a pipe that takes 2 s for one from a dead one. */
    private static final CarrierInfo CARRIER = SlowPipeSim.CARRIER.withMaxRecord(16 * KIB);

    interface Run {
        void on(SlowPipeSim x) throws Exception;
    }

    record Slow(String name, CoreConfig.Policy policy, long delay, List<Rate> rates, Run run, int most) {
        @Override public String toString() { return name + "/" + policy; }
    }

    private static Run bulk(int n) { return x -> x.send(n, 200 * S); }

    private static Run isolated() {
        return x -> {
            for (int i = 0; i < 12; i++) {
                x.send(16 * KIB, 30 * S);
                for (int k = 0; k < 8; k++) {
                    x.send(100, 10 * S);
                    x.pause(50 * MS);
                }
            }
        };
    }

    private static Stream<Slow> slow(String name, long delay, Run run, int most, Rate... rates) {
        var policies = rates.length == 1 ? Stream.of(AFFINITY) : Stream.of(AFFINITY, SPREAD_ETA, SPREAD_ROUND_ROBIN);
        return policies.map(p -> new Slow(name, p, delay, List.of(rates), run, most));
    }

    static Stream<Slow> slowPipes() {
        return Stream.of(
                slow("64K", 5 * MS, bulk(256 * KIB), 0, SLOW),
                slow("64K no delay", 0, bulk(256 * KIB), 0, SLOW),
                slow("64K far", 100 * MS, bulk(256 * KIB), 0, SLOW),
                slow("16K", 5 * MS, bulk(256 * KIB), 0, steady(16 * KIB)),
                slow("20K", 5 * MS, bulk(256 * KIB), 0, steady(20 * KIB)),
                // No evidence tells the first block from a dead pipe.
                slow("4K", 5 * MS, bulk(64 * KIB), 1, steady(4 * KIB)),
                slow("64K isolated", 5 * MS, isolated(), 0, SLOW),
                slow("64K isolated no delay", 0, isolated(), 0, SLOW),
                // A drop below what the shown pace allows looks like a failure, and the first slow gap like an outage.
                slow("drop to 256K", 5 * MS, bulk(4 * MIB), 0, drop(200 * MS, 8 * MIB, 256 * KIB)),
                slow("drop to 64K", 5 * MS, bulk(3 * MIB), 2, drop(200 * MS, 8 * MIB, 64 * KIB)),
                slow("drop to 16K", 5 * MS, bulk(2 * MIB), 2, drop(200 * MS, 8 * MIB, 16 * KIB)),
                slow("drop 64K to 16K", 5 * MS, bulk(256 * KIB), 0, drop(2 * S, 64 * KIB, 16 * KIB)),
                slow("drop isolated", 5 * MS, isolated(), 2, drop(2 * S, 8 * MIB, 32 * KIB)),
                slow("two 64K", 5 * MS, bulk(512 * KIB), 0, SLOW, SLOW),
                slow("two 64K 16K", 5 * MS, bulk(512 * KIB), 0, SLOW, steady(16 * KIB)),
                slow("64K beside fast", 5 * MS, bulk(16 * MIB), 0, SLOW, FAST),
                slow("128K beside fast", 5 * MS, bulk(16 * MIB), 0, steady(128 * KIB), FAST),
                slow("256K beside fast", 5 * MS, bulk(16 * MIB), 0, steady(256 * KIB), FAST),
                slow("drop to 64K beside fast", 5 * MS, bulk(16 * MIB), 2, drop(300 * MS, 8 * MIB, 64 * KIB), FAST)
        ).flatMap(s -> s);
    }

    @ParameterizedTest @MethodSource("slowPipes")
    void aSlowPipeIsNotSuspect(Slow c) throws Exception {
        var x = new SlowPipeSim(CARRIER, c.delay, c.policy, c.rates.toArray(Rate[]::new));
        c.run.on(x);
        assertTrue(x.suspicions() <= c.most, () -> x.suspicions() + " suspicions, want at most " + c.most);
        x.close();
    }

    /** A relay that lets a burst pass and then slows down looks like a failure at the end of the burst. */
    @ParameterizedTest @ValueSource(ints = {64 * KIB, 256 * KIB, MIB})
    void anAllowanceIsNoRepeatedFailure(int burst) throws Exception {
        var x = new SlowPipeSim(CARRIER, 5 * MS, AFFINITY, FAST);
        x.allowance[0] = new SlowPipeSim.Allowance(64 * KIB, burst, x.now);
        x.send(burst + 512 * KIB, 60 * S);
        for (int i = 0; i < 5; i++) {
            x.pause(2 * S);
            x.send(200 * KIB, 30 * S);
        }
        assertTrue(x.suspicions() <= 1, () -> x.suspicions() + " suspicions");
        x.close();
    }

    record Dead(String name, CoreConfig.Policy policy, boolean busy, List<Rate> rates, int first, long most) {
        @Override public String toString() { return name + "/" + policy + (busy ? "/bulk" : ""); }
    }

    private static Stream<Dead> dead(String name, int first, long most, Rate... rates) {
        var policies = rates.length == 1 ? Stream.of(AFFINITY) : Stream.of(AFFINITY, SPREAD_ETA, SPREAD_ROUND_ROBIN);
        return policies.flatMap(p -> Stream.of(false, true).map(busy -> new Dead(name, p, busy, List.of(rates), first, most)));
    }

    static Stream<Dead> deadPipes() {
        Rate fast = steady(12.5e6), mid = steady(2.5e6), some = steady(256 * KIB);
        return Stream.of(
                dead("fast known", MIB, 260 * MS, fast),
                dead("fast unknown", 100, 2100 * MS, fast),
                dead("256K known", 256 * KIB, 5 * S, some),
                dead("two 256K known", MIB, 2500 * MS, some, some),
                dead("64K known", 64 * KIB, 6 * S, SLOW),
                dead("64K unknown", 100, 2100 * MS, SLOW),
                dead("two known", 4 * MIB, 400 * MS, fast, mid),
                dead("two unknown", 100, 2100 * MS, fast, mid),
                dead("two 64K known", 256 * KIB, 12 * S, SLOW, SLOW)
        ).flatMap(d -> d);
    }

    @ParameterizedTest @MethodSource("deadPipes")
    void aDeadPipeIsFound(Dead c) throws Exception {
        var x = new SlowPipeSim(CARRIER, 5 * MS, c.policy, c.rates.toArray(Rate[]::new));
        x.send(c.first, 60 * S);
        x.pause(300 * MS);
        var killed = x.kill(c.busy ? 32 * MIB : 16 * KIB, c.busy && c.first > 100 ? S : 0, 60 * S);
        assertTrue(killed.suspect() >= 0 && killed.suspect() <= c.most && killed.failed() < 60 * S,
                () -> killed.suspect() / MS + " ms to suspect, " + killed.failed() / MS + " to fail, want at most " + c.most / MS);
        x.close();
    }

    /** A pipe that carried nothing for a while is no slower for it: once dead, it is found as fast as any. */
    @Test void aDeadPipeIsFoundAfterAnOutage() throws Exception {
        for (long stall : new long[] {0, 300 * MS, S, 5 * S}) {
            for (int n : new int[] {1300, 4000}) {
                var x = new SlowPipeSim(CARRIER, 5 * MS, AFFINITY, FAST);
                x.send(MIB, 60 * S);
                long from = x.now - x.start + 500 * MS;
                x.outages = List.of(new SlowPipeSim.Outage(0, from, from + stall));
                x.pause(500 * MS);
                x.send(n, 60 * S);
                x.pause(3 * S);
                var killed = x.kill(200 * KIB, 8 * MS, 60 * S);
                assertTrue(killed.suspect() >= 0 && killed.suspect() <= 300 * MS && killed.failed() <= 16 * S,
                        () -> "outage of " + stall / MS + " ms: " + killed.suspect() / MS + " ms to suspect, " + killed.failed() / MS + " to fail");
                x.close();
            }
        }
    }

    /** A pipe removed after it stalled counts one fault, for the stall, and ends as removed. */
    @ParameterizedTest @EnumSource(names = {"ACTIVE", "SUSPECT"})
    void aStalledPipeIsRemoved(PipeInfo.Out state) throws Exception {
        var x = new SlowPipeSim(CARRIER, 5 * MS, AFFINITY, FAST, FAST);
        Session s = x.end[0];
        do x.send(64 * KIB, 60 * S); while (x.stream.snd.mps() == null || x.stream.snd.mps().sched.bound() < 0);
        Pipe p = s.pipes().get(x.stream.snd.mps().sched.bound());
        long from = x.now - x.start;
        x.outages = List.of(new SlowPipeSim.Outage(x.pipes.indexOf(p), from, from + 500 * MS));
        var faults = new AtomicInteger();
        p.member().candidate("carrier");
        s.memberFeedback(health -> { if (health.failed()) faults.incrementAndGet(); });
        x.offer(64 * KIB);
        assertTrue(x.until(10 * S, () -> p.mp().health.suspects() != 0 && Attach.OUT_STATES[p.mp().out()] == state),
                () -> "the pipe is not " + state);
        s.removePipe(p.id, true);
        var last = new AtomicReference<DirectionHealth>();
        assertTrue(x.until(10 * S, () -> {
            for (Event e; (e = s.outbox().pollEvent()) != null;) {
                var change = e.health();
                if (change != null && change.pipe().value() == p.id && change.direction() == Direction.OUTBOUND) last.set(change.after());
            }
            return last.get() != null && last.get().state() == DirectionHealth.State.ENDED;
        }), () -> "the pipe does not end: " + last.get());
        assertEquals(DirectionHealth.Reason.PLANNED_DRAIN, last.get().reason());
        assertEquals(1, faults.get());
        x.close();
    }

    /**
     * Two slow pipes full of data hold up the few acknowledgements the receiver waits for. It must not fail a pipe on
     * which the data still arrives.
     */
    @Test void theReceiverKeepsSlowPipes() throws Exception {
        var x = new SlowPipeSim(CARRIER, 50 * MS, AFFINITY, SLOW, SLOW);
        assertTrue(x.play(200 * S, List.of(), SlowPipeSim.Flow.bulk(3, 8 * MIB / 3))[0].end() > 0);
        for (Session s : x.end) assertTrue(s.statsSnapshot().pipeFailures() == 0, "a pipe failed");
        x.close();
    }
}
