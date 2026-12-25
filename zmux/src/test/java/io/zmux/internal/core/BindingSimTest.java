package io.zmux.internal.core;

import static io.zmux.internal.core.CoreConfig.Policy.AFFINITY;
import static io.zmux.internal.core.CoreConfig.Policy.SPREAD_ETA;
import static io.zmux.internal.core.CoreConfig.Policy.SPREAD_RATE_WEIGHTED;
import static io.zmux.internal.core.CoreConfig.Policy.SPREAD_ROUND_ROBIN;
import static io.zmux.internal.core.SlowPipeSim.KIB;
import static io.zmux.internal.core.SlowPipeSim.MIB;
import static io.zmux.internal.core.SlowPipeSim.MS;
import static io.zmux.internal.core.SlowPipeSim.drop;
import static io.zmux.internal.core.SlowPipeSim.steady;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.internal.core.SlowPipeSim.Change;
import io.zmux.internal.core.SlowPipeSim.Flow;
import io.zmux.internal.core.SlowPipeSim.Outage;
import io.zmux.internal.core.SlowPipeSim.Rate;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Which pipe directions use, and when they leave one, on a virtual clock. */
@Timeout(120)
class BindingSimTest {
    private static final long S = Time.SECOND;
    private static final Rate FAST = steady(8 * MIB);

    private static Rate slows(double to) { return drop(300 * MS, 8 * MIB, to); }

    /** Bulk directions leave a slow pipe: 16 MiB take 2 s on the fast one. */
    @ParameterizedTest
    @CsvSource({"64, 2000", "128, 2000", "256, 1000", "1024, 250"})
    void bulkLeavesASlowPipe(int kib, long wait) throws Exception {
        for (long delay : new long[] {5 * MS, 25 * MS}) {
            for (int n : new int[] {1, 2, 16}) {
                leaves(delay, n, 2400 * MS + (n == 1 ? wait * MS : 0), steady(kib * KIB), FAST);
                if (delay == 5 * MS && n != 1) leaves(delay, n, 2400 * MS, FAST, steady(kib * KIB));
            }
        }
    }

    private static void leaves(long delay, int n, long limit, Rate... rates) throws Exception {
        var x = new SlowPipeSim(delay, AFFINITY, rates);
        long took = x.play(120 * S, List.of(), Flow.bulk(n, 16 * MIB / n))[0].end();
        assertTrue(took >= 0 && took <= limit && x.moves <= 2 * n,
                () -> n + " streams, " + delay / MS + " ms: took " + took / MS + " ms of " + limit / MS + " with " + x.moves + " moves");
        x.close();
    }

    /** Similar pipes share the streams, and noise does not make them wander. */
    @ParameterizedTest
    @CsvSource({"equal, 4", "close, 4", "noisy, 5"})
    void similarPipesShareTheStreams(String kind, int most) throws Exception {
        for (long delay : new long[] {5 * MS, 25 * MS}) {
            for (int n : new int[] {1, 4, 16}) {
                var rates = switch (kind) {
                    case "equal" -> new Rate[] {FAST, FAST};
                    case "close" -> new Rate[] {FAST, steady(7 * MIB)};
                    default -> new Rate[] {noisy(1), noisy(99)};
                };
                var x = new SlowPipeSim(delay, AFFINITY, rates);
                long limit = n == 1 ? 2400 * MS : 1700 * MS;
                long took = x.play(120 * S, List.of(), Flow.bulk(n, 16 * MIB / n))[0].end();
                assertTrue(took >= 0 && took <= limit && x.moves <= most * n,
                        () -> n + " streams, " + delay / MS + " ms: took " + took / MS + " ms with " + x.moves + " moves");
                x.close();
            }
        }
    }

    /** Changes every 100 ms, evenly within 60 % around 8 MiB/s. */
    private static Rate noisy(long seed) {
        return time -> {
            long h = (time / (100 * MS) + seed) * 0x9E3779B97F4A7C15L;
            h ^= h >>> 31;
            h *= 0xBF58476D1CE4E5B9L;
            h ^= h >>> 29;
            return 8 * MIB * (0.4 + 1.2 * Long.remainderUnsigned(h, 1000) / 1000);
        };
    }

    /**
     * A bulk direction leaves a pipe that got slow at once: what is in flight there goes out once more on the fast one,
     * and no byte three times. Similar pipes are not worth copies.
     */
    @ParameterizedTest
    @CsvSource({"64, 5, 1, 2500, 512", "64, 25, 2, 2100, 1536", "5120, 5, 1, 2500, 0"})
    void copiesGoOutOnce(int kib, long delay, int n, long limit, long most) throws Exception {
        var x = new SlowPipeSim(delay * MS, AFFINITY, slows(kib * KIB), FAST);
        long took = x.play(120 * S, List.of(), Flow.bulk(n, 16 * MIB / n))[0].end();
        var stats = x.end[0].statsSnapshot();
        assertTrue(took >= 0 && took <= limit * MS, () -> "took " + took / MS + " ms");
        assertEquals(16 * KIB + n, x.sent, "each stream begins with a few bytes of its own");
        assertTrue(x.mostSent <= 2, "sent three times");
        assertEquals(most != 0, stats.bytesOpportunistic() != 0);
        assertTrue(stats.bytesReinjected() <= most * KIB, () -> stats.bytesReinjected() / KIB + " KiB sent twice");
        x.close();
    }

    record Scenario(String name, long delay, List<Rate> rates, List<Change> changes, List<Flow> flows, long most) {
        @Override public String toString() { return name; }
    }

    private static Scenario of(String name, long delay, List<Rate> rates, List<Change> changes, long most, Flow... flows) {
        return new Scenario(name, delay * MS, rates, changes, List.of(flows), most * MS);
    }

    private static Flow small(int n) { return Flow.bulk(n, 48 * MIB / n); }

    /** What a transfer over fresh pipes does not show; most is for the last flow, to its end. */
    static Stream<Scenario> scenarios() {
        List<Change> none = List.of();
        Flow ramp = Flow.bulk(4, 4 * MIB), later = Flow.bulk(1, 16 * MIB).from(1200 * MS, 1);
        List<Rate> three = List.of(slows(64 * KIB), drop(500 * MS, 6 * MIB, 1.5 * MIB), FAST);
        return Stream.of(
                // Copies for a pipe that may not carry them must not keep the timers busy.
                of("three pipes", 5, three, none, 6000, Flow.bulk(1, 8 * MIB)),
                of("standby", 25, List.of(slows(256 * KIB), FAST), List.of(new Change(640 * MS, 1, 0, true, false)), 10000, Flow.bulk(1, 4 * MIB)),
                // Gaps of an idle or barely used pipe are not its pace.
                of("window ramp 8+1", 50, List.of(FAST, steady(MIB)), none, 2600, ramp, later),
                of("window ramp 8+2", 10, List.of(FAST, steady(2 * MIB)), none, 2400, ramp, later),
                of("window ramp 20+8", 25, List.of(steady(20 * MIB), FAST), none, 1200, ramp, later),
                // Small streams leave a slow pipe as well.
                of("16 streams", 25, List.of(slows(64 * KIB), FAST), none, 6500, small(16)),
                of("200 streams", 25, List.of(slows(64 * KIB), FAST), none, 6500, small(200)),
                of("200 streams 256K", 25, List.of(slows(256 * KIB), FAST), none, 6500, small(200)),
                // A pipe that never carried a load gets a try, and one that turns out slow is left again.
                of("unknown third pipe", 5, three, none, 4200, Flow.bulk(1, 24 * MIB)),
                of("unknown fast pipe", 5, List.of(steady(2 * MIB), FAST), none, 3700, Flow.bulk(1, 24 * MIB)),
                of("unknown slow pipe", 5, List.of(FAST, steady(64 * KIB)), none, 3400, Flow.bulk(1, 24 * MIB)),
                // A pause is no reason to measure the base RTT again, which holds the pipe to a fraction of its rate.
                of("burst after a pause", 10, List.of(steady(48 * MIB), steady(4 * MIB)), none, 600, Flow.bulk(4, 8 * MIB),
                        Flow.bulk(1, 16 * MIB).from(1500 * MS, 1)),
                // The preferred tier cannot send this within the overflow delay.
                of("slow first tier", 10, List.of(steady(16 * MIB), steady(256 * KIB)), List.of(new Change(0, 0, 3, false, false)), 3000,
                        Flow.bulk(1, 8 * MIB), Flow.bulk(1, 24 * MIB).from(300 * MS, 1)),
                // What a short slow phase made of the faster pipe does not keep the streams off it for good.
                of("past slow phase", 5, List.of(time -> time >= S && time < 1300 * MS ? 64 * KIB : 8 * MIB, steady(4 * MIB)), none, 6000,
                        Flow.bulk(1, 16 * MIB), Flow.bulk(1, 32 * MIB).from(15 * S, 0)),
                // Copies for a less-preferred tier do not wait for its turn.
                of("drop of the first tier", 25, List.of(slows(256 * KIB), FAST), List.of(new Change(0, 1, 3, false, false)), 1500,
                        Flow.bulk(1, 4 * MIB).finished()),
                of("drain", 25, List.of(slows(128 * KIB), steady(4 * MIB)), List.of(new Change(320 * MS, 0, 0, false, true)), 2500,
                        Flow.bulk(1, 4 * MIB).finished()),
                // The FIN leaves the slow pipe with the data.
                of("end", 25, List.of(slows(128 * KIB), FAST), none, 1200, Flow.bulk(1, 2560 * KIB).finished()),
                of("end of 4M", 25, List.of(slows(128 * KIB), FAST), none, 1300, Flow.bulk(1, 4 * MIB).finished()),
                // The loss of the slow pipe finds copies queued for a target that a change of the settings then takes away.
                of("loss of a queued copy", 10, List.of(steady(1.2431542743177426 * MIB),
                                drop(100 * MS, 2.0754114528328307 * MIB, 0.022155465550643027 * MIB), steady(0.0757973617137122 * MIB)),
                        List.of(new Change(2 * S, 1, 3, false, false)), 9000, Flow.messages(200, 20 * MS, 100), Flow.bulk(64, 128 * KIB).finished()));
    }

    @ParameterizedTest @MethodSource("scenarios")
    void trafficThatAFreshTransferDoesNotShow(Scenario c) throws Exception {
        var x = new SlowPipeSim(c.delay, AFFINITY, c.rates.toArray(Rate[]::new));
        var took = x.play(120 * S, c.changes, c.flows.toArray(Flow[]::new));
        long end = took[took.length - 1].end();
        assertTrue(end >= 0 && end <= c.most, () -> "ended after " + end / MS + " ms, want at most " + c.most / MS + "; "
                + x.suspicions() + " suspicions, " + x.end[0].statsSnapshot().bytesReinjected() / KIB + " KiB sent twice");
        x.close();
    }

    /** A direction that spreads and has used up its credit does not wait for the few bytes it gave a pipe that then got slow. */
    @ParameterizedTest
    @CsvSource({"16, 1", "16, 25", "128, 1", "128, 25"})
    void aSpreadDirectionLeavesASlowPipe(int kib, long delay) throws Exception {
        for (var policy : List.of(SPREAD_ETA, SPREAD_ROUND_ROBIN, SPREAD_RATE_WEIGHTED)) {
            // With the credit used up nothing may arrive that shows how slow the pipe got: then only its suspicion does.
            long most = policy == SPREAD_ETA && delay == 25 ? 2500 : 600;
            for (int seed = 0; seed < 16; seed++) {
                var x = new SlowPipeSim(seed, SlowPipeSim.CARRIER, delay * MS, policy, drop(100 * MS, 1.6 * MIB, kib * KIB), steady(47 * MIB));
                long end = x.play(60 * S, List.of(), Flow.bulk(1, 4 * MIB).from(300 * MS, 0))[0].end();
                String run = policy + ", seed " + seed;
                assertTrue(end >= 0 && end <= most * MS, () -> run + ": ended after " + end / MS + " ms");
                x.close();
            }
        }
    }

    static IntStream seeds() { return IntStream.range(0, 160); }

    private static int pick(SplittableRandom r, int... of) { return of[r.nextInt(of.length)]; }

    /**
     * Every byte and the end of every stream arrive, no timer spins and no copy shares the pipe of its original, whatever
     * the pipes and the traffic do. The settings may leave only a slow pipe to use, so that a run without them must end
     * within a time the rates allow.
     */
    @ParameterizedTest @MethodSource("seeds")
    void everythingArrivesWhateverThePipesDo(int seed) throws Exception {
        var r = new SplittableRandom(seed);
        int n = pick(r, 2, 2, 3, 4), base = pick(r, 1, 5, 10, 25, 50, 100, 200);
        var rates = new Rate[n];
        long[] far = new long[n];
        for (int i = 0; i < n; i++) {
            double from = Math.pow(2, r.nextDouble() * 9 - 3) * MIB; // 128 KiB/s to 64 MiB/s
            double to = r.nextInt(4) == 0 ? Math.max(16 * KIB, from * Math.pow(2, -r.nextDouble() * 7)) : from;
            if (i == n - 1) from = to = Math.max(from, 2 * MIB);
            rates[i] = drop(pick(r, 100, 300, 600, 1500) * MS, from, to);
            far[i] = Math.min(200, base * pick(r, 1, 1, 2, 3)) * MS;
        }
        boolean fin = r.nextInt(3) != 0;
        var flows = new ArrayList<Flow>();
        switch (r.nextInt(5)) { // earlier traffic
            case 0 -> flows.add(Flow.bulk(4, 256 * KIB));
            case 1 -> flows.add(Flow.messages(pick(r, 100, 1300, 4000), 50 * MS, 20));
            case 2 -> flows.add(Flow.bulk(pick(r, 1, 10), pick(r, 4000, 200000)));
            default -> { }
        }
        int streams = pick(r, 1, 2, 4, 16, 64, 200);
        int after = flows.size();
        flows.add(Flow.bulk(streams, 4 * MIB / streams).from(pick(r, 10, 300, 1200, 12000) * MS, after));
        flows.add(Flow.messages(200, 20 * MS, 30).from(0, after));
        if (fin) flows.replaceAll(Flow::finished);
        var changes = new ArrayList<Change>();
        if (r.nextInt(4) == 0) {
            changes.add(new Change(pick(r, 100, 400, 900) * MS, r.nextInt(n), pick(r, 0, 3), r.nextInt(2) == 0, false));
        }
        var policy = switch (seed % 8) {
            case 2 -> SPREAD_ETA;
            case 4 -> SPREAD_ROUND_ROBIN;
            case 7 -> SPREAD_RATE_WEIGHTED;
            default -> AFFINITY;
        };
        var x = new SlowPipeSim(base * MS, policy, rates);
        x.delay = far;
        if (r.nextInt(3) == 0) {
            long from = pick(r, 50, 200, 500, 1200) * MS;
            x.outages = List.of(new Outage(r.nextInt(n), from, from + pick(r, 100, 800, 2000) * MS));
        }
        var took = x.play(changes.isEmpty() ? 60 * S : 1000 * S, changes, flows.toArray(Flow[]::new));
        for (int i = 0; i < took.length; i++) assertTrue(took[i].end() >= 0, "flow " + i + " of " + took.length + ": " + took[i]);
        x.close();
    }
}
