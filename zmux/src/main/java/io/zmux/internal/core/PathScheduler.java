package io.zmux.internal.core;

import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Scheduling decisions of a multipath session: the per-opportunity decision, ECF/BLEST spread, weighted
 * round-robin, affinity bindings, redundancy and custom policy requests.
 */
public final class PathScheduler {
    /** What PathScheduler asks of the rest of the path layer and the session. */
    interface Port {
        /** The session's current scheduling policy. */
        CoreConfig.Policy policy();

        /** See {@link Tiers}. */
        boolean admits(Tiers.Gate g, Pipe p);

        /** See {@link Tiers}. */
        Tiers.Gate buildGate();

        /** See {@link Retention}. */
        void copyChunk(PathScheduler.Decision d, RecordWriter w, Stream st, long off, long n, boolean fin);

        /** See {@link Tiers}. */
        boolean gateUsable(Tiers.Gate g, Pipe p);

        /** An affinity direction moved to another pipe. */
        void moved(Stream st);

        /** The pipe that the copies of st were meant for can no longer take them. */
        void endLeaving(Stream st);

        /** Visits the directions with data to acknowledge and none for the stream scheduler. */
        void eachAwaitingAck(java.util.function.Consumer<Stream> visitor);

        /** The session clock. */
        long now();

        /** See {@link Resume}. */
        boolean reinjectRoom(Pipe p);

        /** See {@link Tiers}. */
        boolean takes(Tiers.Gate g, Pipe p);

    }

    static final double ECF_BETA = 0.25;
    static final int PLACEMENT_ROUNDS = 4;
    static final long PICK_WAIT = Time.MILLISECOND;
    /** How often every affinity binding is judged again at most. */
    static final long JUDGE_EVERY = 20 * Time.MILLISECOND;
    /** The first rate samples come from a window that still grows: a rate is known after so many round trips. */
    static final int SETTLE_ROUNDS = 4;
    /**
     * While another rate is known, an unknown one counts as so many times the highest known, or a pipe that never
     * carried a load would never get any. The first try costs a few round trips if the pipe is slow, so only a direction
     * with at least TRY_ROUNDS round trips of data to send makes it.
     */
    static final int UNTRIED_GAIN = 4, TRY_ROUNDS = 10;

    private final Port port;
    private final CoreConfig cfg;
    private final ConnFlow conn;
    private final StreamScheduler sched;
    private final Transmitter tx;
    private final PipeTable pipes;
    private final StreamsView streams;
    private final PathMetrics metrics;
    private final Decision dec = new Decision();
    private final Decision probeDecision = new Decision();
    /** Earliest projected change of binding cost. */
    private long bindingDeadline = Time.NEVER;
    /** Earliest time a new judgement is allowed. */
    private long judgeAt = Long.MIN_VALUE;
    /** Even an idle direction can resume using an earlier affinity binding. */
    private boolean hasUsedBindings;
    /** The pipes' prices are those of the current write opportunity. */
    private boolean priced;
    // Custom policy.
    private long pickGen;
    private boolean pickWanted;
    private ArrayList<Stream> pickQ;
    private long inputEpoch;
    private final SessionStats stats;
    private boolean pickTimer;
    private long pickDeadline;

    PathScheduler(CoreConfig cfg, SessionStats stats, ConnFlow conn, StreamScheduler sched, Transmitter tx, PipeTable pipes, StreamsView streams,
                  PathMetrics metrics, Port port) {
        this.port = port;
        this.cfg = cfg;
        this.stats = stats;
        this.conn = conn;
        this.sched = sched;
        this.tx = tx;
        this.pipes = pipes;
        this.streams = streams;
        this.metrics = metrics;
    }


    /** Probes placement without consuming a turn or requesting a custom pick. A null lane checks all of p. */
    boolean anyStreamOn(Pipe p, Pipe.OutLane ol, Tiers.Gate gate) {
        opportunity();
        newDecision(probeDecision, p, ol, gate);
        return tx.dataPendingOn(p, ol, probeDecision);
    }

    /** What every stream's choice at one write opportunity of a pipe shares. */
    static final class Decision {
        private Pipe p;
        private Pipe.OutLane lane;
        Pipe p() { return p; }
        private Tiers.Gate g;
        Tiers.Gate g() { return g; }
        private long now;
        private java.util.IdentityHashMap<Pipe, Arrival> arrivals;

        private Arrival estimate(PathScheduler scheduler, Pipe pipe) {
            Arrival value = arrivals.get(pipe);
            if (value == null) {
                value = scheduler.estimate(pipe, now);
                arrivals.put(pipe, value);
            }
            return value;
        }

        private double reorderLimit;
        private double commonResidual;
        double commonResidual() { return commonResidual; }
        private Pipe fastest;
        Pipe fastest() { return fastest; }
        private LevelStats lv;
        private int tier;
        int tier() { return tier; }
        private boolean multiTier;
        private boolean open;
        private boolean usable;
        private boolean takes;
        boolean takes() { return takes; }
        private boolean joiningTakes;
    }

    /** Ready amounts of the stream directions by urgency level, for ECF's backlog and BLEST's share. */
    static final class LevelStats {
        private boolean valid;
        final long[] total = new long[8];
        final long[] nonIncr = new long[8];
        final long[][] incr = new long[8][];
        final int[] incrN = new int[8];
        final long[][] prefix = new long[8][];

        long cappedSum(int u, long r) {
            long[] x = incr[u];
            int n = incrN[u];
            int lo = 0, hi = n;
            while (lo < hi) {
                int m = (lo + hi) >>> 1;
                if (x[m] <= r) lo = m + 1;
                else hi = m;
            }
            long sum = lo > 0 ? prefix[u][lo - 1] : 0;
            return sum + (long) (n - lo) * r;
        }
    }

    /** Prepares the decision for pipe p now. */
    void newDecision(Decision d, Pipe p) {
        newDecision(d, p, null, port.buildGate());
    }

    void newDecision(Decision d, Pipe p, Pipe.OutLane lane, Tiers.Gate gate) {
        LevelStats lv = d.lv;
        d.p = p;
        d.lane = lane;
        d.now = port.now();
        if (d.arrivals == null) d.arrivals = new java.util.IdentityHashMap<>(pipes.all().size());
        else d.arrivals.clear();
        if (lv != null) lv.valid = false;
        d.fastest = null;
        d.reorderLimit = -1;
        d.tier = -1;
        d.multiTier = d.usable = d.takes = false;
        d.open = lane == null ? metrics.open(p) : metrics.laneOpen(p, lane);
        d.g = gate;
        d.joiningTakes = false;
        if (d.g == null) return;
        d.multiTier = d.g.tiers.size() > 1;
        d.usable = port.gateUsable(d.g, p);
        d.takes = port.takes(d.g, p);
        d.tier = d.g.tierOf(p);
        if (d.tier >= 0) d.fastest = earliestTwo(d, d.g, d.tier, cfg.spreadChunk(), null)[0];
    }

    /** Updates the decision after a chunk: only a multi-tier gate depends on the data the chunk took. */
    void renewDecision(Decision d) {
        if (d.lv != null) d.lv.valid = false;
        if (d.multiTier) newDecision(d, d.p, d.lane, port.buildGate());
    }

    CoreConfig.Policy policyOf(Stream st) {
        CoreConfig.Policy own = ownPolicy(st);
        return own != null ? own : port.policy();
    }

    /** Whether the next chunk of st may go on the decision's pipe. */
    boolean onPipe(Decision d, Stream st) {
        if (!d.open) return false;
        Pipe p = d.p;
        StreamSend.SendPart sp = st.snd;
        if (d.g == null) return d.joiningTakes;
        PathStreamState m = sp.mps();
        if (m != null && m.ret.lossPending()) return d.takes && d.fastest == p && port.reinjectRoom(p);
        if (m != null && m.ret.leaving() != null) {
            // Another pipe may carry the originals, so the copies keep the one they were chosen for.
            Pipe to = m.ret.leaving().to();
            if (port.gateUsable(d.g, to)) return p == to;
            if (d != probeDecision) port.endLeaving(st);
        }
        if (d.takes && redundant(st)) {
            long l = Num.clamp(metrics.readyBytes(st), 1, cfg.spreadChunk());
            Pipe[] two = earliestTwo(d, d.g, d.tier, l, null);
            if (two[1] != null && (two[0] == p || two[1] == p)) return true;
        }
        return switch (policyOf(st)) {
            case AFFINITY -> d.usable && p == affinityTarget(d, st);
            case CUSTOM -> customOk(d, st);
            case SPREAD_ETA -> d.takes && spreadEtaOk(d, st);
            case SPREAD_ROUND_ROBIN, SPREAD_RATE_WEIGHTED -> d.takes && p == rrPick(d.g, d.tier, st);
            case SESSION_AFFINITY -> d.takes && p == d.g.tiers.get(d.tier).active();
        };
    }

    /** New stream data of st, [off, off+n), went on the decision's pipe. */
    void chunkSent(Decision d, RecordWriter w, Stream st, long off, long n, boolean fin) {
        Pipe p = d.p;
        switch (policyOf(st)) {
            case AFFINITY -> bindOnSend(p, st, n);
            case SPREAD_ROUND_ROBIN, SPREAD_RATE_WEIGHTED -> {
                if (d.g != null) rrSent(d.g, d.tier, p, st, n, off + n, st.snd.sendEnd());
            }
            case CUSTOM -> customUsed(st, n);
            default -> { }
        }
        if (d.g != null) port.copyChunk(d, w, st, off, n, fin);
    }

    /** The placement rate: R_p, or for a usable pipe without a bottleneck sample the fastest measured of its tier. */
    double placementRate(Pipe p) {
        RateEstimator e = p.out().snd.re();
        double own = e.value();
        Attach a = p.mp();
        if (a.rtt().inflated() || e.measured() || (a.sched.placedSet && e.round() >= a.sched.placedFrom + PLACEMENT_ROUNDS) || !metrics.pipeUsable(p, false)) return own;
        long pr = a.effPrio();
        boolean sb = a.effStandby();
        double fastest = 0;
        for (Pipe q : pipes.all()) {
            if (q == p || q.mp() == null || q.out() == null || q.mp().rtt().inflated() || !q.out().snd.re().measured() || !metrics.pipeUsable(q, false)) continue;
            if (q.mp().effPrio() == pr && q.mp().effStandby() == sb) fastest = Math.max(fastest, q.out().snd.re().value());
        }
        if (fastest <= own) return own;
        if (!a.sched.placedSet) {
            a.sched.placedSet = true;
            a.sched.placedFrom = e.round();
        }
        return fastest;
    }

    /** The same handoff snapshot prices every candidate length, including
     * ECF's counterfactual fast backlog and the BLEST delay spread. */
    record Arrival(double visible, double rate, double residual, long propagation, double service) {
        double delay() { return propagation / 1e9 + residual; }
        double seconds(long bytes) { return delay() + visible + bytes / rate; }
        long nanos(long bytes) {
            if (rate == Double.POSITIVE_INFINITY) return propagation;
            return (long) Math.ceil(seconds(bytes) * Time.SECOND);
        }
    }

    private Arrival estimate(Pipe p, long now) {
        double rate = Math.max(placementRate(p), 1);
        double visible = metrics.queued(p) / rate;
        long propagation = metrics.owd(p);
        double residual = metrics.residual(p, visible, now);
        return new Arrival(visible, rate, residual, propagation, metrics.rateOf(p));
    }

    private Arrival estimate(Decision d, Pipe p) {
        return d == null ? estimate(p, port.now()) : d.estimate(this, p);
    }

    double eta(Pipe p, long bytes) { return estimate(p, port.now()).seconds(bytes); }

    Arrival arrival(Pipe p) {
        var measured = metrics.measured(p);
        if (measured != null) return new Arrival(0, Double.POSITIVE_INFINITY, 0, measured.eta(), 0);
        return estimate(p, port.now());
    }

    long repairEta(Pipe p, long bytes) {
        return arrival(p).nanos(bytes);
    }

    Pipe fastestIn(Tiers.Gate g, int ti, long l, Pipe except) {
        return earliestTwo(g, ti, l, except)[0];
    }

    /** The two pipes of tier ti with the smallest ETA for l bytes, earliest first (ties to the lower ID). */
    Pipe[] earliestTwo(Tiers.Gate g, int ti, long l, Pipe except) {
        return earliestTwo(null, g, ti, l, except);
    }

    private Pipe[] earliestTwo(Decision d, Tiers.Gate g, int ti, long l, Pipe except) {
        Pipe a = null, b = null;
        double ea = 0, eb = 0;
        if (ti >= 0 && ti < g.tiers.size()) {
            for (Pipe q : g.tierPipes(ti)) {
                if (q == except) continue;
                double e = estimate(d, q).seconds(l);
                if (a == null || e < ea || (e == ea && q.id < a.id)) {
                    b = a;
                    eb = ea;
                    a = q;
                    ea = e;
                } else if (b == null || e < eb || (e == eb && q.id < b.id)) {
                    b = q;
                    eb = e;
                }
            }
        }
        return new Pipe[] {a, b};
    }

    LevelStats levels(Decision d) {
        if (d.lv == null) d.lv = new LevelStats();
        LevelStats lv = d.lv;
        if (lv.valid) return lv;
        Arrays.fill(lv.total, 0);
        Arrays.fill(lv.nonIncr, 0);
        Arrays.fill(lv.incrN, 0);
        StreamScheduler.Iter it = new StreamScheduler.Iter().reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) {
            long r = metrics.readyBytes(st);
            if (r == 0) continue;
            int u = st.urgency & 7;
            lv.total[u] += r;
            if (st.incremental) {
                if (lv.incr[u] == null || lv.incrN[u] == lv.incr[u].length) {
                    lv.incr[u] = Arrays.copyOf(lv.incr[u] == null ? new long[0] : lv.incr[u], Math.max(4, lv.incrN[u] * 2));
                }
                lv.incr[u][lv.incrN[u]++] = r;
            } else {
                lv.nonIncr[u] += r;
            }
        }
        for (int u = 0; u < 8; u++) {
            int n = lv.incrN[u];
            long[] incremental = lv.incr[u];
            if (incremental == null) continue; // No incremental stream has used this level.
            if (incremental.length > 4) {
                int capacity = incremental.length;
                while (capacity > 4 && n <= capacity / 4) capacity /= 2;
                if (capacity != incremental.length) {
                    incremental = Arrays.copyOf(incremental, capacity);
                    lv.incr[u] = incremental;
                    lv.prefix[u] = null;
                }
            }
            if (n == 0) continue;
            Arrays.sort(incremental, 0, n);
            if (lv.prefix[u] == null || lv.prefix[u].length < n) lv.prefix[u] = new long[incremental.length];
            long sum = 0;
            for (int k = 0; k < n; k++) {
                sum += incremental[k];
                lv.prefix[u][k] = sum;
            }
        }
        lv.valid = true;
        return lv;
    }

    /** spread-eta: earliest arrival with the ECF backlog and the BLEST credit test. */
    boolean spreadEtaOk(Decision d, Stream st) {
        Tiers.Gate g = d.g;
        Pipe p = d.p;
        long ready = metrics.readyBytes(st);
        long whole = cfg.spreadChunk();
        long chunk = Num.clamp(ready, 1, whole);
        Pipe f = d.fastest;
        if (chunk != whole) f = earliestTwo(d, g, d.tier, chunk, null)[0];
        if (f == null) return false;
        if (f == p) return true;
        Arrival fast = estimate(d, f);
        double etaP = estimate(d, p).seconds(chunk);
        if (etaP <= fast.seconds(chunk)) return true;
        int u = st.urgency & 7;
        LevelStats lv = levels(d);
        long more = 0;
        for (int v = 0; v < u; v++) more += lv.total[v];
        long room = conn.room();
        long backlog;
        double beta = ECF_BETA;
        if (u <= 2) {
            backlog = Math.min(room, more);
            beta = 0;
        } else {
            long level = st.incremental ? lv.nonIncr[u] + lv.cappedSum(u, ready) : lv.total[u];
            backlog = Math.min(room, more + level);
            backlog -= Math.min(backlog, chunk);
        }
        if (etaP > (1 + beta) * fast.seconds(backlog + chunk)) return false;
        double interval = etaP - fast.propagation() / 1e9;
        double need = fast.service() * interval;
        if (need > room) return false;
        int n = st.incremental ? Math.max(1, lv.incrN[u]) : 1;
        long sroom = st.snd.maxData() - Math.min(st.snd.maxData(), st.snd.sent());
        if (need / n > sroom) return false;
        double budget = reorderBudget(d);
        return fast.service() * (interval - d.commonResidual) <= budget;
    }

    /** The arrival snapshot lasts one decision. Credit may change after each chunk. */
    double reorderBudget(Decision d) {
        if (d.reorderLimit < 0) {
            double service = 0;
            for (Pipe p : pipes.all()) {
                if (p.liveOut()) service += metrics.rateOf(p);
            }
            double lo = 0, hi = 0, common = 0;
            // All usable tiers, including those below the overflow gate.
            if (d.g != null) {
                for (int i = 0; i < d.g.pipes.size(); i++) {
                    Arrival price = estimate(d, d.g.pipes.get(i));
                    if (i == 0 || price.delay() < lo) lo = price.delay();
                    if (i == 0 || price.delay() > hi) hi = price.delay();
                    if (i == 0 || price.residual() < common) common = price.residual();
                }
            }
            d.commonResidual = common;
            d.reorderLimit = 2 * service * (hi - lo) + cfg.spreadChunk();
        }
        return Math.min((double) conn.room(), d.reorderLimit);
    }

    private interface WeightVisitor {
        void visit(Pipe p, double w);
    }

    private void rrWeights(Tiers.Gate g, int ti, boolean byRate, WeightVisitor f) {
        boolean allZero = true;
        for (Pipe q : g.tierPipes(ti)) if (metrics.open(q) && q.mp().tier.weight() > 0) allZero = false;
        for (Pipe q : g.tierPipes(ti)) {
            if (!metrics.open(q)) continue;
            double w = allZero ? 1 : q.mp().tier.weight();
            if (w == 0) continue;
            if (byRate) w *= Math.max(placementRate(q), 1);
            f.visit(q, w);
        }
    }

    /** The session policy's round-robin turn: its pipe (-1: none) and the bytes given in it. */
    private long turnPipe = -1, turnFill;

    /** The pipe whose round-robin turn st's policy is filling, or -1. */
    private long turnOf(Stream st, boolean own) {
        return own ? st.snd.mp().sched.turnPipe : turnPipe;
    }

    private long fillOf(Stream st, boolean own) {
        return own ? st.snd.mp().sched.turnFill : turnFill;
    }

    private void setTurn(Stream st, boolean own, long pipe, long fill) {
        if (own) {
            st.snd.mp().sched.turnPipe = pipe;
            st.snd.mp().sched.turnFill = fill;
        } else {
            turnPipe = pipe;
            turnFill = fill;
        }
    }

    /**
     * The most a chunk of st may carry on the decision's pipe: under a round-robin policy, what is left of the
     * current turn, so that a pipe never takes more than one spread chunk per turn; else one spread chunk.
     */
    long chunkRoom(Stream st) {
        CoreConfig.Policy p = policyOf(st);
        if (p != CoreConfig.Policy.SPREAD_ROUND_ROBIN && p != CoreConfig.Policy.SPREAD_RATE_WEIGHTED) return cfg.spreadChunk();
        boolean own = ownPolicy(st) != null;
        return turnOf(st, own) < 0 ? cfg.spreadChunk() : Math.max(1, cfg.spreadChunk() - fillOf(st, own));
    }

    double rrCurrent(Stream st, boolean own, Pipe p) {
        if (!own) return p.mp().sched.rrCur;
        return st.snd.mps() == null ? 0 : st.snd.mps().sched.rr(p.id);
    }

    Pipe rrPick(Tiers.Gate g, int ti, Stream st) {
        boolean own = ownPolicy(st) != null;
        boolean byRate = policyOf(st) == CoreConfig.Policy.SPREAD_RATE_WEIGHTED;
        Pipe[] best = {null};
        double[] bv = {0};
        long turn = turnOf(st, own);
        Pipe[] holding = {null};
        rrWeights(g, ti, byRate, (q, w) -> {
            if (q.id == turn) holding[0] = q;
            double v = rrCurrent(st, own, q) + w;
            int order = Double.compare(v, bv[0]);
            if (best[0] == null || order > 0 || (order == 0 && q.id < best[0].id)) {
                best[0] = q;
                bv[0] = v;
            }
        });
        // A turn cut short (stream credit, record room) while data waits goes on until it carried one chunk.
        return holding[0] != null ? holding[0] : best[0];
    }

    /**
     * n bytes of st went to p under a round-robin policy: the turn ends once it carried one spread chunk or the
     * write left nothing pending (end is the data's end, pending the end of what may still be sent); a FIN alone
     * does not count.
     */
    private void rrSent(Tiers.Gate g, int ti, Pipe p, Stream st, long n, long end, long pending) {
        if (n == 0) return;
        boolean own = ownPolicy(st) != null;
        long fill = turnOf(st, own) == p.id ? fillOf(st, own) + n : n;
        if (fill >= cfg.spreadChunk() || end >= pending) {
            setTurn(st, own, -1, 0);
            rrCommit(g, ti, p, st);
        } else {
            setTurn(st, own, p.id, fill);
        }
    }

    /** A chunk given to p: every candidate gains its weight, the chosen one gives up the sum. */
    void rrCommit(Tiers.Gate g, int ti, Pipe p, Stream st) {
        boolean own = ownPolicy(st) != null;
        boolean byRate = policyOf(st) == CoreConfig.Policy.SPREAD_RATE_WEIGHTED;
        double[] sum = {0};
        rrWeights(g, ti, byRate, (q, w) -> sum[0] += w);
        rrWeights(g, ti, byRate, (q, w) -> {
            double dv = q == p ? w - sum[0] : w;
            if (!own) q.mp().sched.rrCur += dv;
            else st.snd.mp().sched.rrAdd(q.id, dv);
        });
        for (Pipe q : pipes.all()) {
            if (q.mp() == null || port.admits(g, q)) continue;
            if (!own) q.mp().sched.rrCur = 0;
            else if (st.snd.mps() != null) st.snd.mps().sched.rrZero(q.id);
        }
    }

    long expectedBytes(Stream st) {
        return metrics.demand(st);
    }

    /** The pipe an affinity direction is bound to, or null. */
    Pipe boundPipe(Stream st) {
        PathStreamState m = st.snd.mps();
        Pipe p = m == null || !m.sched.bindSet ? null : pipes.get(m.sched.bindPipe);
        return p == null || p.mp() == null || p.out() == null ? null : p;
    }

    /** Where st counts while it awaits credit: on the pipe an affinity direction is bound to, else on every pipe. */
    CreditHold creditHold(Stream st) {
        Pipe p = policyOf(st) == CoreConfig.Policy.AFFINITY ? boundPipe(st) : null;
        return p == null ? pipes.creditHold : p.out().creditHold;
    }

    /** Moves st's count after its binding or policy changed. */
    void rebindCredit(Stream st) {
        if (st.snd.creditHeld()) st.snd.holdCredit(creditHold(st));
    }

    /** The pipe an affinity direction sends on now. */
    Pipe affinityTarget(Decision d, Stream st) {
        Pipe p = boundPipe(st);
        if (p != null && port.gateUsable(d.g, p)) return p;
        if (!priced) {
            pricePipes(d.g, false);
            priced = true;
        }
        return bindingChoice(d.g, st);
    }

    /** A write opportunity begins: what the pipes show, and what waits for them, is read again when it is needed. */
    void opportunity() { priced = false; }

    /**
     * The most-preferred tier that would send all it has to, st included, within the overflow delay; -1 when none has
     * the room.
     */
    private int passingTier(Tiers.Gate g, Stream st) {
        double d = cfg.overflowDelay() / 1e9;
        for (int i = 0; i < g.tiers.size(); i++) {
            double wait = expectedBytes(st), rate = 0;
            for (Pipe q : g.tierPipes(i)) {
                Slot price = q.mp().sched;
                wait += price.backlog + otherLoad(q, st);
                rate += price.rate;
            }
            if (wait / rate <= d) return i;
        }
        return -1;
    }

    /**
     * The pipe an affinity direction binds to: of the first tier with room, or of all when none has any, the one that
     * delivers what the direction has to send first. The pipes are priced.
     */
    private Pipe bindingChoice(Tiers.Gate g, Stream st) {
        int ti = passingTier(g, st);
        Pipe best = null;
        double least = 0;
        for (Pipe q : ti >= 0 ? g.tierPipes(ti) : g.pipes) {
            double cost = bindingCost(q, st);
            if (best == null || cost < least || (cost == least && q.id < best.id)) {
                best = q;
                least = cost;
            }
        }
        return best;
    }

    /**
     * The pipe that takes the copies of a direction which leaves slow pipes: the one it is bound to, the fastest under a
     * policy that spreads; null while there is none usable.
     */
    Pipe leavingTarget(Tiers.Gate g, Stream st, Pipe source) {
        if (policyOf(st) == CoreConfig.Policy.AFFINITY) {
            Pipe bound = boundPipe(st);
            return bound != null && bound != source && port.gateUsable(g, bound) ? bound : null;
        }
        Pipe best = null;
        double most = 0;
        for (Pipe q : g.pipes) {
            if (q == source || g.tierOf(q) > g.last()) continue;
            double rate = bindingRate(q);
            if (best == null || rate > most || (rate == most && q.id < best.id)) {
                best = q;
                most = rate;
            }
        }
        return best;
    }

    /** When p would have delivered all that st has to send, in seconds. */
    private double bindingCost(Pipe p, Stream st) {
        Slot price = p.mp().sched;
        return metrics.owd(p) / 1e9 + (price.backlog + otherLoad(p, st) + expectedBytes(st)) / price.rate;
    }

    /** What the other directions bound to p have to send. */
    private long otherLoad(Pipe p, Stream except) {
        long load = p.mp().sched.load;
        return boundPipe(except) == p ? load - Math.min(load, expectedBytes(except)) : load;
    }

    /** What lies ahead of the next byte handed to p: what waits in its carrier, or the bytes in flight beyond a round trip's. */
    double backlog(Pipe p, double rate) {
        AckEngine.Send ps = p.out().snd;
        return Math.max(metrics.queued(p), ps.so() - ps.cum() - rate * p.mp().rtt().min() / 1e9);
    }

    /**
     * The rate a binding counts on: R_p, but no more than p can have delivered lately. R_p is a maximum: it hides a drop
     * for ten round trips, and for good once p carries nothing.
     */
    double bindingRate(Pipe p) { return provenRate(p, metrics.rateOf(p)); }

    /**
     * Limits the rate assumed for p to what p has shown: its pace, and its oldest unacknowledged batch, as neither that
     * nor all that was ahead of it has arrived.
     */
    private double provenRate(Pipe p, double rate) {
        rate = Math.min(rate, p.mp().service.rate());
        var samples = p.out().snd.samples();
        if (!samples.isEmpty()) {
            Pipe.Sample x = Seq.first(samples);
            long late = Time.sub(Time.sub(port.now(), x.sent()), metrics.pto(p));
            if (late > 0) rate = Math.min(rate, (x.backlog() + x.lead()) * 1e9 / late);
        }
        return Math.max(rate, 1);
    }

    /**
     * First instant when the source needs longer for its bytes than the alternative needs for its bytes plus margin.
     * After one PTO the oldest unacknowledged sample bounds the time per byte by a rising straight line. If the
     * alternative starts slowing before the crossing, use the difference of the two slopes.
     */
    private long laterAt(Pipe source, double rate, double bytes, Pipe other, double otherRate, double otherBytes,
                         double margin) {
        double reference = otherBytes / otherRate + margin;
        if (bytes / rate > reference) return port.now();
        var samples = source.out().snd.samples();
        if (bytes <= 0 || bytes <= reference || samples.isEmpty()) return Time.NEVER;
        var sample = Seq.first(samples);
        double volume = sample.backlog() + sample.lead();
        long anchor = Time.add(sample.sent(), metrics.pto(source));
        double elapsed = volume * (reference / bytes) * Time.SECOND;
        var others = other.out().snd.samples();
        if (otherBytes > 0 && !others.isEmpty()) {
            var peer = Seq.first(others);
            double peerVolume = peer.backlog() + peer.lead();
            double starts = Time.sub(Time.add(peer.sent(), metrics.pto(other)), anchor)
                    + peerVolume * Time.SECOND / otherRate;
            if (elapsed >= starts) {
                double slope = (otherBytes / bytes) * (volume / peerVolume);
                double atFloor = otherBytes + margin;
                double floorCrossing = bytes > atFloor ? volume * (atFloor / bytes) * Time.SECOND : Double.POSITIVE_INFINITY;
                elapsed = Math.min(floorCrossing, slope < 1 ? starts + (elapsed - starts) / (1 - slope)
                        : Double.POSITIVE_INFINITY);
                if (elapsed >= volume * Time.SECOND) return Time.NEVER;
            }
        }
        // A strict comparison still false at this cut cannot become true within the same nanosecond.
        return Time.add(Math.max(port.now(), Time.add(anchor, (long) Math.floor(elapsed))), 1);
    }

    /**
     * Can two outbound rates differ enough to move data, now or as their oldest samples age?
     * Bound the fastest possible rate by the latest PTO and largest batch, and the slowest by
     * the earliest PTO and smallest batch. Until the fast bound starts falling its rate is
     * constant. Afterwards the ratio of the two ages decreases towards one.
     */
    boolean mayLeaveSlowPipe() {
        if (pipes.all().size() < 2) return false;
        double fast = 0, slow = Double.POSITIVE_INFINITY;
        double largest = 0, smallest = Double.POSITIVE_INFINITY;
        long earliest = Time.NEVER, latest = Long.MIN_VALUE;
        for (Pipe p : pipes.all()) {
            if (p.mp() == null || p.out() == null || !p.mp().liveOut()) continue;
            double rate = bindingRate(p);
            fast = Math.max(fast, rate);
            var send = p.out().snd;
            if (send.so() > send.cum()) slow = Math.min(slow, rate);
            if (send.samples().isEmpty()) {
                largest = Double.POSITIVE_INFINITY; // this pipe's rate can stay constant
                continue;
            }
            var first = Seq.first(send.samples());
            long anchor = Time.add(first.sent(), metrics.pto(p));
            double volume = first.backlog() + first.lead();
            latest = Math.max(latest, anchor);
            earliest = Math.min(earliest, anchor);
            largest = Math.max(largest, volume);
            smallest = Math.min(smallest, volume);
        }
        if (fast > Retention.MUCH_FASTER * slow) return true;
        if (smallest == Double.POSITIVE_INFINITY || fast <= Retention.MUCH_FASTER) return false;
        double headStart = Time.sub(latest, earliest) * (fast / Time.SECOND);
        return largest + headStart >= Retention.MUCH_FASTER * smallest;
    }

    /** Both the rate and the arrival advantage must hold for the same outstanding bytes. */
    long leaveAt(Pipe p, Pipe q, long ahead) {
        if (ahead == 0) return Time.NEVER;
        double slow = bindingRate(p), fast = bindingRate(q);
        long rateAt = laterAt(p, slow, 1, q, fast, Retention.MUCH_FASTER, 0);
        double trips = (p.mp().rtt().min() + (double) q.mp().rtt().min()) / 2e9;
        return Math.max(rateAt, laterThanBacklog(p, slow, (double) ahead, q, fast, 0, trips));
    }

    /** The backlog is the larger of the carrier queue and the flight beyond one round trip. */
    private long laterThanBacklog(Pipe p, double rate, double bytes, Pipe q, double fast, double load, double margin) {
        long queue = laterAt(p, rate, bytes, q, fast, load + metrics.queued(q), margin);
        long flight = laterAt(p, rate, bytes, q, fast, load + (q.out().snd.so() - q.out().snd.cum()),
                margin - q.mp().rtt().min() / 1e9);
        return Math.max(queue, flight);
    }

    private boolean rateKnown(Pipe p) {
        RateEstimator e = p.out().snd.re();
        return e.recent(port.now()) && Time.sub(port.now(), e.measuredAt()) >= SETTLE_ROUNDS * p.mp().rtt().smoothed();
    }

    /**
     * Takes the price of every pipe, for as many directions as there are: its rate and backlog, and what is bound to it.
     * With tryUnknown, pipes whose rate is not known count as worth a try.
     */
    private void pricePipes(Tiers.Gate g, boolean tryUnknown) {
        double known = 0;
        if (tryUnknown) for (Pipe p : g.pipes) if (rateKnown(p)) known = Math.max(known, bindingRate(p));
        for (Pipe p : pipes.all()) {
            if (p.mp() == null || p.out() == null) continue;
            Slot price = p.mp().sched;
            double rate = metrics.rateOf(p);
            price.guess = rate < UNTRIED_GAIN * known && !rateKnown(p);
            price.rate = provenRate(p, price.guess ? UNTRIED_GAIN * known : rate);
            price.backlog = backlog(p, price.rate);
            price.load = 0;
        }
        StreamScheduler.Iter it = judged.reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) {
            Pipe p = boundPipe(st);
            if (p != null) p.mp().sched.load += expectedBytes(st);
        }
    }

    private final StreamScheduler.Iter judged = new StreamScheduler.Iter();

    /** An affinity direction sent n bytes of new data on p. */
    void bindOnSend(Pipe p, Stream st, long n) {
        if (boundPipe(st) != p) bind(st, p);
        Slot price = p.mp().sched;
        price.load -= Math.min(price.load, n);
    }

    /** Binds st to p, and counts there what it has to send. */
    private void bind(Stream st, Pipe p) {
        long e = expectedBytes(st);
        Pipe old = boundPipe(st);
        if (old != null) old.mp().sched.load -= Math.min(old.mp().sched.load, e);
        p.mp().sched.load += e;
        StreamSlot slot = st.snd.mp().sched;
        slot.bindPipe = p.id;
        slot.bindSet = true;
        hasUsedBindings = true;
        rebindCredit(st);
    }

    /**
     * Judges every affinity binding again, at most once every JUDGE_EVERY: what pipes show, what waits for them and what
     * directions have to send all change. The new data of a direction that moves goes to the other pipe at once.
     */
    void refreshBindings(Tiers.Gate g) {
        if (g == null || pipes.all().size() < 2) {
            bindingDeadline = Time.NEVER;
            return;
        }
        if (port.now() < judgeAt) return;
        judgeAt = Time.add(port.now(), JUDGE_EVERY);
        bindingDeadline = Time.NEVER;
        pricePipes(g, true);
        StreamScheduler.Iter it = judged.reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) judge(g, st);
        port.eachAwaitingAck(st -> judge(g, st));
        priced = false;
    }

    private void judge(Tiers.Gate g, Stream st) {
        Pipe p = boundPipe(st);
        if (p == null || policyOf(st) != CoreConfig.Policy.AFFINITY) return;
        Pipe q = betterPipe(g, st, p);
        if (q == p) {
            if (st.unsent() != 0 && !p.out().snd.samples().isEmpty()) reconsiderBinding(g, st, p);
            return;
        }
        bind(st, q);
        port.moved(st);
    }

    boolean canJudgeBindings(long now) { return hasUsedBindings && now >= judgeAt && pipes.all().size() >= 2; }

    /** When the bindings are judged next without another delivery, never before a judgement is allowed. */
    long bindingDeadline() { return Math.max(judgeAt, bindingDeadline); }

    /** The next cost comparison that can move this direction even in the absence of another delivery. */
    private void reconsiderBinding(Tiers.Gate gate, Stream st, Pipe p) {
        double load = otherLoad(p, st) + expectedBytes(st);
        int tier = passingTier(gate, st);
        for (Pipe q : tier < 0 ? gate.pipes : gate.tierPipes(tier)) {
            if (q == p) continue;
            double rate = p.mp().sched.rate, fast = q.mp().sched.rate;
            double otherDemand = otherLoad(q, st) + expectedBytes(st);
            double margin = (metrics.owd(q) - metrics.owd(p) + (double) p.mp().rtt().smoothed()) / 1e9;
            double trial = q.mp().sched.guess
                    ? Math.nextDown(trialCost(p, q)) - metrics.owd(p) / 1e9 : 0;
            double queue = load + metrics.queued(p);
            double flight = load + (p.out().snd.so() - p.out().snd.cum());
            double trip = p.mp().rtt().min() / 1e9;
            long byQueue = Math.max(laterThanBacklog(p, rate, queue, q, fast, otherDemand, margin),
                    laterAt(p, rate, queue, q, fast, 0, trial));
            long byFlight = Math.max(laterThanBacklog(p, rate, flight, q, fast, otherDemand, margin + trip),
                    laterAt(p, rate, flight, q, fast, 0, trial + trip));
            long crossing = Math.min(byQueue, byFlight);
            if (crossing > port.now()) bindingDeadline = Math.min(bindingDeadline, crossing);
        }
    }

    /**
     * The pipe a direction bound to p should be bound to, p if it may stay. The receiver holds what arrives on the new
     * pipe until p has delivered the rest, so the gain must exceed a round trip of p, unless p is not usable or the
     * direction moves to a more-preferred tier.
     */
    private Pipe betterPipe(Tiers.Gate g, Stream st, Pipe p) {
        Pipe q = bindingChoice(g, st);
        if (q == p || !port.gateUsable(g, p) || g.tierOf(q) < g.tierOf(p)) return q;
        double stay = bindingCost(p, st);
        long srtt = p.mp().rtt().smoothed();
        if (bindingCost(q, st) + srtt / 1e9 >= stay) return p;
        return q.mp().sched.guess && stay < trialCost(p, q) ? p : q;
    }

    private static double trialCost(Pipe p, Pipe q) {
        return TRY_ROUNDS * (p.mp().rtt().smoothed() + (double) q.mp().rtt().smoothed()) / 1e9;
    }

    boolean customOk(Decision d, Stream st) {
        PathStreamState m = d == probeDecision ? st.snd.mps() : st.snd.mp();
        if (m == null) return false;
        if (m.sched.pickSet && m.sched.pickGen == pickGen) {
            if (m.sched.pickWait) {
                if (m.sched.pickEpoch == inputEpoch) return false;
            } else {
                return m.sched.pickPipe == d.p.id && pipeTakesAny(d.p);
            }
        }
        if (!m.sched.pickAsked || m.sched.pickGen != pickGen) {
            if (d == probeDecision) return false;
            m.sched.clearPick();
            m.sched.pickAsked = true;
            m.sched.pickGen = pickGen;
            m.sched.pickAskedAt = port.now();
            if (!pickTimer || Time.add(port.now(), PICK_WAIT) < pickDeadline) {
                pickTimer = true;
                pickDeadline = Time.add(port.now(), PICK_WAIT);
            }
            if (!m.sched.pickQueued) {
                m.sched.pickQueued = true;
                if (pickQ == null) pickQ = new ArrayList<>();
                pickQ.add(st);
            }
            pickWanted = true;
            return false;
        }
        if (Time.sub(port.now(), m.sched.pickAskedAt) < PICK_WAIT) return false;
        if (d != probeDecision) stats.schedulerFallback();
        return d.usable && affinityTarget(d, st) == d.p;
    }

    boolean pipeTakesAny(Pipe p) {
        return p.mp().health.out() == Attach.OUT_ACTIVE && p.out() != null && !p.out().failed();
    }

    void customUsed(Stream st, long n) {
        PathStreamState m = st.snd.mps();
        if (m == null || !m.sched.pickSet || m.sched.pickWait || m.sched.pickLeft == 0) return;
        if (n >= m.sched.pickLeft) m.sched.clearPick();
        else m.sched.pickLeft -= n;
    }

    void pickInput() {
        inputEpoch++;
    }

    void pickChanged() {
        pickGen++;
    }

    /** The session's policy changed: the previous policy's state is discarded. */
    void policyChanged() {
        for (Pipe q : pipes.all()) if (q.mp() != null) q.mp().sched.rrCur = 0;
        turnPipe = -1;
        turnFill = 0;
        for (Stream st : streams.live()) {
            if (ownPolicy(st) == null && st.snd.mps() != null) {
                st.snd.mps().sched.clearBinding();
                st.snd.mps().sched.clearPick();
            }
            rebindCredit(st);
        }
    }

    boolean redundant(Stream st) {
        if (policyOf(st) == CoreConfig.Policy.SESSION_AFFINITY) return false;
        int r = st.snd.mps() == null ? 0 : st.snd.mps().sched.redundant;
        if (r != 0) return r > 0;
        return cfg.redundancy() && st.urgency <= 2;
    }

    boolean idleCopied(Stream st) {
        if (policyOf(st) == CoreConfig.Policy.SESSION_AFFINITY) return false;
        int r = st.snd.mps() == null ? 0 : st.snd.mps().sched.redundant;
        if (r != 0) return r > 0;
        return cfg.redundancy();
    }

    /** A stream direction waiting for a custom decision. */
    public record PickFrame(long stream, long len, long eligibleTier, boolean hasTier, long lastPipe, boolean hasLastPipe,
                            int urgency) {}

    /** The value-only view of a pipe for a custom policy. */
    public record PickPipe(long pipe, PipeInfo.Out state, long srtt, long rttvar, long rate, long unsent, long inFlight,
                           long priority, long weight, boolean writable, boolean standby, boolean saturated,
                           boolean probation, boolean eligible, boolean shaped, double shapingWeight) {}

    /** One answer: a pipe index of the view and the bytes it covers (0: until invalidated), or wait. */
    public record PickAnswer(int index, long bytes, boolean waitAnswer) {}

    /** One call of the custom policy. */
    public static final class PickRequest {
        private long gen;
        public final ArrayList<PickFrame> frames = new ArrayList<>();
        public final ArrayList<PickPipe> pipes = new ArrayList<>();
        final ArrayList<Stream> keys = new ArrayList<>();

        /** The core stream of a request, for driver callback dispatch only. */
        public Stream stream(int index) { return keys.get(index); }

        /** Releases the snapshot references after its answers were applied. */
        public void clear() { frames.clear(); pipes.clear(); keys.clear(); }
    }

    boolean wantsPick() {
        return pickWanted && pickQ != null && !pickQ.isEmpty();
    }

    boolean takePick(PickRequest req) {
        req.frames.clear();
        req.pipes.clear();
        req.keys.clear();
        pickWanted = false;
        req.gen = pickGen;
        if (pickQ == null) return false;
        Tiers.Gate g = port.buildGate();
        for (Pipe p : pipes.all()) {
            if (p.mp() == null || p.out() == null || p.mp().handshaking() || !p.mp().liveOut()) continue;
            Attach a = p.mp();
            boolean eligible = false, sat = false;
            if (g != null) {
                eligible = port.admits(g, p);
                int ti = g.tierOf(p);
                if (ti >= 0 && ti <= g.last()) sat = g.tiers.get(ti).sat();
            }
            long inFlight = p.out().snd.so() - Math.min(p.out().snd.so(), p.out().snd.cum());
            req.pipes.add(new PickPipe(p.id, Attach.OUT_STATES[a.health.out()], a.rtt().smoothed(), a.rtt().rttvar(), (long) metrics.rateOf(p),
                    0, inFlight, a.effPrio(), a.tier.weight(), metrics.open(p), a.effStandby(), sat, a.prob.probOn(), eligible,
                    p.shape() != null && p.shape().active(), p.shape() != null && p.shape().active() ? p.shape().weight() : 0));
        }
        for (Stream st : pickQ) {
            PathStreamState m = st.snd.mps();
            m.sched.pickQueued = false;
            if (st.discarded) continue;
            // A question nothing waits for any more (the fallback carried the data) is withdrawn, as is one about
            // a direction that cannot be named: its next data asks the policy again rather than staying a miss. The
            // policy names a direction by its identifier, so one not opened yet is pinned now, as its next chunk
            // would be.
            if (!st.sendable() || !streams.pinId(st)) {
                m.sched.clearPick();
                continue;
            }
            req.frames.add(new PickFrame(st.id, metrics.readyBytes(st), g != null ? Seq.first(g.tiers).prio() : 0, g != null,
                    m.sched.bindPipe, m.sched.bindSet, st.urgency));
            req.keys.add(st);
        }
        pickQ.clear();
        return !req.frames.isEmpty();
    }

    /** Applies the answers when their generation is still current; an invalid answer is a miss. */
    void answerPick(PickRequest req, List<PickAnswer> answers, boolean failed) {
        for (int i = 0; i < req.keys.size(); i++) {
            Stream st = req.keys.get(i);
            if (st.discarded || st.snd.mps() == null) continue;
            PathStreamState m = st.snd.mps();
            m.sched.clearPick();
            m.sched.pickAsked = true;
            if (failed || req.gen != pickGen || i >= answers.size()) {
                stats.schedulerFallback();
                m.sched.pickGen = pickGen;
                continue;
            }
            PickAnswer a = answers.get(i);
            if (a.waitAnswer()) {
                // A Wait names no pipe: scheduler_answers counts only the answers that do.
                m.sched.pickSet = true;
                m.sched.pickWait = true;
                m.sched.pickGen = req.gen;
                m.sched.pickEpoch = inputEpoch;
            } else if (a.index() < 0 || a.index() >= req.pipes.size()) {
                stats.schedulerFallback();
                m.sched.pickGen = pickGen;
            } else {
                stats.schedulerAnswer();
                m.sched.pickSet = true;
                m.sched.pickPipe = req.pipes.get(a.index()).pipe();
                m.sched.pickLeft = a.bytes();
                m.sched.pickGen = req.gen;
            }
        }
        pipes.wakeWriters();
    }

    /** The decision reused at every write opportunity. */
    Decision decision() {
        return dec;
    }

    long pickDeadline() { return pickTimer ? pickDeadline : Time.NEVER; }

    void expirePick(long now) {
        if (pickTimer && now >= pickDeadline) {
            pickTimer = false;
            pipes.wakeWriters();
        }
    }

    /** The scheduler's per-attachment state. */
    static final class Slot {
        private double rrCur;
        private boolean placedSet;
        private long placedFrom;
        /** The price of the pipe for bindings: what is bound to it, its rate and its backlog. */
        private long load;
        private double rate, backlog;
        /** The rate is a guess for a pipe that never showed one. */
        private boolean guess;

        Slot() {
        }

        double rrCur() {
            return rrCur;
        }

        boolean placedSet() {
            return placedSet;
        }

        long placedFrom() {
            return placedFrom;
        }
    }
    /** A stream direction's own policy, or null for the session's. */
    private static CoreConfig.Policy ownPolicy(Stream st) {
        return st.snd.mps() == null ? null : st.snd.mps().sched.policy;
    }

    /** Sets a stream direction's own policy (null: the session's); the previous policy's state is discarded. */
    static void streamPolicy(Stream st, CoreConfig.Policy p) {
        StreamSlot m = st.snd.mp().sched;
        m.policy = p;
        m.clearBinding();
        m.clearPick();
        m.rrPipes.clear();
        m.rrVals.clear();
        m.turnPipe = -1;
        m.turnFill = 0;
    }

    /** Overrides the session's redundancy for a stream direction: 1 on, -1 off, 0 the default. */
    static void streamRedundant(Stream st, int r) {
        st.snd.mp().sched.redundant = r;
    }


    /** A stream's scheduling state in the path layer: its own policy, affinity binding, round-robin credit and custom-pick answer. */
    static final class StreamSlot {
        /** The pipe the direction is bound to under affinity, or -1. */
        long bound() {
            return bindSet ? bindPipe : -1;
        }

        private CoreConfig.Policy policy;
        private int redundant;
        private long bindPipe;
        private boolean bindSet;
        private final ArrayList<long[]> rrPipes = new ArrayList<>(0);
        private final ArrayList<double[]> rrVals = new ArrayList<>(0);
        private long pickPipe;
        private long pickLeft;
        private long pickGen;
        private long pickEpoch;
        private long pickAskedAt;
        private boolean pickSet;
        private boolean pickWait;
        private boolean pickAsked;
        private boolean pickQueued;

        StreamSlot() {
        }

        CoreConfig.Policy policy() {
            return policy;
        }

        int redundant() {
            return redundant;
        }

        long bindPipe() {
            return bindPipe;
        }

        boolean bindSet() {
            return bindSet;
        }

        ArrayList<long[]> rrPipes() {
            return rrPipes;
        }

        ArrayList<double[]> rrVals() {
            return rrVals;
        }

        long pickPipe() {
            return pickPipe;
        }

        long pickLeft() {
            return pickLeft;
        }

        long pickGen() {
            return pickGen;
        }

        long pickEpoch() {
            return pickEpoch;
        }

        long pickAskedAt() {
            return pickAskedAt;
        }

        boolean pickSet() {
            return pickSet;
        }

        boolean pickWait() {
            return pickWait;
        }

        boolean pickAsked() {
            return pickAsked;
        }

        boolean pickQueued() {
            return pickQueued;
        }

        void clearBinding() {
            bindSet = false;
            bindPipe = 0;
        }

        void clearPick() {
            pickSet = pickWait = pickAsked = false;
            pickPipe = pickLeft = pickGen = pickEpoch = pickAskedAt = 0;
        }

        double rr(long pipe) {
            for (int i = 0; i < rrPipes.size(); i++) if (rrPipes.get(i)[0] == pipe) return rrVals.get(i)[0];
            return 0;
        }

        void rrAdd(long pipe, double dv) {
            for (int i = 0; i < rrPipes.size(); i++) {
                if (rrPipes.get(i)[0] == pipe) {
                    rrVals.get(i)[0] += dv;
                    return;
                }
            }
            rrPipes.add(new long[] {pipe});
            rrVals.add(new double[] {dv});
        }

        /** The round-robin turn this direction's own policy is filling: its pipe (-1: none) and the bytes given. */
        private long turnPipe = -1, turnFill;

        void rrZero(long pipe) {
            for (int i = 0; i < rrPipes.size(); i++) if (rrPipes.get(i)[0] == pipe) rrVals.get(i)[0] = 0;
        }
    }
}
