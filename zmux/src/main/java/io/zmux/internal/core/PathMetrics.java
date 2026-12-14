package io.zmux.internal.core;

import io.zmux.internal.util.Seq;


/**
 * Stateless estimates over the pipes of a multipath session that several path components share: one-way delay, PTO,
 * carrier openness, rates and ready bytes.
 */
final class PathMetrics {
    static final long NOTSENT_LOWAT = 32 << 10;

    private final PipeTable pipes;
    private final AckEngine ack;
    private final Features feat;
    private final long chunk;
    private Pipe openAs;
    private Pipe unpaced;
    /** Scripted measurements may be supplied by a deterministic test runner. */
    private java.util.function.LongFunction<Measurement> measured;
    record Measurement(long srtt, long variation, long eta, long deviation) {}

    void measurements(java.util.function.LongFunction<Measurement> source) { measured = source; }

    Measurement measured(Pipe p) { return measured == null ? null : measured.apply(p.id); }

    long srtt(Pipe p) {
        Measurement m = measured(p);
        return m == null ? p.mp().rtt().smoothed() : m.srtt();
    }

    long variation(Pipe p) {
        Measurement m = measured(p);
        return m == null ? p.mp().rtt().rttvar() : m.variation();
    }

    long deviation(Pipe p) {
        Measurement m = measured(p);
        return m == null ? p.mp().rtt().rttvar() : m.deviation();
    }

    PathMetrics(PipeTable pipes, AckEngine ack, Features feat, long chunk) {
        this.chunk = chunk;
        this.pipes = pipes;
        this.ack = ack;
        this.feat = feat;
    }

    /** OWD_p. */
    long owd(Pipe p) {
        Attach a = p.mp();
        if (!a.rtt().has()) return a.rtt().smoothed() / 2;
        long m = a.rtt().min();
        for (Pipe q : pipes.all()) {
            if (q.liveOut() && q.mp().rtt().has() && q.mp().rtt().min() < m) m = q.mp().rtt().min();
        }
        return a.rtt().min() - m / 2;
    }

    /** Whether an outbound pipe is usable for data; probOk lets pipes in probation or revalidation count. */
    boolean pipeUsable(Pipe p, boolean probOk) {
        Attach a = p.mp();
        if (a == null || p.out() == null || p.out().failed() || a.health.out() != Attach.OUT_ACTIVE || a.health.retired()) return false;
        return (a.topologyExcluded() & Action.DIR_OUT) == 0 && !a.ret.penalized() && (probOk || (!a.prob.probOn() && !a.prob.reval()));
    }

    /** PTO_p (RFC 9002 6.2.1 with the peer's max_ack_delay). */
    long pto(Pipe p) {
        long d = Time.add(srtt(p), Math.max(Time.mul(variation(p), 4), Time.MILLISECOND));
        return Time.add(d, ack != null ? ack.peerDelay() : 25 * Time.MILLISECOND);
    }

    /** Live, non-held directions for session suspension and recovery. */
    int servingDirections() {
        int directions = 0;
        for (Pipe p : pipes.all()) {
            if (p.servingOut()) directions |= Action.DIR_OUT;
            if (p.servingIn()) directions |= Action.DIR_IN;
            if (directions == Action.DIR_BIDI) break;
        }
        return directions;
    }

    double rateOf(Pipe p) {
        return p.out().snd.re().value();
    }

    /**
     * Q_p: over p's outbound lanes, the bytes of the batch whose write call is
     * in progress plus the carrier's unsent bytes where the adapter reports them. Bytes are
     * assigned to a pipe only when written, so nothing waits ahead of the carrier.
     */
    long queueBytes(Pipe p) {
        return p.out() == null ? 0 : p.out().queuedBytes();
    }

    /** Each lane's log is ordered by handoff. ACKs on another lane or
     * successful copies on another pipe do not retire its ranges. */
    long outstandingAge(Pipe p, long now) {
        long age = 0;
        for (Pipe.OutLane lane : p.out().lanes) {
            for (Retained range : lane.log) {
                if (range.end <= lane.ack.acked() || !p.mp().sampleOk(range.sent)
                        || range.d.kind() != FrameDesc.Kind.STREAM || range.d.n() == 0) continue;
                age = Math.max(age, Time.sub(now, range.sent));
                break;
            }
        }
        return age;
    }

    /** Residual delay in seconds, excluding the queue already visible to placement. */
    double residual(Pipe p, double visible, long now) {
        long allowance = ack == null ? 25 * Time.MILLISECOND : ack.peerDelay();
        long elapsed = Time.sub(outstandingAge(p, now), allowance);
        long excess = Math.max(srtt(p), elapsed) - p.mp().minRtt();
        return Math.max(0, excess / 1e9 - visible);
    }

    /** Q_p of the arrival estimate, at least the low-water mark while the carrier refuses bytes. */
    double queued(Pipe p) {
        double q = queueBytes(p);
        // Pacing is local, and a write in progress is already in queueBytes.
        if (p.out() != null && openAs != p && Seq.first(p.out().lanes).tx.refused()) {
            q = Math.max(q, NOTSENT_LOWAT);
        }
        return q;
    }

    /** Whether a pipe's carrier takes bytes now (its lane 0). */
    boolean open(Pipe p) {
        if (p.out() == null || p.out().failed()) return false;
        return unpaced == p || laneOpen(p, Seq.first(p.out().lanes));
    }

    /** Rate observation assumes room on this pipe only, preserving every carrier's actual queue. */
    void unpaced(Pipe p) { unpaced = p; }

    /** An accepting lane whose current write owns its next write opportunity. */
    boolean writingOnAcceptingLane(Pipe p) {
        if (p.out() == null || p.out().failed() || Pacer.held(p)) return false;
        var tx = Seq.first(p.out().lanes).tx;
        return tx.writing() && !tx.notWritable();
    }

    /**
     * Whether lane ol of p takes bytes now: its carrier accepts them and the limiter does not hold p. While the write
     * stall check evaluates p (openAs), its carrier counts as accepting them.
     */
    boolean laneOpen(Pipe p, Pipe.OutLane ol) {
        if (Pacer.held(p)) return false;
        if (openAs == p) return true;
        return !ol.tx.notWritable() && !ol.tx.writing();
    }

    /** The pipe evaluated as if its carrier took bytes, or null; set by the write stall check only. */
    void openAs(Pipe p) {
        openAs = p;
    }

    long demand(Stream st) {
        Refill refill = st.snd.refill;
        if (refill == null || !refill.measured() || st.unsent() == 0 || st.snd.finWritten()
                || st.snd.cancelled() || st.snd.errState() != null) return st.demand();
        double horizon = 0;
        for (Pipe pipe : pipes.all()) {
            if (!pipeUsable(pipe, false) || !pipe.servingOut() || Pacer.held(pipe)) continue;
            double rate = rateOf(pipe);
            if (rate > 0) horizon = Math.max(horizon, owd(pipe) + chunk * 1e9 / rate);
        }
        return st.unsent() + Math.max(st.snd.waitingBytes(), refill.prediction(horizon));
    }

    /** A stream direction's data ready within its own credit and not yet committed (the preamble counts). */
    long readyBytes(Stream st) {
        StreamSend.SendPart sp = st.snd;
        long off = Math.max(sp.sent(), sp.queueBase());
        long n = demand(st);
        if (n == 0) return 0;
        if (st.idSet) n = Math.min(n, sp.maxData() - Math.min(sp.maxData(), off));
        else if (feat.preamble()) n += st.preSize();
        return n;
    }
}
