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
    long pto(Pipe p) { return pto(srtt(p), variation(p)); }

    /** The PTO before the first RTT sample. */
    long initialPto() { return pto(RttEstimator.INITIAL, RttEstimator.INITIAL / 2); }

    private long pto(long smoothed, long variation) {
        long d = Time.add(smoothed, Math.max(Time.mul(variation, 4), Time.MILLISECOND));
        return Time.add(d, ack != null ? ack.peerDelay() : 25 * Time.MILLISECOND);
    }

    /**
     * The bytes whose arrival lets the peer advance p's cumulative point: the rest of the oldest unacknowledged batch up
     * to the end of its first ack-eliciting record.
     */
    static long nextAckBytes(Pipe p) {
        AckEngine.Send ps = p.out().snd;
        if (ps.samples().isEmpty() || ps.elicitEnd() <= ps.cum()) return 0;
        Pipe.Sample x = Seq.first(ps.samples());
        long end = ps.firstDeliveryEnd(x.end());
        return Math.max(0, end - Math.max(ps.cum(), x.end() - x.lead()));
    }

    /**
     * How long n bytes may take on p. For many more than its pace comes from, the initial estimate still holds,
     * whatever small frames measured.
     */
    long transmit(Pipe p, long n) {
        return p.mp().service.transmit(n, Math.max(Time.sub(initialPto(), pto(p)), 0));
    }

    /** The longest healthy ack stall of p. */
    long stallCost(Pipe p) { return Time.add(pto(p), transmit(p, nextAckBytes(p))); }

    /** The time p has shown to need for the bytes of its next acknowledgement. */
    static long provenTransmit(Pipe p) { return p.mp().service.proven(nextAckBytes(p)); }

    /** The stall cost with only what p has shown: the measure for comparing pipes. */
    long provenCost(Pipe p) { return Time.add(pto(p), provenTransmit(p)); }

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
        if (p.out() != null && openAs != p && !Lanes.anyStreamLane(p, tx -> !tx.refused())) {
            q = Math.max(q, NOTSENT_LOWAT);
        }
        return q;
    }

    /** Whether any stream lane can start a write. */
    static boolean streamOpen(Pipe p) {
        return p.out() != null && !p.out().failed() && !Pacer.held(p)
                && Lanes.anyStreamLane(p, Transmitter.LaneTx::open);
    }

    boolean open(Pipe p) {
        if (unpaced == p || openAs == p) return laneZeroOpen(p);
        return streamOpen(p);
    }

    boolean laneZeroOpen(Pipe p) {
        return p.out() != null && laneOpen(p, Seq.first(p.out().lanes));
    }

    /** Rate observation assumes room on this pipe only, preserving every carrier's actual queue. */
    void unpaced(Pipe p) { unpaced = p; }

    /** Lane zero is accepting bytes and already writing. */
    boolean writingOnLaneZero(Pipe p) {
        if (p.out() == null || p.out().failed() || Pacer.held(p)) return false;
        var tx = Seq.first(p.out().lanes).tx;
        return tx.writing() && !tx.notWritable();
    }

    /**
     * Whether lane ol of p takes bytes now: its carrier accepts them and the limiter does not hold p. While the write
     * stall check evaluates p (openAs), its carrier counts as accepting them.
     */
    boolean laneOpen(Pipe p, Pipe.OutLane ol) {
        if (p.out() == null || p.out().failed()) return false;
        return unpaced == p || (!Pacer.held(p) && (openAs == p || ol.tx.open()));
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
