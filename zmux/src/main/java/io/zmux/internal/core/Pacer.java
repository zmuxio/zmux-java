package io.zmux.internal.core;

import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;

/**
 * Pacing of the outbound pipes of a session with acknowledgement:
 * one {@link Limiter} per pipe whose carrier is not queue-bound. Owned by the session's loop;
 * wake-ups go through {@link Port}.
 */
final class Pacer {
    /** What Pacer asks of the session. */
    interface Port {
        /** Every outbound pipe may write again. */
        void wakeAllWriters();

        /** The pipe may write again. */
        void wakePipe(Pipe p);
    }

    private final Port port;
    private final TimerHeap releases = new TimerHeap();
    private final Limiter.Params params;

    /** Pipe acknowledgement: the limiter runs only with it; the bound of backlog-bound carriers always. */
    private final boolean acked;

    Pacer(CoreConfig cfg, long peerThreshold, long peerDelay, Port port, boolean acked) {
        this.port = port;
        this.acked = acked;
        this.params = new Limiter.Params(cfg.latencyBudget(), peerThreshold, peerDelay, cfg.spreadChunk());
    }

    /** Whether the pipe's limiter, or the bound of a backlog-bound carrier, currently holds stream data back. */
    static boolean held(Pipe p) {
        return p.out() != null && (p.out().pace.gated || (p.out().pace.lim != null && p.out().pace.lim.held()));
    }

    /** Whether the limiter paces p: its carrier has neither a low-water mark nor a reported backlog. */
    static boolean paced(Pipe p) {
        return p.out() != null && !Seq.first(p.out().lanes).st.info().lowWater() && !p.out().pace.backlog;
    }

    /**
     * A carrier that reports its unsent bytes but has no low-water mark: the core applies its own backlog bound.
     */
    static boolean backlogBound(Pipe p) {
        return p.out() != null && p.out().pace.backlog && !Seq.first(p.out().lanes).st.info().lowWater();
    }

    /**
     * The low-water mark p's carrier should use now: max(floor, R_p x RTT_min_p / 8), the floor 32 KiB per pipe of a
     * multipath session and 128 KiB on a single pipe; the floor before a measured rate or a minimum RTT.
     */
    static long lowWaterMark(Pipe p) {
        long floor = p.mp() != null ? 32 << 10 : 128 << 10;
        RateEstimator re = p.out().snd.re();
        long min = p.out().snd.rtt().min();
        if (!re.measured() || min <= 0) return floor;
        return Math.max(floor, (long) (re.value() * min / 1e9 / 8));
    }

    /** The bytes p's carrier holds: its lanes' unsent counts plus the write calls in progress. */
    private static long carrierHeld(Pipe.OutDir d) {
        long q = 0;
        for (Pipe.OutLane ol : d.lanes) q = Time.add(q, ol.tx.queued());
        return q;
    }

    /**
     * The room of a backlog-bound carrier: the mark less what it holds (a stale count never lets it take more, as
     * the write call in progress counts too). With no room the pipe is gated until a re-check when about half the
     * mark should have drained at R_p (1 to 20 ms); a lower count lifts it at once (backlogReported).
     */
    private long gateRoom(Pipe p, long now) {
        Slot s = p.out().pace;
        long mark = lowWaterMark(p);
        long q = carrierHeld(p.out());
        if (q < mark) {
            if (s.gated) {
                s.gated = false;
                if (s.gate != null) releases.remove(s.gate);
            }
            return Math.min(mark - q, 1L << 40);
        }
        double r = p.out().snd.re().value();
        // The release threshold is rounded down to a whole byte.
        long releaseThreshold = mark / 2;
        long wait = r > 0 ? (long) ((q - releaseThreshold) / r * 1e9) : 20 * Time.MILLISECOND;
        wait = Num.clamp(wait, Time.MILLISECOND, 20 * Time.MILLISECOND);
        s.gated = true;
        if (s.gate == null) s.gate = new Gate(p);
        releases.schedule(s.gate, now + wait);
        return 0;
    }

    /** The adapter reported p's backlog (lane 0, or another lane): the first count declares the capability. */
    void backlogReported(Pipe p, long now) {
        if (p.out() == null) return;
        Slot s = p.out().pace;
        s.backlog = true;
        if (s.gated && gateRoom(p, now) > 0) {
            port.wakePipe(p);
            port.wakeAllWriters();
        }
    }

    /** Bytes in flight as the limiter counts them. */
    private static long inFlight(Pipe p) {
        AckEngine.Send ps = p.out().snd;
        long raw = ps.elicitEnd() - Math.min(ps.elicitEnd(), ps.cum());
        long held = heldBytes(p);
        Limiter lim = p.out().pace.lim;
        return lim != null ? raw - Math.min(raw, lim.leftOut(held)) : raw;
    }

    /** Bytes acknowledged on their own lanes beyond the cumulative point. */
    private static long heldBytes(Pipe p) {
        Pipe.OutDir d = p.out();
        if (d.lanes.size() < 2) return 0;
        long unacked = 0;
        for (Pipe.OutLane l : d.lanes) {
            for (int i = 0; i < l.segs.size(); i++) {
                long a = l.segs.a(i), b = l.segs.b(i);
                unacked += b - Num.clamp(l.ack.acked(), a, b);
            }
        }
        long beyond = d.snd.so() - Math.min(d.snd.so(), d.snd.cum());
        return beyond - Math.min(beyond, unacked);
    }

    private static long srttOf(Pipe p) {
        // An attached pipe's estimator starts at its initial estimate; a bootstrap pipe's has none before a sample.
        RttEstimator rtt = p.out().snd.rtt();
        return rtt.has() || p.mp() != null ? rtt.smoothed() : RttEstimator.INITIAL;
    }

    /** p's limiter, created when p is paced; none without pipe acknowledgement, whose sessions have no limiter. */
    private Limiter limiterOf(Pipe p, long now) {
        if (!acked || !paced(p)) {
            p.out().pace.cancel();
            p.out().pace.lim = null;
            return null;
        }
        if (p.out().pace.lim == null) p.out().pace.lim = new Limiter(now);
        return p.out().pace.lim;
    }

    /** An adapter with its own queue bound can gather several turns.
     * Split the mark between one batch admitted across the slots and one pending turn. */
    long turnRoom(Pipe p, long now) {
        if (p.out().pace.backlog && Seq.first(p.out().lanes).st.info().lowWater()) return lowWaterMark(p) / 2;
        return room(p, now);
    }

    /** Stream data p may take now; -1 when p is neither paced nor backlog-bound. */
    long room(Pipe p, long now) {
        Limiter l = limiterOf(p, now);
        if (l == null) return backlogBound(p) ? gateRoom(p, now) : -1;
        long r = l.room(now, inFlight(p), p.out().snd.re().value(), srttOf(p), params);
        return Math.min(r, 1L << 40);
    }

    /** An acknowledgement advanced p's cumulative point. */
    void onAck(Pipe p, long rtt, boolean hasRtt, long rttSentAt, long fwd, boolean hasFwd, double rate, boolean roundEnd, long now) {
        Limiter l = limiterOf(p, now);
        if (l == null) return;
        AckEngine.Send ps = p.out().snd;
        long held = heldBytes(p);
        l.heldMin.update(now, (double) held, l.baseOr(srttOf(p)));
        var ev = new Limiter.Ack(rtt, hasRtt, rttSentAt, fwd, hasFwd, rate, roundEnd, ps.cum(), Math.max(ps.elicitEnd(), ps.cum()), l.leftOut(held));
        boolean was = l.held();
        l.onAck(now, ev, ps.re(), srttOf(p), params);
        schedule(p, l);
        if (was && !l.held()) port.wakeAllWriters();
    }

    /** p sends again after a time d with nothing in flight. */
    static void idle(Pipe p, long now, long d) {
        Limiter l = p.out().pace.lim;
        if (l != null) l.idle(now, d);
    }

    /** A batch of bytes positions went out on p. */
    void onSent(Pipe p, long bytes, long paced, long now) {
        Limiter l = p.out().pace.lim;
        if (l == null) return;
        long srtt = srttOf(p);
        double rate = p.out().snd.re().value();
        l.settle(now, bytes, paced, rate, srtt, params);
        l.refresh(now, inFlight(p), rate, srtt, params);
        schedule(p, l);
    }

    /** A QX_PING measured rtt before the bootstrap pipe has an acknowledgement sample. */
    void onPing(Pipe p, long rtt, long now) {
        if (p == null || p.out() == null || p.mp() != null || p.out().snd.rtt().has()) return;
        Limiter l = limiterOf(p, now);
        if (l != null) l.pingSample(now, rtt, p.out().snd.re(), srttOf(p), params);
    }

    /** The earliest moment a held pipe may send again; dataPending is whether any stream data waits. */
    long deadline(boolean dataPending) {
        return dataPending ? releases.earliest() : Time.NEVER;
    }

    /** Releases the pipes whose hold ends at t. */
    void onTimeout(long t) {
        releases.fireDue(t);
    }

    private void schedule(Pipe p, Limiter l) {
        Slot slot = p.out().pace;
        long at = p.out().failed() ? Time.NEVER : l.release();
        if (slot.release == null) {
            if (at == Time.NEVER) return;
            slot.release = new Release(p);
        }
        if (slot.release.deadline() != at) releases.schedule(slot.release, at);
    }

    void closeTimers() { releases.clear(); }

    private final class Release extends TimerHeap.Timer {
        private final Pipe pipe;

        Release(Pipe pipe) { this.pipe = pipe; }

        @Override public void fire(long now) {
            Limiter l = pipe.out().pace.lim;
            l.refresh(now, inFlight(pipe), pipe.out().snd.re().value(), srttOf(pipe), params);
            schedule(pipe, l);
            if (!l.held()) {
                port.wakePipe(pipe);
                port.wakeAllWriters();
            }
        }

        void cancel() { releases.remove(this); }
    }

    /** The re-check of a gated backlog-bound carrier: the woken writer reads its count again. */
    private final class Gate extends TimerHeap.Timer {
        private final Pipe pipe;

        Gate(Pipe pipe) { this.pipe = pipe; }

        @Override public void fire(long now) {
            if (pipe.out() == null || pipe.out().failed()) return;
            pipe.out().pace.gated = false;
            port.wakePipe(pipe);
            port.wakeAllWriters();
        }
    }

    /** The pacing limiter of an outbound pipe; null while none applies. */
    static final class Slot {
        private Limiter lim;
        private Release release;
        /** The carrier reported a backlog (sticky). */
        private boolean backlog;
        /** A backlog-bound carrier holds a mark's worth unsent; gate is its re-check. */
        private boolean gated;
        private Gate gate;

        Slot() {
        }

        Limiter lim() {
            return lim;
        }

        void cancel() {
            if (release == null) return;
            release.cancel();
            release = null;
        }

        boolean gated() {
            return gated;
        }
    }
}
