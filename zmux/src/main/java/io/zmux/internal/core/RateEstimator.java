package io.zmux.internal.core;

/**
 * R_p of one outbound pipe: delivery-rate samples, a
 * windowed maximum over the last 10 round trips within 10 s, and the
 * application-limited rules (the bottleneck observation and the bubble).
 */
final class RateEstimator {
    private static final long[] NO_TIMES = new long[0];
    private static final double[] NO_VALUES = new double[0];
    static final int ROUNDS = CoreConfig.RATE_ROUNDS;
    static final long WINDOW = CoreConfig.RATE_WINDOW;
    static final double INITIAL = 1e6;

    // One maximum per inclusive round, in three parallel arrays. A few hundred bytes of the pipe's own state: the
    // limiter paces by the estimate, so a sample is never refused for want of memory.
    private static final int LENGTH = ROUNDS + 1;
    private PeerQuality history;

    /** Has owner expire the window while no sample arrives. */
    void bind(PeerQuality owner) { history = owner; }

    private void ensureWindow(long now) {
        if (sr.length != 0) return;
        sr = new double[LENGTH];
        sRound = new long[LENGTH];
        sAt = new long[LENGTH];
        if (history != null) history.track(Time.add(now, WINDOW + 1));
    }

    void clearWindow() {
        if (sr.length == 0) return;
        sn = 0;
        sr = NO_VALUES;
        sRound = sAt = NO_TIMES;
    }

    private double r;
    /** R_lo, the limiter's rate bound; 0: none. */
    private double lo;
    private double[] sr = NO_VALUES;
    private long[] sRound = NO_TIMES;
    private long[] sAt = NO_TIMES;
    private int sn;
    private long round;
    long round() { return round; }
    private long roundEnd;
    private long bubble;
    private long blockEpoch;
    long blockEpoch() { return blockEpoch; }
    private boolean blockedNow;
    /** An accepted rate sample exists; distinct from a bottleneck observation. */
    private boolean hasSample;
    boolean hasSample() { return hasSample; }
    /** Placement probing ends only after a bottleneck observation. */
    private boolean measured;
    boolean measured() { return measured; }
    /** When the first bottleneck sample since the window was empty was taken. */
    private long measuredAt;
    long measuredAt() { return measuredAt; }

    /** Whether a bottleneck was observed and a sample is recent: nothing measures an unused pipe again. */
    boolean recent(long now) { return measured && sn > 0 && Time.sub(now, sAt[sn - 1]) < WINDOW; }

    /** R_lo, the limiter's rate bound; 0: none. */
    double bound() { return lo; }

    /** Sets R_lo (written by the pipe's limiter only); 0 removes the bound. */
    void bound(double v) { lo = v; }

    /** The windowed maximum without the bound. */
    double raw() { return r; }

    /** R_p, the initial 1 MB/s before any sample. */
    double value() {
        double v = r <= 0 ? INITIAL : r;
        return lo > 0 && lo < v ? lo : v;
    }

    void blocked() { blockEpoch++; }

    /** Whether the pipe's carrier is not writable now (a sample taken now is a bottleneck sample). */
    void blockedNow(boolean v) { blockedNow = v; }

    /** Opportunistic penalization: R_p halves and its samples are discarded. */
    void penalize() {
        double v = value();
        clearWindow();
        r = v / 2;
        measured = false;
    }

    void appLimited(long so) { bubble = so; }

    /** Whether a bubble is in flight (cum has not passed the recorded position). */
    boolean bubbleInFlight(long cum) { return cum <= bubble; }

    /** Moves the round count with the cumulative point; reports whether a round ended. */
    boolean advance(long cum, long so) {
        if (cum > roundEnd) {
            round++;
            roundEnd = so;
            return true;
        }
        return false;
    }

    /** Whether a range is application-limited unless queue-proven. */
    boolean limited(boolean bubbleFlag, long epoch) {
        return bubbleFlag || (epoch == blockEpoch && !blockedNow);
    }

    /**
     * Feeds one sample; returns its value when it is a bottleneck sample, else 0. A queue-proven
     * sample (proven) is a bottleneck sample whatever the writability and bubbles said.
     */
    double sample(double rate, boolean bubbleFlag, long epoch, boolean proven, long now) {
        expire(now);
        return record(rate, proven || !limited(bubbleFlag, epoch), now);
    }

    double acknowledge(double rate, Pipe.Sample range, boolean proven, RttEstimator rtt,
                       long adjusted, boolean allowedDelay, long now) {
        expire(now);
        boolean bottleneck = proven || !limited(range.bubble(), range.epoch());
        if (!bottleneck && rtt.inflated()) {
            double previous = value();
            double visible = range.unsentAhead() * 1e9 / previous;
            if (range.streamData() && allowedDelay && adjusted - visible - rtt.min() >= 4.0 * rtt.min()) {
                clearWindow();
                measured = false;
                // A range of a few bytes measures its own size, not the pipe: at that rate the limiter would hold
                // the next chunk for seconds. Credit the range with one chunk.
                double credited = Math.max(rate, CoreConfig.DEFAULT_SPREAD_CHUNK * 1e9 / adjusted);
                r = Math.min(previous, credited);
            }
            return 0;
        }
        return record(rate, bottleneck, now);
    }

    private double record(double rate, boolean bottleneck, long now) {
        if (!bottleneck && rate <= value()) return 0;
        ensureWindow(now);
        hasSample = true;
        if (bottleneck) {
            if (!measured || sn == 0) measuredAt = now;
            measured = true;
        }
        // One entry per round trip, its largest sample: R_p is a maximum, so the smaller samples of a round never
        // matter, and the window holds at most ROUNDS + 1 entries without any cap that could shorten it.
        if (sn > 0 && sRound[sn - 1] == round && Time.sub(now, sAt[sn - 1]) <= WINDOW) {
            if (rate > sr[sn - 1]) {
                sr[sn - 1] = rate;
                sAt[sn - 1] = now;
            }
        } else {
            sr[sn] = rate;
            sRound[sn] = round;
            sAt[sn] = now;
            sn++;
        }
        r = sn == 1 ? sr[0] : Math.max(r, sr[sn - 1]);
        return bottleneck ? rate : 0;
    }

    long nextExpiry() {
        return sn == 0 ? Time.NEVER : Time.add(sAt[0], WINDOW + 1);
    }

    void expire(long now) {
        int cut = 0;
        while (cut < sn && !(sRound[cut] + ROUNDS >= round && Time.sub(now, sAt[cut]) <= WINDOW)) cut++;
        if (cut == 0) return;
        System.arraycopy(sr, cut, sr, 0, sn - cut);
        System.arraycopy(sRound, cut, sRound, 0, sn - cut);
        System.arraycopy(sAt, cut, sAt, 0, sn - cut);
        sn -= cut;
        if (sn == 0) clearWindow();
        double m = 0;
        for (int i = 0; i < sn; i++) m = Math.max(m, sr[i]);
        if (m > 0) r = m;
    }
}
