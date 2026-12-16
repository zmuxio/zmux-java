package io.zmux.internal.core;

/**
 * Receive-window auto-tuning: per-scope delivery-rate samples,
 * the RTT they are measured over, and growth of the stream and session windows within the
 * memory allowance, optionally through the application's predicate.
 */
public final class WindowTuner {
    /** What the tuner asks of the session. */
    interface Port {
        long now();
        /** Multipath: RTTs come from the pipes the data arrived on. */
        boolean multipath();

        long inputEpoch();
        long inputClassRtt();

        /** Memory pressure, or a closing session: no growth. */
        boolean pressure();

        boolean closing();
    }

    private final CoreConfig cfg;
    private final ConnFlow conn;
    private final Port port;
    private final Tuner.Span span = this::interval;
    private long carrierMin = -1;
    private final Tuner.MinFilter loopMin = new Tuner.MinFilter();
    private final Tuner.MinFilter independent = new Tuner.MinFilter();
    private long proposalEvidence, scopeEpoch, pressureSequence, revision, askedRevision, inputEpoch;
    private Tuner authority;

    void pathChanged() {
        carrierMin = -1;
        independent.clear();
        loopMin.clear();
        invalidateScopes();
    }

    private void invalidateScopes() {
        scopeEpoch++;
        revision++;
        proposal = 0;
        authority = null;
        if (conn.tuner() != null) conn.tuner().synchronize(scopeEpoch);
    }

    boolean reserve() {
        var account = conn.receiveAccount();
        return account == null || account.reserveReceiveView(Tuner.CHARGE);
    }

    void release(Tuner scope) {
        if (authority == scope) {
            authority = null;
            proposal = 0;
            revision++;
        }
        var account = conn.receiveAccount();
        if (account != null) account.releaseView(Tuner.CHARGE);
    }

    private void synchronize(Tuner scope) {
        long sequence = conn.pressureSequence();
        long membership = port.multipath() ? port.inputEpoch() : 0;
        if (sequence != pressureSequence || membership != inputEpoch) {
            inputEpoch = membership;
            pressureSequence = sequence;
            invalidateScopes();
        }
        if (scope != null) scope.synchronize(scopeEpoch);
    }
    private boolean trial;
    private boolean proposedTrial;
    private long proposal;
    private boolean asking;

    WindowTuner(CoreConfig cfg, ConnFlow conn, Port port) {
        this.cfg = cfg;
        this.conn = conn;
        this.port = port;
        pressureSequence = conn.pressureSequence();
    }

    boolean on() {
        return !cfg.noAutotune();
    }

    /** The bootstrap carrier's minimum RTT; zero is a sample, -1 means it reports none. */
    void carrierMinRtt(long d) {
        carrierMin = d;
    }

    long carrierMinRtt() {
        return carrierMin;
    }

    /** A loop RTT sample (QX_PING, PIPE_ACK). */
    void loopRtt(long rtt, long now) {
        independent.update(rtt, now);
        loopMin.update(rtt, now);
    }

    long reportedMinimum() { return loopMin.has() ? loopMin.value() : -1; }

    private long baseRtt(Tuner t) {
        if (port.multipath()) return t.maxRttSeen();
        if (carrierMin >= 0) return carrierMin;
        return independent.has() ? independent.value() : -1;
    }

    private long interval(Tuner t) {
        return Math.max(Tuner.RATE_FLOOR, baseRtt(t));
    }

    private long grow(Tuner t, long window, long maxWindow, long allowance) {
        synchronize(t);
        t.expire(port.now(), span);
        trial = false;
        long base = baseRtt(t);
        long proposal = t.proposal(window, base);
        if (conn.growthPaused() || port.pressure()) {
            t.invalidate();
            return window;
        }
        if (t.intervals() == 0) return window;
        long span = Math.max(cfg.latencyBudget(), Time.mul(Math.max(0, base), Tuner.K));
        long target = (long) (t.maxRate() * span / 1e9);
        long w = growthStep(Math.max(target, proposal), window);
        if (maxWindow > 0) w = Math.min(w, maxWindow);
        w = Math.min(w, allowance);
        trial = w > Math.max(window, target);
        return Math.max(w, window);
    }

    /**
     * The window a target allows in one update: at most double the current one. One sample that is not a round trip
     * of the path (a credit loop that waited on a stalled sender) then moves the window one step, not to the budget,
     * while a path that grew longer still reaches its BDP in a few round trips.
     */
    static long growthStep(long target, long window) {
        return Math.min(target, window > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : 2 * window);
    }

    /** Stream data up to end arrived on st. */
    void data(Stream st, long previous, long end, long sessionPrevious, long covered, long now) {
        if (!on() || covered == 0) return;
        long pipe = port.multipath() ? port.inputClassRtt() : -1;
        var minimum = port.multipath() ? null : loopMin;
        StreamRecv.RecvPart r = st.rcv;
        if (r.tune() == null && end >= r.window() / 4) StreamRecv.startTuning(st, this);
        synchronize(r.tune());
        if (r.tune() != null) r.tune().data(previous, end, covered, pipe, now, r.window(), minimum, span);
        Tuner ct = conn.tunerIfDue(this);
        synchronize(ct);
        if (ct != null) ct.data(sessionPrevious, conn.received(), covered, pipe, now, conn.window(), minimum, span);
    }

    /** Before MAX_STREAM_DATA of st: grows its window, and the session's along with it. */
    void streamUpdate(Stream st) {
        StreamRecv.RecvPart r = st.rcv;
        if (!on() || r.tune() == null) return;
        long maxW = cfg.streamWindowCap();
        if (r.maxWin() != 0) maxW = r.maxWin() == StreamRecv.AUTOMATIC ? 0 : r.maxWin();
        conn.settleBeforeGrowth();
        // Stream limits share the session's funded positions.
        long w = grow(r.tune(), r.window(), maxW, conn.window());
        if (w > r.window()) {
            r.tune().grew(w, r.adv(), trial, port.now());
            StreamRecv.growWindow(st, w);
            long cw = w + w / 2;
            if (cfg.connWindowCap() > 0) cw = Math.min(cw, cfg.connWindowCap());
            trial = false;
            growConn(growthStep(cw, conn.window()), r.tune());
        }
    }

    /** Before MAX_DATA: grows the session window. */
    void connUpdate() {
        if (!on() || conn.tuner() == null) return;
        growConn(grow(conn.tuner(), conn.window(), cfg.connWindowCap(), Long.MAX_VALUE));
    }

    /** Raises the session window to w, or proposes it to the application's predicate. */
    void growConn(long w) { growConn(w, conn.tuner()); }

    private void growConn(long w, Tuner scope) {
        if (w <= conn.window()) return;
        // Take an automatic step whole. Spending every last affordable position
        // on a partial step crowds out concurrent sends and further turnover
        // in the same read. The ledger rechecks the step at commit.
        if (w > conn.windowAllowance()) return;
        synchronize(scope);
        if (w <= conn.window() || conn.growthPaused() || port.pressure()) return;
        if (cfg.windowPredicate()) {
            if (w > proposal || (authority != null && authority.evidence() != proposalEvidence)) {
                revision++;
                proposal = w;
                proposedTrial = trial;
                authority = scope;
                proposalEvidence = scope == null ? -1 : scope.evidence();
            }
            return;
        }
        applyGrowth(w, trial);
    }

    private void applyGrowth(long w, boolean fromLoop) {
        long before = conn.window();
        conn.grow(w);
        if (conn.window() > before && conn.tuner() != null)
            conn.tuner().grew(conn.window(), conn.advertised(), fromLoop, port.now());
    }

    /** The byte increase corresponding to proposal w. */
    public long increase(long w) {
        return Math.max(0, w - conn.window());
    }

    /** A pending session window growth for the application's predicate: the proposed window, or -1. */
    public long proposal() {
        synchronize(authority);
        if (proposal <= conn.window() || asking || conn.growthPaused() || port.pressure()) return -1;
        if (proposal > conn.windowAllowance()) {
            proposal = 0;
            authority = null;
            return -1;
        }
        askedRevision = revision;
        asking = true;
        return proposal;
    }

    /** Applies the predicate's answer for proposal w. */
    public void applyProposal(long w, boolean ok) {
        if (!asking) return;
        asking = false;
        synchronize(authority);
        if (proposal != w || askedRevision != revision) return;
        proposal = 0;
        Tuner scope = authority;
        authority = null;
        if (scope != null) {
            scope.expire(port.now(), span);
            if (proposalEvidence != scope.evidence()) return;
        }
        if (ok && !conn.growthPaused() && !port.closing() && !port.pressure()) applyGrowth(w, proposedTrial);
    }
}
