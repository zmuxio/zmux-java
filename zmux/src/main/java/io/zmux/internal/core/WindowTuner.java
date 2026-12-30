package io.zmux.internal.core;

/**
 * Receive-window auto-tuning: per-scope delivery-rate samples,
 * the RTT they are measured over, and growth of the stream and session windows within the
 * memory allowance, optionally through the application's predicate.
 */
public final class WindowTuner {
    /** What the tuner asks of the session. */
    interface Port {
        /** Multipath: RTTs come from the pipes the data arrived on. */
        boolean multipath();

        void changeWindow(Stream st, long window);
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
    private final Tuner.MinFilter independent = new Tuner.MinFilter();
    private long path, pressureSequence, inputEpoch;

    // Only trials depend on continued evidence from the requesting scope.
    private record Growth(long window, Tuner owner) {}
    private Growth pending;
    private boolean waiting, asking, obsolete;

    void memoryPressure(boolean active) {
        if (active && pending != null) cancelGrowth();
        conn.memoryPressure(active);
    }

    void pathChanged() {
        carrierMin = -1;
        independent.clear();
        invalidatePath();
    }

    private void invalidatePath() {
        path++;
        cancelGrowth();
    }

    private void cancelGrowth() {
        if (asking) obsolete = true;
        pending = null;
        if (waiting) {
            waiting = false;
            conn.receiveAccount().cancelWindowGrowth();
        }
    }

    private void checkOwner() {
        if (pending == null || pending.owner == null) return;
        Tuner owner = pending.owner;
        if (!owner.delivery.ready(horizon(owner))) cancelGrowth();
    }

    void reset(Tuner scope) {
        if (pending != null && pending.owner == scope) cancelGrowth();
        scope.resetScope();
    }

    boolean reserve() {
        var account = conn.receiveAccount();
        return account == null || account.reserveReceiveView(Tuner.CHARGE);
    }

    void release(Tuner scope) {
        if (pending != null && (pending.owner == scope || scope == conn.tuner())) cancelGrowth();
        var account = conn.receiveAccount();
        if (account != null) account.releaseView(Tuner.CHARGE);
    }

    private void synchronize(Tuner scope) {
        long sequence = conn.pressureSequence();
        long membership = port.multipath() ? port.inputEpoch() : 0;
        if (membership != inputEpoch) {
            inputEpoch = membership;
            invalidatePath();
        }
        if (sequence != pressureSequence) {
            pressureSequence = sequence;
            cancelGrowth();
        }
        if (scope != null) scope.synchronize(path, pressureSequence);
    }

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
        if (!port.multipath() && carrierMin >= 0 && carrierMin != d) invalidatePath();
        carrierMin = d;
    }

    long carrierMinRtt() {
        return carrierMin;
    }

    /** Independent RTT evidence from QX_PING and PIPE_ACK. */
    void loopRtt(long rtt, long now) {
        boolean tracking = !port.multipath() && carrierMin < 0 && independent.has();
        long previous = independent.value();
        independent.update(rtt, now);
        if (tracking && previous != independent.value()) invalidatePath();
    }

    private long baseRtt(Tuner t) {
        if (port.multipath()) return t.maxRttSeen();
        if (carrierMin >= 0) return carrierMin;
        return independent.has() ? independent.value() : -1;
    }

    private long interval(Tuner t) {
        return Math.max(Tuner.RATE_FLOOR, baseRtt(t));
    }

    private long horizon(Tuner scope) {
        return Math.max(cfg.latencyBudget(), Time.mul(Math.max(0, baseRtt(scope)), Tuner.K));
    }

    private boolean permitted() {
        return !conn.growthPaused() && !port.pressure() && !port.closing();
    }

    private Growth growth(Tuner scope, long window, long cap) {
        if (!permitted()) return null;
        long ceiling = Math.min(Time.mul(window, 2), cap > 0 ? cap : Long.MAX_VALUE);
        if (ceiling <= window) return null;
        long spanNanos = horizon(scope);
        double target = scope.maxRate() * spanNanos / 1e9;
        if (target >= ceiling) return new Growth(ceiling, null);
        if (scope.delivery.ready(spanNanos)) return new Growth(ceiling, scope);
        return (long) target > window ? new Growth((long) target, null) : null;
    }

    /** Stream data up to end arrived on st. */
    void data(Stream st, long previous, long end, long sessionPrevious, long covered, long now) {
        if (!on() || covered == 0) return;
        long pipe = port.multipath() ? port.inputClassRtt() : -1;
        StreamRecv.RecvPart r = st.rcv;
        if (!r.finKnown() && !r.stopped() && r.tune() == null && end >= r.window() / 4)
            StreamRecv.startTuning(st, this);
        synchronize(r.tune());
        if (r.tune() != null) r.tune().data(previous, end, covered, pipe, now, r.window(), span);
        Tuner ct = conn.tunerIfDue(this);
        synchronize(ct);
        if (ct != null) ct.data(sessionPrevious, conn.received(), covered, pipe, now, conn.window(), span);
        checkOwner();
    }

    void streamUpdate(Stream st) {
        var r = st.rcv;
        Tuner scope = r.tune();
        if (!on() || scope == null || r.finKnown() || r.stopped()) return;
        synchronize(scope);
        long cap = r.maxWin() == 0 ? cfg.streamWindowCap() : r.maxWin();
        long current = scope.delivery.revert(r.readOff(), r.window());
        if (current != r.window()) port.changeWindow(st, current);
        Growth step = growth(scope, current, cap == StreamRecv.AUTOMATIC ? 0 : cap);
        if (step == null) return;

        // Buy session backing first. A session trial already in progress must
        // be measured before a stream trial can ask it for another increase.
        Tuner session = conn.tuner();
        synchronize(session);
        if (step.owner == null || session == null || !session.delivery.validating()) {
            long target = Math.min(Time.mul(conn.window(), 2), Time.add(step.window, step.window / 2));
            if (cfg.connWindowCap() > 0) target = Math.min(target, cfg.connWindowCap());
            growConn(target, step.owner);
        }
        conn.settleBeforeGrowth();
        long granted = Math.min(step.window, conn.fundedWindow());
        if (granted > current) {
            scope.delivery.grew(current, granted, step.owner != null);
            port.changeWindow(st, granted);
            checkOwner();
        }
    }

    void connUpdate() {
        Tuner scope = conn.tuner();
        if (!on() || scope == null) return;
        synchronize(scope);
        // An outstanding delta was quoted against the larger window.
        if (conn.revertTrial()) cancelGrowth();
        Growth step = growth(scope, conn.window(), cfg.connWindowCap());
        if (step != null) growConn(step.window, step.owner);
    }

    void growConn(long w, Tuner owner) {
        if (w <= conn.window()) return;
        synchronize(conn.tuner());
        checkOwner();
        if (!permitted() || w > conn.windowAllowance()) return;
        if (pending != null) {
            if (waiting && w == pending.window) {
                applyGrowth();
                return;
            }
            if (!waiting && w <= pending.window) return;
            cancelGrowth();
        }
        pending = new Growth(w, owner);
        if (!cfg.windowPredicate()) applyGrowth();
    }

    private void applyGrowth() {
        synchronize(conn.tuner());
        checkOwner();
        if (pending == null) return;
        long before = conn.window();
        if (pending.window <= before || !permitted()) {
            cancelGrowth();
            return;
        }
        conn.grow(pending.window);
        if (conn.window() == before) {
            waiting = true;
            return;
        }
        if (conn.tuner() != null) conn.tuner().delivery.grew(before, conn.window(), pending.owner != null);
        waiting = false;
        pending = null;
    }

    void retryGrowth() {
        if (waiting) applyGrowth();
    }

    /** The byte increase corresponding to proposal w. */
    public long increase(long w) {
        return Math.max(0, w - conn.window());
    }

    /** A pending session window growth for the application's predicate: the proposed window, or -1. */
    public long proposal() {
        if (pending == null || waiting || asking) return -1;
        synchronize(conn.tuner());
        checkOwner();
        if (pending == null || !permitted()) return -1;
        if (pending.window <= conn.window() || pending.window > conn.windowAllowance()) {
            cancelGrowth();
            return -1;
        }
        obsolete = false;
        asking = true;
        return pending.window;
    }

    /** Applies the predicate's answer only to the request the application saw. */
    public void applyProposal(long w, boolean ok) {
        if (!asking) return;
        asking = false;
        if (obsolete || pending == null || pending.window != w) return;
        if (ok) applyGrowth();
        else cancelGrowth();
    }
}
