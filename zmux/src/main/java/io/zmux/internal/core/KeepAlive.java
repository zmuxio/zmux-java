package io.zmux.internal.core;

import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;

/**
 * Liveness of one session: QX_PING requests and responses, the idle
 * timeout and keep-alive, and the no-effect frame budget.
 * Owned by the session's loop; effects on other components go through {@link Port}.
 */
public final class KeepAlive {
    /** What KeepAlive asks of the session. */
    interface Port {
        /** A frame of this component wants to be written. */
        void wantWrite();
        long now();
        boolean peerZmux();

        /** The no-effect budget is exhausted. */
        void budgetExhausted();

        /** A QX_PING request completed with rtt (before its waiters wake). */
        void pingMeasured(long rtt);

        /** The response covered the GOAWAY fence. */
        void fenceReached();
    }

    static final long BUDGET_CAP = 4096;
    static final long BUDGET_REFILL = 32;

    private final Port port;
    private final Outbox outbox;
    /** The configured keep-alive period, {@link CoreConfig#OFF}: off. */
    private long keepAlive;
    private double jitter;
    private final java.util.Random random;
    /** The period in effect: the configured one, capped at half the effective idle timeout. */
    private long period;
    /** The current keep-alive wait and the timer start it was drawn for. */
    private long wait;
    private long waitRef = Long.MIN_VALUE;

    // QX_PING
    private long next;
    private long outstanding;

    /** The protocol shares this limit between QX_PING requests and padding-only records. */
    private long[] plainMarks;
    private int nextMark;

    boolean limitedRoom(long now, int earlierInBatch) {
        return plainMarks == null || plainMarks[(nextMark + earlierInBatch) % plainMarks.length] <= now - Time.SECOND;
    }

    void markPing(long now) { if (!port.peerZmux()) markLimited(now); }

    void markLimited(long now) {
        if (plainMarks == null) {
            plainMarks = new long[16];
            java.util.Arrays.fill(plainMarks, Long.MIN_VALUE);
        }
        plainMarks[nextMark] = now;
        nextMark = (nextMark + 1) % plainMarks.length;
    }

    private boolean pendingRequest() { return (want || requestFirst) && outstanding == 0; }

    private boolean requestRoom(long now) { return port.peerZmux() || limitedRoom(now, 0); }
    private long sentAt;
    private long expires;
    private boolean want;
    private boolean requestFirst;
    private boolean owe;
    private long oweSeq;
    private long reqSeen;
    private long respSeen;
    private long maxSent;
    private final WaitList waiters = new WaitList();
    private long completed;
    private long lastRtt, lastRttAt;
    private long fence;
    private long pipe;

    // idle and keep-alive
    private long idle;
    private long lastActivity;
    private long lastKeepRef;

    // no-effect budget
    private long budgetTokens = BUDGET_CAP;
    private long budgetLast;

    KeepAlive(CoreConfig cfg, Port port, Outbox outbox, long now) {
        this.port = port;
        this.outbox = outbox;
        this.keepAlive = cfg.keepAlive();
        this.jitter = cfg.probeJitter();
        this.random = cfg.random();
        this.period = keepAlive;
        this.next = cfg.test().pingSeqStart();
        this.budgetLast = now;
    }

    /** Establishment: the idle timeout is negotiated (nanoseconds, 0 = none) and activity starts now. */
    void start(long idleTimeout, long now) {
        idle = idleTimeout;
        lastActivity = now;
        lastKeepRef = -1;
        period = effectivePeriod(keepAlive, idleTimeout);
        waitRef = Long.MIN_VALUE;
    }

    /**
     * The keep-alive period in effect: k capped at half the idle timeout (at least 1 ns) when there
     * is one. Not {@code Math.clamp}: k = 0 is a valid period below the cap's floor.
     */
    static long effectivePeriod(long k, long idle) {
        if (k < 0 || idle <= 0) return k;
        long cap = Math.max(idle / 2, 1);
        return Math.min(k, cap);
    }

    /** Replaces the settings: the timer restarts its wait under them, still capped at half the idle timeout. */
    void settings(long keepAlive, double jitter) {
        this.keepAlive = keepAlive;
        this.jitter = jitter;
        period = idle > 0 ? effectivePeriod(keepAlive, idle) : keepAlive;
        waitRef = Long.MIN_VALUE;
    }

    /** The keep-alive period in effect, {@link CoreConfig#OFF}: off. */
    long period() {
        return period;
    }

    /** The current wait, drawn from [k(1 - j), k] each time the keep-alive timer restarts. */
    private long keepWait() {
        if (waitRef != lastActivity) {
            waitRef = lastActivity;
            wait = jitter > 0 ? PathHealth.probeWait(period, jitter, random.nextDouble()) : period;
        }
        return wait;
    }

    /** The effective idle timeout, 0 when none. */
    long idleTimeout() {
        return idle;
    }

    /** Evidence of peer activity for the idle timer. */
    void activity(long now) {
        lastActivity = now;
    }

    // ---- API ----

    /** Asks for a QX_PING request, or joins the outstanding one; returns a ticket. */
    long ping(Waiter w) {
        if (outstanding == 0) {
            want = true;
            port.wantWrite();
        }
        if (w != null) waiters.add(w);
        return completed + 1;
    }

    /** The RTT of a completed ticket, or -1 while it is pending. */
    long result(long ticket) {
        return completed >= ticket ? lastRtt : -1;
    }

    public void cancelWait(Waiter w) {
        waiters.remove(w);
    }

    /** Wakes and withdraws every ping waiter (close). */
    void wakeAll() {
        waiters.wakeAll(outbox);
    }

    boolean hasRtt() { return completed != 0; }

    /** The latest QX_PING RTT, available after the first completion. */
    long lastRtt() {
        return lastRtt;
    }

    /** When {@link #lastRtt()} was measured. */
    long lastRttAt() {
        return lastRttAt;
    }

    /** Asks for a measurement right after the transport parameters, unless one is in flight. */
    void requestFirst() {
        if (outstanding == 0) requestFirst = true;
    }

    /** Requests a ping whose response fences GOAWAY phase 1. */
    void startFence() {
        want = true;
        fence = next + 1;
    }

    void clearFence() {
        fence = 0;
    }

    boolean wants() {
        return owe || (pendingRequest() && requestRoom(port.now()));
    }

    // ---- writing ----

    void write(RecordWriter w, long now, long srtt) {
        writeResponse(w);
        writeRequest(w, now, srtt);
    }

    void writeResponse(RecordWriter w) {
        if (!owe) return;
        long seq = oweSeq;
        if (!w.frame(8 + VarInt.length(seq), true, bb -> FrameEncoder.ping(bb, true, seq))) return;
        owe = false;
        w.wroteActivity();
    }

    private void writeRequest(RecordWriter w, long now, long srtt) {
        if (pendingRequest() && requestRoom(now)) {
            long seq = next;
            if (!w.frame(8 + VarInt.length(seq), true, bb -> FrameEncoder.ping(bb, false, seq))) return;
            next++;
            pipe = w.b().pipe();
            outstanding = seq + 1;
            maxSent = seq + 1;
            sentAt = now;
            expires = Time.add(now, Math.max(Time.SECOND, Time.mul(srtt, 3)));
            want = false;
            requestFirst = false;
            w.wrotePingRequest();
        }
    }

    // ---- input ----

    /** A QX_PING frame; stale frames are tolerated on multipath sessions. */
    void onPing(Frame f, boolean multipath, long now) throws WireException {
        if (!f.response) {
            if (f.value + 1 <= reqSeen) {
                if (!multipath) {
                    throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "QX_PING request not increasing", "value", f.value);
                }
                return;
            }
            reqSeen = f.value + 1;
            if (owe) charge(now);
            owe = true;
            oweSeq = f.value;
            port.wantWrite();
            return;
        }
        if (f.value + 1 > maxSent) {
            throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "QX_PING response above the largest request", "value", f.value);
        }
        if (f.value + 1 <= respSeen) {
            if (!multipath) charge(now);
            return;
        }
        respSeen = f.value + 1;
        if (outstanding != 0 && f.value + 1 >= outstanding) {
            long rtt = Time.sub(now, sentAt);
            lastRtt = rtt;
            lastRttAt = now;
            outstanding = 0;
            completed++;
            port.pingMeasured(rtt);
            waiters.wakeAll(outbox);
            if (fence != 0 && f.value + 1 >= fence) port.fenceReached();
        }
    }

    /** The outbound pipe that carried the outstanding request failed. */
    void pipeFailed(long pipeId) {
        if (outstanding != 0 && pipe == pipeId) expired();
    }

    private void expired() {
        outstanding = 0;
        if (!waiters.isEmpty() || fence != 0) {
            want = true;
            if (fence != 0) fence = next + 1;
            port.wantWrite();
        }
    }

    // ---- budget ----

    /** Subtracts one token for a chargeable frame. */
    void charge(long now) {
        long step = Time.SECOND / BUDGET_REFILL;
        long el = Time.sub(now, budgetLast);
        if (el >= step) {
            long add = el / step;
            budgetTokens = Math.min(BUDGET_CAP, budgetTokens + add);
            budgetLast = Time.add(budgetLast, add * step);
            if (budgetTokens == BUDGET_CAP) budgetLast = now;
        }
        budgetTokens--;
        if (budgetTokens < 0) port.budgetExhausted();
    }

    /** The current tokens of the no-effect budget (statistic): 0 to its capacity, 0 once a charge exhausted it. */
    public long budgetTokens() {
        return Math.max(budgetTokens, 0);
    }

    // ---- timers ----

    /** The earliest deadline; live: established and not suspended (idle and keep-alive run). */
    long deadline(boolean live) {
        long t = inputDeadline(live);
        if (pendingRequest() && !requestRoom(port.now())) t = Math.min(t, Time.add(plainMarks[nextMark], Time.SECOND));
        return t;
    }

    long inputDeadline(boolean live) {
        long t = Time.NEVER;
        if (live) {
            if (idle > 0) t = Time.add(lastActivity, idle);
            if (period >= 0 && outstanding == 0 && lastKeepRef != lastActivity) {
                t = Math.min(t, Time.add(lastActivity, keepWait()));
            }
        }
        if (outstanding != 0) t = Math.min(t, expires);
        return t;
    }

    /** Runs the timers due at t; true when the idle timeout expired. */
    boolean onTimeout(long t, boolean live) {
        if (outstanding != 0 && t >= expires) expired();
        if (plainMarks != null && pendingRequest() && requestRoom(t)) port.wantWrite();
        if (!live) return false;
        if (idle > 0) {
            long idleDeadline = Time.add(lastActivity, idle);
            if (idleDeadline != Time.NEVER && t >= idleDeadline) return true;
        }
        if (period >= 0 && outstanding == 0 && lastKeepRef != lastActivity && t >= Time.add(lastActivity, keepWait())) {
            lastKeepRef = lastActivity;
            want = true;
            port.wantWrite();
        }
        return false;
    }
}
