package io.zmux.internal.core;

import io.zmux.internal.util.Num;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.VarInt;

/**
 * The ending of one session: the handshake deadline, the two-phase GOAWAY, the pending CONNECTION_CLOSE with its lane wait, and the linger timer. The session's state machine and what closing does to streams and pipes stay
 * with the session; this component owns the facts and deadlines they are decided from.
 */
final class Lifecycle {
    /** A CONNECTION_CLOSE to send. */
    record CloseFrame(boolean app, long code, long frameType, byte[] reason) {
        static CloseFrame of(boolean app, long code, long frameType, byte[] reason) {
            // Every Reason Phrase, the application's included, within the wire's bound.
            return new CloseFrame(app, code, frameType, reason == null ? new byte[0] : io.zmux.internal.wire.Utf8.truncate(reason, io.zmux.internal.wire.Utf8.MAX_REASON));
        }
    }

    private final Runnable deadlineChanged;

    // timers
    private long handshake;
    private long linger = Time.NEVER;
    private ProgressWait laneWait;
    private ProgressWait readWait;

    /** A progress interval can move, the overall limit cannot. */
    private static final class ProgressWait {
        private long deadline = Time.NEVER;
        private long limit;
        /** The caller's bound on the wait and the hand-off after it. */
        private long callerDeadline = Time.NEVER;

        ProgressWait(long now, long idle) {
            long max = Time.millis(CoreConfig.DEFAULT_IDLE_TIMEOUT_MILLIS);
            limit = Time.add(now, idle == 0 ? max : Num.clamp(idle, Session.MAX_LINGER, max));
            advance(now);
        }

        void advance(long now) {
            if (now < deadline) deadline = Math.min(limit, Time.add(now, Session.MAX_LINGER));
        }
    }
    /** The bound of a close's hand-off of CONNECTION_CLOSE to the carriers. */
    private long handOff = Time.NEVER;

    // CONNECTION_CLOSE
    private CloseFrame close;
    private boolean closePending;
    private boolean closedEmitted;

    // GOAWAY
    private byte[] reason = new byte[0];
    private long code;
    private final long[] sentWater = new long[2];
    private int phase;
    private final long[] recvWater = new long[2];
    private long recvCode;
    private final long[] maxOffered = new long[2];
    private boolean recheck;
    private boolean sent;
    private volatile boolean received;
    private volatile boolean closeWhenDone;

    Lifecycle(long handshakeDeadline, Runnable deadlineChanged) {
        handshake = handshakeDeadline;
        this.deadlineChanged = deadlineChanged;
    }

    // ---- timers ----

    void established() {
        handshake = Time.NEVER;
        deadlineChanged.run();
    }

    /** Replaces the handshake deadline. */
    void handshakeEndsAt(long at) {
        handshake = at;
        deadlineChanged.run();
    }

    /** True once when the handshake deadline passed at t. */
    boolean handshakeDue(long t) {
        if (t < handshake) return false;
        handshake = Time.NEVER;
        deadlineChanged.run();
        return true;
    }

    /** True once when the linger timer expired at t. */
    boolean lingerDue(long t) {
        if (t < linger) return false;
        linger = Time.NEVER;
        deadlineChanged.run();
        return true;
    }

    boolean inactivityDue(long now) {
        return laneWait != null && now >= laneWait.deadline && now < laneWait.limit;
    }

    void awaitRecovery() {
        // Reinjection or an acknowledgement resumes the inactivity clock.
        laneWait.deadline = laneWait.limit;
        holdHandOff();
        deadlineChanged.run();
    }

    /** True once when the wait for lanes to drain before CONNECTION_CLOSE expired at t. */
    boolean laneWaitDue(long t) {
        if (laneWait == null || t < laneWait.deadline) return false;
        lanesDone(t);
        return true;
    }

    /** True once when the hand-off bound passed at t. */
    boolean handOffDue(long t) {
        if (t < handOff) return false;
        handOff = Time.NEVER;
        deadlineChanged.run();
        return true;
    }

    void linger(long until) {
        linger = until;
        deadlineChanged.run();
    }

    /** When to check again whether a close that waits for the application's reads is done; NEVER: no check. */
    private long readsCheck = Time.NEVER;

    /** Checks again at t whether the linger may end (the application read while the session closes). */
    void checkReads(long t) {
        readsCheck = t;
        deadlineChanged.run();
    }

    /** True once when the check of {@link #checkReads} is due at t. */
    boolean readsCheckDue(long t) {
        if (t < readsCheck) return false;
        readsCheck = Time.NEVER;
        deadlineChanged.run();
        return true;
    }

    boolean inputDue(long now) {
        return handshake <= now || linger <= now || (laneWait != null && laneWait.deadline <= now);
    }

    long deadline() {
        long t = Math.min(Math.min(Math.min(handshake, linger), handOff), readsCheck);
        if (laneWait != null) t = Math.min(t, laneWait.deadline);
        if (readWait != null) t = Math.min(t, readWait.deadline);
        return t;
    }

    /** CLOSED: no deadline remains. */
    void clearTimers() {
        handshake = linger = handOff = readsCheck = Time.NEVER;
        laneWait = readWait = null;
        deadlineChanged.run();
    }

    // ---- CONNECTION_CLOSE ----

    void closeQueued(CloseFrame fr, boolean hold, long now, long idle) {
        close = fr;
        closePending = true;
        linger = Time.NEVER;
        if (hold) {
            laneWait = new ProgressWait(now, idle);
            holdHandOff();
        } else {
            handOff = Time.add(now, Session.closeLimit);
        }
        deadlineChanged.run();
    }

    void boundClose(long now, long remaining) {
        long until = Time.add(now, remaining);
        if (laneWait == null) {
            handOff = Math.min(until, Time.add(now, Session.closeLimit));
            deadlineChanged.run();
            return;
        }
        laneWait.callerDeadline = until;
        // Reserve the last tenth of the original budget for hand-off.
        laneWait.limit = Math.min(laneWait.limit, Time.add(now, Math.max(0, remaining - Session.closeLimit / 10)));
        laneWait.advance(now);
        if (laneWait.deadline <= now) {
            lanesDone(now);
            return;
        }
        holdHandOff();
        deadlineChanged.run();
    }

    void laneAdvanced(long now) {
        if (laneWait == null) return;
        laneWait.advance(now);
        holdHandOff();
        deadlineChanged.run();
    }

    void startReads(long now, long idle) {
        if (readWait == null) readWait = new ProgressWait(now, idle);
        deadlineChanged.run();
    }

    void readAdvanced(long now) {
        if (readWait == null) return;
        readWait.advance(now);
        deadlineChanged.run();
    }

    boolean drainingReads(long now) {
        return readWait != null && now < readWait.deadline;
    }

    boolean readsExpired(long now) {
        return readWait != null && now >= readWait.deadline;
    }

    /** Whether a CONNECTION_CLOSE was queued, pending or already sent. */
    boolean closeQueued() {
        return close != null;
    }

    boolean closePending() {
        return closePending;
    }

    /** A CONNECTION_CLOSE that goes before any further output: pending, and not waiting for the lanes. */
    boolean closeNow() {
        return closePending && laneWait == null;
    }

    /** CONNECTION_CLOSE is held until the lanes drained. */
    boolean waitingLanes() {
        return laneWait != null;
    }

    /**
     * The close wait: CONNECTION_CLOSE is queued and held for coverage. The session keeps doing
     * transport work meanwhile (acknowledgements, control, reinjection), only new data is refused.
     */
    boolean closeWait() {
        return closePending && laneWait != null;
    }

    /**
     * The wait ended at t (covered, the peer's CONNECTION_CLOSE, or its bound): stop holding.
     * CONNECTION_CLOSE then gets its own hand-off bound, {@link Session#closeLimit} from t:
     * a shorter caller deadline still applies.
     */
    void lanesDone(long t) {
        if (laneWait == null) return;
        handOff = Math.min(laneWait.callerDeadline, Time.add(t, Session.closeLimit));
        laneWait = null;
        deadlineChanged.run();
    }

    /** The hand-off comes after the wait, within the caller's bound. */
    private void holdHandOff() {
        handOff = Math.min(laneWait.callerDeadline, Time.add(laneWait.deadline, Session.closeLimit));
    }

    void closeSent() {
        closePending = false;
        deadlineChanged.run();
    }

    /** Writes the queued CONNECTION_CLOSE; nothing follows it. False when it did not fit. */
    boolean writeClose(RecordWriter w) {
        CloseFrame c = close;
        int n = FrameEncoder.closeLength(c.app(), c.code(), c.frameType(), c.reason().length);
        w.end();
        if (!w.closeFrame(n, bb -> FrameEncoder.close(bb, c.app(), c.code(), c.frameType(), c.reason()))) return false;
        w.close();
        return true;
    }

    /** True the first time: the CLOSED event is emitted once. */
    boolean markClosedEmitted() {
        if (closedEmitted) return false;
        closedEmitted = true;
        return true;
    }

    // ---- GOAWAY ----

    /** A graceful shutdown was asked for with code and reason. */
    void shutdownRequested(long code, byte[] reason) {
        closeWhenDone = true;
        this.code = code;
        this.reason = reason == null ? new byte[0] : reason;
    }

    boolean closeWhenDone() {
        return closeWhenDone;
    }

    /** The shutdown may close now: asked for, and not between the two GOAWAYs. */
    boolean shutdownReady() {
        return closeWhenDone && phase != 1;
    }

    long shutdownCode() {
        return code;
    }

    byte[] shutdownReason() {
        return reason;
    }

    /** A stream went away while shutting down: re-check at the end of the round. */
    void streamGone() {
        if (closeWhenDone) recheck = true;
    }

    boolean takeRecheck() {
        boolean r = recheck;
        recheck = false;
        return r;
    }

    /** Sends the first GOAWAY at the current stream limits; false when one was sent already. */
    boolean beginGoAway(long bidiLimit, long uniLimit) {
        if (sent) return false;
        sent = true;
        phase = 1;
        sentWater[0] = bidiLimit;
        sentWater[1] = uniLimit;
        return true;
    }

    boolean goAwaySent() {
        return sent;
    }

    long sentWater(int t) {
        return sentWater[t];
    }

    /** A peer stream of type t with index idx - 1 was offered to the application. */
    void offered(int t, long idx) {
        if (idx > maxOffered[t]) maxOffered[t] = idx;
    }

    /**
     * The fence ping returned: phase 2. False when not in phase 1;
     * otherwise lowered reports whether the watermarks dropped to what was offered.
     */
    boolean finalGoAway(boolean[] lowered) {
        if (phase != 1) return false;
        phase = 2;
        for (int t = 0; t < 2; t++) {
            if (maxOffered[t] < sentWater[t]) {
                sentWater[t] = maxOffered[t];
                lowered[0] = true;
            }
        }
        return true;
    }

    private int goAwayWritten;

    boolean writeGoAway(RecordWriter w) {
        long b0 = sentWater[0], b1 = sentWater[1], c = code;
        int n = 4 + VarInt.length(b0) + VarInt.length(b1) + VarInt.length(c);
        if (!w.trackedFrame(n, goAwayWritten == phase, bb -> FrameEncoder.goAway(bb, b0, b1, c),
                new FrameDesc(FrameDesc.Kind.GOAWAY, false, false, 0, b0, b1, 0))) return false;
        goAwayWritten = phase;
        return true;
    }

    /** A received GOAWAY; false when it lowers nothing. */
    boolean onGoAway(Frame f) {
        boolean lowered = false;
        if (!received) {
            received = true;
            recvWater[0] = f.maxBidi;
            recvWater[1] = f.maxUni;
            lowered = true;
        } else {
            if (f.maxBidi < recvWater[0]) {
                recvWater[0] = f.maxBidi;
                lowered = true;
            }
            if (f.maxUni < recvWater[1]) {
                recvWater[1] = f.maxUni;
                lowered = true;
            }
        }
        if (lowered) recvCode = f.code;
        return lowered;
    }

    boolean goAwayReceived() {
        return received;
    }

    long recvWater(int t) {
        return recvWater[t];
    }

    /** The received GOAWAY watermarks [maxBidi, maxUni, code], or null. */
    long[] peerGoAway() {
        return received ? new long[] {recvWater[0], recvWater[1], recvCode} : null;
    }
}
