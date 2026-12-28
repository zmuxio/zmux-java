package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameType;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;

/**
 * Lanes: opening, confirmation, refusal and the
 * handshake timeout of outbound lanes, the binding of stream directions to lanes, the
 * data turns of paced lanes, and the admission of inbound lanes. Owned by the session's
 * loop; carrier commands and wake-ups go through the {@link Outbox}.
 */
public final class Lanes {
    /** What the lanes ask of the session. */
    interface Port {
        long now();

        boolean established();

        boolean closing();

        Features features();

        TransportParams peer();

        /** Whether the direction stays on lane 0 (the path layer's urgency rule). */
        boolean urgentLane(Stream st);

        void failLocal(WireException e);

        /** An acknowledgement advanced: the close wait may be over. */
        void laneAdvanced();
    }

    private final CoreConfig cfg;
    private final PipeTable pipes;
    private final Outbox outbox;
    private final Port port;
    private final TimerHeap deadlines = new TimerHeap();
    private Runnable deadlineChanged;

    void onDeadlineChanged(Runnable changed) { deadlineChanged = changed; }

    Lanes(CoreConfig cfg, PipeTable pipes, Outbox outbox, Port port) {
        this.cfg = cfg;
        this.pipes = pipes;
        this.outbox = outbox;
        this.port = port;
    }

    /** The number of lanes the peer accepts on our pipes. */
    long limit() {
        return port.features().lanesOut() ? port.peer().maxLanes : 1;
    }

    // ---- binding ----
    //
    // A direction binds to a lane of a pipe only once a batch carrying its STREAM frames
    // went on that lane (bindBatch), and stays there until the lane's acknowledgement reaches
    // the end of the last such batch (acked). laneFor only reads: every lane's writer asks the
    // same question and gets the same answer, so no two writers can move a direction between
    // them. A bound direction never moves to another lane of the pipe.

    /** Whether lane x of p may take the data of a direction that is not bound. */
    private static boolean dataLane(Pipe p, Pipe.OutLane x) {
        return x.lane != 0 && x.st.confirmed && !x.st.refused && !x.st.shut && x != copyLaneOf(p);
    }

    /** Tests lane zero and the lanes eligible for new stream data. */
    static boolean anyStreamLane(Pipe p, java.util.function.Predicate<Transmitter.LaneTx> accepts) {
        var lanes = p.out().lanes;
        if (accepts.test(Seq.first(lanes).tx)) return true;
        for (int i = 1; i < lanes.size(); i++) {
            var lane = lanes.get(i);
            if (dataLane(p, lane) && accepts.test(lane.tx)) return true;
        }
        return false;
    }

    /**
     * The lane st is bound to, or the lane of the batch being assembled that already carries it; null when
     * neither.
     */
    private static Pipe.OutLane placedLane(Pipe.OutDir d, Stream st) {
        Pipe.OutLane bound = d.boundLane(st);
        if (bound != null) return bound;
        return d.assemblingLaneOf(st);
    }

    /** The directions bound to x, with those the batch being assembled for x carries and that are not bound yet. */
    private static int boundCount(Pipe.OutDir d, Pipe.OutLane x) {
        return x.bound.size() + d.assembledUnbound(x);
    }

    /**
     * The lane a stream direction's next chunk goes on: its bound lane, or the lane of the batch being assembled
     * that carries it; lane 0 for the directions that go there; else the data lane with the fewest bound
     * directions (the batch being assembled counting its own), then the fewest unacknowledged bytes, then the
     * lowest number. A pure function of the pipe's state: it changes nothing.
     */
    Pipe.OutLane laneFor(Pipe p, Stream st) {
        Pipe.OutDir d = p.out();
        Pipe.OutLane bound = placedLane(d, st);
        if (bound != null) return bound;
        Pipe.OutLane lane0 = Seq.first(d.lanes);
        if (!d.lo.offered || port.urgentLane(st) || limit() <= 1) return lane0;
        Pipe.OutLane best = null;
        int bestN = 0;
        for (int i = 1; i < d.lanes.size(); i++) {
            Pipe.OutLane x = d.lanes.get(i);
            if (!dataLane(p, x)) continue;
            // By (bound directions, unacknowledged bytes, lane number): lanes are scanned in order.
            int n = boundCount(d, x);
            if (best == null || n < bestN || (n == bestN && x.unacked() < best.unacked())) {
                best = x;
                bestN = n;
            }
        }
        return best == null ? lane0 : best;
    }

    /**
     * Whether a direction that is not bound needs a data lane p does not have free: every data
     * lane has a bound direction, or there is none. The writer then asks for one ({@link #want}).
     */
    boolean wantsDataLane(Pipe p, Stream st) {
        Pipe.OutDir d = p.out();
        if (!d.lo.offered || port.urgentLane(st) || placedLane(d, st) != null) return false;
        for (int i = 1; i < d.lanes.size(); i++) {
            Pipe.OutLane x = d.lanes.get(i);
            if (dataLane(p, x) && boundCount(d, x) == 0) return false;
        }
        return true;
    }

    /** Whether p can still get a data lane: one is requested or opening, or the peer accepts more. */
    boolean laneComing(Pipe p) {
        Lanes.Out lo = p.out().lo;
        if (lo.refused || !lo.offered || port.closing() || !FrameClass.CONTROL.maySend(p)) return false;
        return lo.requested || lo.pending != null || p.out().lanes.size() < limit();
    }

    /**
     * A direction that need not go on lane 0 but is bound there (it wrote before the pipe had a data lane) while
     * a confirmed, usable data lane exists: lane 0's writer gives it no more room, so its binding ends once lane 0
     * acknowledges what it carried and placement then puts it on a data lane.
     */
    boolean lane0Held(Pipe p, Stream st) {
        Pipe.OutDir d = p.out();
        Pipe.OutLane lane0 = Seq.first(d.lanes);
        if (d.boundLane(st) != lane0 || port.urgentLane(st)) return false;
        for (int i = 1; i < d.lanes.size(); i++) if (dataLane(p, d.lanes.get(i))) return true;
        return false;
    }

    /**
     * Whether lane ol's writer would write st now: st is placed on ol, lane 0 does not hold it back, and, on a data
     * lane, it is not an unbound direction waiting for a lane that is still coming. The one predicate of the
     * writer, its pending check and routing. A null lane accepts whichever lane placement selects.
     */
    boolean writesOn(Pipe p, Stream st, Pipe.OutLane ol) {
        Pipe.OutLane placed = laneFor(p, st);
        if (ol != null && placed != ol) return false;
        if (placed.lane == 0) return !lane0Held(p, st);
        return !(wantsDataLane(p, st) && laneComing(p));
    }

    /**
     * A batch carrying STREAM frames of the directions in carried went on lane ol of p, up to
     * lane position end: each stays bound to ol until that is acknowledged.
     */
    static void bindBatch(Pipe p, Pipe.OutLane ol, Iterable<Stream> carried, long end) {
        for (Stream st : carried) bind(p.out(), st, ol, end);
    }

    private static void bind(Pipe.OutDir d, Stream st, Pipe.OutLane ol, long end) {
        Pipe.OutLane on = d.bind(st, ol);
        if (on != ol) throw new IllegalStateException("a bound direction moved from lane " + on.lane + " to " + ol.lane);
        if (ol.bound == Pipe.OutLane.EMPTY) ol.bound = new java.util.IdentityHashMap<>(4);
        Bound b = ol.bound.get(st);
        if (b != null) b.end = Math.max(b.end, end);
        else ol.bound.put(st, new Bound(st, end));
    }

    /** Drops a stream direction's lane bindings on every pipe (the stream is gone). */
    void unbind(Stream st) {
        for (Pipe p : pipes.all()) {
            if (p.out() == null) continue;
            Pipe.OutLane l = p.out().unbind(st);
            if (l != null && l.bound != Pipe.OutLane.EMPTY) l.bound.remove(st);
        }
    }

    /** A direction bound to a lane until the lane's acknowledgement reaches end. */
    static final class Bound {
        final Stream st;
        private long end;

        Bound(Stream st, long end) {
            this.st = st;
            this.end = end;
        }

        long end() {
            return end;
        }
    }

    // ---- outbound lanes ----

    /** The pipe's copy lane (multipath), or null. */
    private static Pipe.OutLane copyLaneOf(Pipe p) {
        return p.mp() == null ? null : p.mp().ret.copyLane();
    }

    /** Asks the driver for a new lane when the rules allow one. */
    void want(Pipe p) {
        Lanes.Out lo = p.out().lo;
        if (!FrameClass.CONTROL.maySend(p) || lo.refused || lo.requested || lo.pending != null || !lo.offered) return;
        if (Seq.first(p.out().lanes).ack.acked() == 0 || p.out().lanes.size() >= limit() || port.closing()) return;
        lo.requested = true;
        outbox.action(new Action(Action.Kind.OPEN_LANE, p.id, 0, Action.DIR_OUT));
    }

    /** Attaches the stream the driver opened for a requested lane; returns its lane number, or -1. */
    public long opened(long pipeId, CarrierInfo info) {
        Pipe p = pipes.get(pipeId);
        if (p == null || p.out() == null || p.out().failed() || port.closing()) return -1;
        Lanes.Out lo = p.out().lo;
        lo.requested = false;
        if (!FrameClass.CONTROL.maySend(p) || lo.refused || lo.pending != null) return -1;
        if (lo.next == 0) lo.next = 1;
        // Lanes are streams of the pipe's carrier connection: the pipe's record limit holds on each.
        int cap = CarrierInfo.minRecord(info.maxRecord(), Seq.first(p.out().lanes).st.info().maxRecord());
        Pipe.OutLane l = new Pipe.OutLane(lo.next++, cap == info.maxRecord() ? info : info.withMaxRecord(cap), false);
        l.st.laneFirst = true;
        lo.pending = new LaneDeadline(p, l);
        deadlines.schedule(lo.pending, Time.add(port.now(), cfg.joinDeadline()));
        deadlineChanged.run();
        p.out().add(l);
        pipes.changed();
        pipes.wake(p);
        return l.lane;
    }

    /** A requested lane could not be opened now. */
    public void openFailed(long pipeId) {
        Pipe p = pipes.get(pipeId);
        if (p != null && p.out() != null) p.out().lo.requested = false;
    }

    /** Writes the PIPE_LANE record of a new lane. */
    void writeFirst(RecordWriter w, Pipe p, Pipe.OutLane ol) {
        byte[] key = port.peer().laneKey;
        int n = VarInt.length(FrameType.PIPE_LANE) + 16 + VarInt.length(p.id) + VarInt.length(ol.lane);
        if (!w.setupFrame(n, true, bb -> FrameEncoder.pipeLane(bb, key, p.id, ol.lane))) return;
        ol.st.laneFirst = false;
        w.end();
        w.closeLaneOnly();
    }

    private void confirmed(Pipe p, Pipe.OutLane ol) {
        if (ol.st.confirmed || ol.lane == 0) return;
        ol.st.confirmed = true;
        p.out().lo.cancel(ol);
        pipes.wakeWriters();
    }

    /** A lane that ended before it was confirmed. */
    void refused(Pipe p, Pipe.OutLane ol) {
        ol.st.refused = true;
        ol.retire();
        // The pipe lives on: what was bound to the dead lane is placed again on the lanes that remain.
        if (ol.bound != Pipe.OutLane.EMPTY) {
            for (Bound b : ol.bound.values()) p.out().unbind(b.st);
            ol.bound.clear();
        }
        p.out().lo.refused = true;
        p.out().laneRefused();
        p.out().lo.cancel(ol);
        outbox.action(new Action(Action.Kind.RESET_LANE, p.id, ol.lane, Action.DIR_OUT));
    }

    /** Runs after an acknowledgement advance on a lane. */
    void acked(Pipe p, Pipe.OutLane ol) {
        if (ol.ack.acked() > 0) confirmed(p, ol);
        long acked = ol.ack.acked();
        if (ol.bound != Pipe.OutLane.EMPTY) ol.bound.values().removeIf(b -> {
            if (b.end > acked) return false;
            p.out().unbind(b.st);
            return true;
        });
        if (!p.out().failed() && (port.features().multipath() || ol.lane != 0)) port.laneAdvanced();
        pipes.wakeWriters();
    }

    /**
     * Whether the records CONNECTION_CLOSE must not overtake are acknowledged: those on lanes
     * other than 0 or, in a multipath session (whose peer closes on the first copy it reads), those
     * on every lane of every outbound pipe that has not failed. Records that elicit no
     * acknowledgement (a PIPE_ACK alone) are not waited for: no peer acknowledges them.
     */
    boolean covered(Retention retention) {
        int first = port.features().multipath() ? 0 : 1;
        for (Pipe p : pipes.all()) {
            if (p.out() == null || p.out().failed()) continue;
            if (retention != null && retention.replacedStreamCopies(p)) continue;
            for (int i = first; i < p.out().lanes.size(); i++) {
                Pipe.OutLane l = p.out().lanes.get(i);
                if (!l.st.refused && l.ack.acked() < l.tx.elicitPos()) return false;
            }
        }
        return true;
    }

    /** The earliest handshake deadline of a lane not confirmed yet. */
    long deadline() {
        return deadlines.earliest();
    }

    /** Refuses the lanes not confirmed within the handshake timeout. */
    void onTimeout(long t) {
        deadlines.fireDue(t);
    }

    void closeTimers() { deadlines.clear(); }

    private final class LaneDeadline extends TimerHeap.Timer {
        private final Pipe pipe;
        private final Pipe.OutLane lane;

        LaneDeadline(Pipe pipe, Pipe.OutLane lane) {
            this.pipe = pipe;
            this.lane = lane;
        }

        @Override public void fire(long now) { refused(pipe, lane); }

        void cancel() {
            deadlines.remove(this);
            deadlineChanged.run();
        }
    }

    // ---- data turns ----

    /** Whether data lane ol may take new stream data from the paced room now. */
    boolean dataTurn(Pipe p, Pipe.OutLane ol) {
        if (ol.lane == 0 || ol == copyLaneOf(p) || !ol.st.served) return true;
        for (int i = 1; i < p.out().lanes.size(); i++) {
            Pipe.OutLane x = p.out().lanes.get(i);
            if (x != ol && x.st.waiting && !x.st.served) {
                ol.st.waiting = true;
                return false;
            }
        }
        for (int i = 1; i < p.out().lanes.size(); i++) p.out().lanes.get(i).st.served = false;
        return true;
    }

    /** Records a data batch of ol and wakes the lanes waiting for their turn. */
    void tookTurn(Pipe p, Pipe.OutLane ol) {
        if (ol.lane == 0 || ol == copyLaneOf(p)) return;
        ol.st.served = true;
        ol.st.waiting = false;
        for (int i = 1; i < p.out().lanes.size(); i++) {
            Pipe.OutLane x = p.out().lanes.get(i);
            if (x.st.waiting) x.requestWrite();
        }
    }

    // ---- inbound lanes ----

    /** The session's own Lane Key, or null when lanes toward it are not offered. */
    public byte[] key() {
        return cfg.local().has(TransportParams.LANES) ? cfg.local().laneKey.clone() : null;
    }

    /** Compares a key with the own Lane Key in constant time. */
    public boolean keyMatches(byte[] key) {
        return key != null && key.length == 16 && java.security.MessageDigest.isEqual(cfg.local().laneKey, key);
    }

    /**
     * Attaches an inbound lane whose first record starts with a PIPE_LANE naming (pipe,
     * lane) with this session's key; false when the stream must be aborted without any
     * effect. Protocol violations close the session.
     */
    public boolean accept(Object c, long pipeId, long lane, CarrierInfo info) {
        if (port.closing() || !port.established()) return false;
        Pipe p = pipes.get(pipeId);
        if (p == null || p.in() == null || p.in().ended() || p.conn() == null || p.conn() != c) return false;
        if (!port.features().lanesIn()) {
            port.failLocal(new WireException(TransportError.FRAME_ENCODING_ERROR, FrameType.PIPE_LANE,
                    "PIPE_LANE without lanes in use", ""));
            return false;
        }
        if (lane == 0 || lane >= cfg.local().maxLanes || p.in().lane(lane) != null) {
            port.failLocal(WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "invalid lane", "pipe", pipeId, "value", lane));
            return false;
        }
        Pipe.InLane il = new Pipe.InLane(lane, false, true);
        p.in().add(il);
        return true;
    }

    /** Marks the lane shut; true when it was not shut yet (the caller then shuts the carrier). */
    static boolean shut(Pipe.OutLane l) {
        if (l.st.shut) return false;
        l.st.shut = true;
        return true;
    }

    /** The lane lifecycle of one outbound lane. */
    static final class LaneState {
        private final CarrierInfo info;
        private boolean shut;
        private boolean laneFirst;
        private boolean confirmed;
        private boolean refused;
        private boolean served;
        private boolean waiting;

        LaneState(CarrierInfo info, boolean confirmed) {
            this.info = info;
            this.confirmed = confirmed;
        }

        CarrierInfo info() {
            return info;
        }

        boolean shut() {
            return shut;
        }

        boolean laneFirst() {
            return laneFirst;
        }

        boolean confirmed() {
            return confirmed;
        }

        boolean refused() {
            return refused;
        }

        boolean served() {
            return served;
        }

        boolean waiting() {
            return waiting;
        }

    }

    /** The lane state of an outbound pipe. */
    static final class Out {
        private long next;
        private LaneDeadline pending;
        private final boolean offered;
        private boolean requested;
        private boolean refused;

        Out(boolean offered) {
            this.offered = offered;
        }

        long next() {
            return next;
        }

        void cancel(Pipe.OutLane lane) {
            if (pending != null && pending.lane == lane) cancel();
        }

        void cancel() {
            if (pending == null) return;
            pending.cancel();
            pending = null;
        }

        boolean offered() {
            return offered;
        }

        boolean requested() {
            return requested;
        }

        boolean refused() {
            return refused;
        }
    }
}
