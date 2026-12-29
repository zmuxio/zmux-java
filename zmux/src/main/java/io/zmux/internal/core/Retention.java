package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.VarInt;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * What a multipath session retains of sent frames until acknowledged: lane logs, acknowledgement, loss and
 * reinjection, the retransmit budget, redundant and idle copies, opportunistic reinjection and penalization, and the
 * credit copies of the redundant snapshot.
 */
final class Retention {
    /** What Retention asks of the rest of the path layer and the session. */
    interface Port {
        /** See {@link PathHealth}. */
        void abandonAcked(Pipe p);

        /** See {@link HoldSettle}: the peer acknowledged p's PIPE_STATUS seq. */
        void statusAcked(Pipe p, long seq);

        /** See {@link PathHealth}. */
        void abandonLost(Pipe p);

        boolean peerAttached(Pipe p);

        /** See {@link Tiers}. */
        boolean admits(Tiers.Gate g, Pipe p);
        boolean takes(Tiers.Gate g, Pipe p);

        /** See {@link Resume}. */
        long reinjectAllowance(Pipe p);
        void prefixResent(Pipe p, long bytes);

        /** See {@link PathScheduler}. */
        void refreshBindings(Tiers.Gate g);
        Pipe leavingTarget(Tiers.Gate g, Stream st, Pipe source);
        boolean canJudgeBindings(long now);
        boolean mayLeaveSlowPipe();
        long leaveAt(Pipe source, Pipe target, long ahead);
        long bindingDeadline();

        /** Whether the policy of st uses several pipes for one direction. */
        boolean spreads(Stream st);

        /** The scheduler's current queue-aware ETA, in nanoseconds. */
        long eta(Pipe p, long bytes);
        PathScheduler.Arrival arrival(Pipe p);

        /** The deadline of {@link #prefixTimers} may have changed. */
        void prefixRepairChanged();

        /** The usable capacity may have changed (quality floor). */
        void capacityChanged();

        /** See {@link Tiers}. */
        void checkTakeover();

        /** See {@link PathSession}. */
        void healthChanged(Pipe p);

        /** See {@link Probation}. */
        void endRevalidation(Pipe p);

        /** See {@link PathScheduler}. */
        Pipe fastestIn(Tiers.Gate g, int ti, long l, Pipe except);

        /** See {@link PathScheduler}. */
        boolean idleCopied(Stream st);

        /** See {@link PathHealth}. */
        void maybeRetire(Pipe p);

        /** The session clock. */
        long now();

        /** See {@link PathScheduler}. */
        boolean redundant(Stream st);

        /** See {@link Tiers}. */
        void statusLost(Pipe p, long seq);

        /** See {@link PathHealth}. */
        long tSuspect(Pipe p);
    }

    static final long IDLE_COPY_MIN = Time.SECOND;
    /** A pipe with more than so many times the rate of another is much faster. */
    static final int MUCH_FASTER = 2;

    private boolean deferredControls;
    private final Port port;
    private final CoreConfig cfg;
    private final SessionStats stats;
    private final AckEngine ack;
    private final ConnFlow conn;
    private final ControlQueue ctl;
    private final StreamScheduler sched;
    private final Lanes lanes;
    private final Lifecycle life;
    private final PipeTable pipes;
    private final StreamsView streams;
    private final PathMetrics metrics;
    private final CopyBudget copyBudget;
    private final PathHealth health;
    private long retained;
    /** The latest MAX_DATA is copied with the redundant snapshot. */
    private boolean copyMaxData;
    /** Stream directions whose latest MAX_STREAM_DATA is copied with the redundant snapshot. */
    private final TreeMap<Long, Stream> copyMsd = new TreeMap<>();
    private final OwnerQueue<CopyRec> copies = new OwnerQueue<>();
    /** Streams with an outstanding original range. Their first log entry owns the next prefix. */
    private final OwnerQueue<Stream> prefixWatch = new OwnerQueue<>();
    private final HashSet<Pipe> prefixReady = new HashSet<>();
    private final OwnerQueue<Retained> repairFlight = new OwnerQueue<>();
    /** The queued copies of directions that leave slow pipes. */
    private final OwnerQueue<Leaving> leaving = new OwnerQueue<>();
    /** Directions may leave a slow pipe: looked at with the next pass of the prefix timers. */
    private boolean checkLeaving;
    /** When the first unacknowledged byte of another direction is overdue on its pipe: a reason to look as well. */
    private long nextOverdue = Time.NEVER;
    /** Next crossing of the rate and arrival bounds if a prefix misses its confirmation deadline. */
    private long leavingAt = Time.NEVER;
    /** One is, and no pipe takes a copy of it: every acknowledgement may change what the pipes have shown. */
    private boolean overdue;
    // A copy and three intrusive links, including object headers and alignment.
    static final long COPY_CHARGE = 256;

    Retention(CoreConfig cfg, SessionStats stats, AckEngine ack, ConnFlow conn, ControlQueue ctl, StreamScheduler sched, Lanes lanes,
              Lifecycle life, PipeTable pipes, StreamsView streams, PathMetrics metrics, CopyBudget copyBudget, PathHealth health, Port port) {
        this.port = port;
        this.cfg = cfg;
        this.stats = stats;
        this.ack = ack;
        this.conn = conn;
        this.ctl = ctl;
        this.sched = sched;
        this.lanes = lanes;
        this.life = life;
        this.pipes = pipes;
        this.streams = streams;
        this.metrics = metrics;
        this.copyBudget = copyBudget;
        this.health = health;
    }

    /** Copies the limits sent while the window was the bottleneck into the redundant snapshot's record (6.5). */
    void writeCreditCopies(RecordWriter w) {
        if (copyMaxData) {
            long v = conn.advertised();
            if (w.copiedFrame(1 + VarInt.length(v), true, bb -> FrameEncoder.maxData(bb, v))) copyMaxData = false;
        }
        for (var it = copyMsd.values().iterator(); it.hasNext(); ) {
            Stream st = it.next();
            long id = st.id, v = st.rcv.adv();
            if (w.copiedFrame(1 + VarInt.length(id) + VarInt.length(v), true, bb -> FrameEncoder.maxStreamData(bb, id, v))) it.remove();
        }
    }

    /** A MAX_DATA went out; peerWaiting: the window was the bottleneck. */
    void maxDataSent(boolean peerWaiting) {
        if (peerWaiting) copyMaxData = true;
    }

    /** A MAX_STREAM_DATA of st went out; peerWaiting: the window was the bottleneck. */
    void maxStreamDataSent(Stream st, boolean peerWaiting) {
        if (peerWaiting) copyMsd.putIfAbsent(st.id, st);
    }

    /** Moves the logged frames of a batch into the lane's log. */
    void retainBatch(WriteHandoff w, Batch b, Pipe p, Pipe.OutLane ol, long start) {
        if (w.descs.isEmpty()) return;
        long[] ends = new long[b.messageCount()];
        long pos = start;
        for (int i = 0; i < b.messageCount(); i++) {
            pos += Batch.positionBytes(b.recordSize(i));
            ends[i] = pos;
        }
        long now = port.now();
        Confirmation confirmation = null;
        for (int i = 0; i < w.descs.size(); i++) {
            int rec = w.recordOf(i);
            long end = rec < ends.length ? ends[rec] : pos;
            FrameDesc d = w.descs.get(i);
            boolean originalRange = d.originalStream() && d.n() != 0;
            if (originalRange && confirmation == null) {
                long halfRtt = metrics.srtt(p) / 2;
                long feedback = Time.add(halfRtt, Time.add(Math.min(metrics.deviation(p), halfRtt), ack.peerDelay()));
                confirmation = new Confirmation(port.arrival(p), feedback, p.out().snd.so() - ol.tx.pos());
            }
            Retained e = new Retained(end, d, now, originalRange ? confirmation : null);
            ol.log.add(e);
            if (d.kind() != FrameDesc.Kind.STREAM || d.n() == 0) continue;
            Stream st = streams.get(d.id());
            if (st == null) continue;
            StreamSlot slot = st.snd.mp().ret;
            if (originalRange) {
                e.index(p, slot.originals, null);
                prefixWatch.add(slot.watched);
            } else {
                e.index(null, slot.resent, d.prefixRepair() ? repairFlight : null);
            }
        }
        for (FrameDesc d : w.descs) {
            if (d.prefixRepair() && d.val() > 0) {
                Pipe source = pipes.get(d.val() - 1);
                if (source != null) penalize(source);
            }
        }
        w.descs.clear();
    }

    /**
     * What all original ranges of a batch share: the handoff estimate, and how far the send order of the pipe is ahead of
     * the lane's positions.
     */
    record Confirmation(PathScheduler.Arrival arrival, long feedback, long orderBase) {
        long due(long sent, long bytes) {
            return Time.add(sent, Time.add(arrival.nanos(bytes), feedback));
        }
    }

    /** Pops the entries a lane acknowledgement covers. */
    void ackLog(Pipe.OutLane ol, long pos) {
        boolean full = ol.log.room() == 0;
        for (Retained first; (first = ol.log.first()) != null && first.end <= pos; ) {
            ol.log.removeFirst();
            if (first.reinjected() && first.d.kind() != FrameDesc.Kind.STREAM) cancelRepair(first.d);
            acked(first.d);
        }
        if (full && ol.log.room() != 0) ol.requestWrite();
    }

    /** Marks the unacknowledged information of a pipe for sending again, once until recovery. */
    void reinjectPipe(Pipe p) {
        if (p.out() == null) return;
        boolean any = false;
        boolean repair = life.closeWait() && PathHealth.unackedStream(p);
        for (Pipe.OutLane ol : p.out().lanes) {
            for (Retained e : ol.log) {
                if (!e.reinject()) continue;
                any = true;
                lost(e.d);
            }
        }
        if (any) {
            subtractLive(p);
            stats.reinjection();
            if (repair) life.laneAdvanced(port.now());
            checkLeaving();
        }
        pipes.wakeWriters();
    }

    /** A late ACK can restore a suspect pipe after its stream data went
     * to another pipe. Check delivery independently of pipe state. */
    boolean replacedStreamCopies(Pipe p) {
        boolean replaced = false;
        for (var lane : p.out().lanes) {
            for (Retained entry : lane.log) {
                FrameDesc d = entry.d;
                if (d.kind() != FrameDesc.Kind.STREAM && d.kind() != FrameDesc.Kind.RESET) continue;
                replaced = true;
                Stream st = streams.get(d.id());
                if (st == null || !st.hasSend || st.snd.state() == Stream.SEND_DATA_RECVD
                        || st.snd.state() == Stream.SEND_RESET_RECVD) continue;
                PathStreamState m = st.snd.mps();
                if (m == null || d.kind() == FrameDesc.Kind.RESET || (d.fin() && !m.ret.finAcked)
                        || m.ret.history.unacknowledged(d.off(), d.off() + d.n()) != 0) return false;
            }
        }
        return replaced;
    }

    static boolean active(Pipe p) {
        return p.out() != null && p.mp() != null && p.mp().out() == Attach.OUT_ACTIVE
                && (p.mp().topologyExcluded() & Action.DIR_OUT) == 0;
    }

    /** Re-arm the log without treating an already dispatched prefix as a queued copy. */
    void restoreRetained(Pipe p) {
        if (!active(p)) return;
        for (var lane : p.out().lanes) {
            for (var entry : lane.log) {
                if (!entry.reinjected()) continue;
                entry.restore();
                cancelRepair(entry.d);
            }
        }
        checkLeaving();
    }

    /** Subtract surviving copies by byte range. FIN has independent coverage. */
    private void subtractLive(Pipe lost) {
        boolean alternative = false;
        for (Pipe p : pipes.all()) {
            if (p == lost || p.out() == null || p.mp() == null) continue;
            alternative |= active(p) && !p.held();
            for (var lane : p.out().lanes) {
                for (var entry : lane.log) if (!entry.reinjected()) cancelRepair(entry.d);
            }
        }
        // A suspect carrier can still write control. Keep its repeats in
        // the log until a different carrier is available.
        if (lost != null && !alternative && (lost.mp().out() == Attach.OUT_SUSPECT
                || (lost.mp().out() == Attach.OUT_ACTIVE && !active(lost)))) {
            for (var lane : lost.out().lanes) {
                for (var entry : lane.log) {
                    if (!entry.reinjected() || entry.d.kind() == FrameDesc.Kind.STREAM) continue;
                    cancelRepair(entry.d);
                    entry.deferControl();
                    deferredControls = true;
                }
            }
        }
    }

    boolean controlsReady(Pipe p) {
        return deferredControls && active(p) && !p.held();
    }

    void resumeControls() {
        deferredControls = false;
        for (Pipe p : pipes.all()) {
            if (p.out() == null || active(p)) continue;
            for (var lane : p.out().lanes) {
                for (var entry : lane.log) {
                    if (entry.resumeControl()) lost(entry.d);
                }
            }
        }
        subtractLive(null);
    }

    private void cancelRepair(FrameDesc d) {
        Stream st = streams.get(d.id());
        switch (d.kind()) {
            case STREAM -> {
                if (st == null || !st.hasSend || st.snd.mps() == null) return;
                var slot = st.snd.mps().ret;
                if (slot.history.resendBytes() == 0 && !slot.finResend) return;
                slot.resent(d.off(), d.n(), d.fin());
                if (!st.sendable()) sched.remove(st);
            }
            case RESET -> {
                if (st != null && st.snd.resetSent()) ControlQueue.done(st, ControlQueue.RESET);
            }
            case STOP -> {
                if (st != null && st.rcv.stopSent()) ControlQueue.done(st, ControlQueue.STOP);
            }
            case PRIORITY -> {
                if (st != null && StreamSend.currentPriority(st, d.val())) ControlQueue.done(st, ControlQueue.PRIORITY);
            }
            case MAX_DATA -> {
                if (conn.advertised() == d.val()) ctl.forceMaxDataDone();
            }
            case MAX_STREAM_DATA -> {
                if (st != null && st.rcv.adv() == d.val()) StreamRecv.cancelMaxStreamDataRepeat(st);
            }
            case MAX_STREAMS -> {
                int t = Stream.typeIndex(d.bidi());
                if (streams.remoteLimit(t) == d.val()) ctl.maxStreamsDone(t);
            }
            case DATA_BLOCKED -> {
                if (conn.sendMax() == d.val()) ctl.dataBlockedDone();
            }
            case STREAM_DATA_BLOCKED -> {
                if (st != null && st.snd.maxData() == d.val()) ControlQueue.done(st, ControlQueue.BLOCKED);
            }
            case STREAMS_BLOCKED -> {
                int t = Stream.typeIndex(d.bidi());
                if (streams.localLimit(t) == d.val()) ctl.streamsBlockedDone(t);
            }
            case GOAWAY -> {
                if (life.sentWater(0) == d.off() && life.sentWater(1) == d.n()) ctl.goAwayDone();
            }
            case STATUS -> {
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null) p.mp().tier.statusQ().removeIf(r -> r[0] == d.val());
            }
            case ABANDON -> {
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null) health.cancelAbandonRepeat(p);
            }
        }
        if (st != null) ctl.settle(st);
    }

    /** Count actual repair handoffs once, even with overlapping lost copies. */
    void resent(Stream st, long start, long bytes) {
        stats.reinjected(bytes);
        long end = start + bytes;
        while (start < end) {
            // Probe all cursors before scanning an unrelated pipe's history.
            long next = chargeResend(st.id, start, end, false);
            if (next == start) next = chargeResend(st.id, start, end, true);
            if (next == start) return;
            start = next;
        }
    }

    private long chargeResend(long id, long start, long end, boolean scan) {
        for (Pipe p : pipes.all()) {
            if (p.out() == null || active(p)) continue;
            for (var lane : p.out().lanes) {
                long next = lane.log.resendEnd(id, start, end, scan);
                if (next > start) {
                    p.mp().ret.reinjectedBytes += next - start;
                    return next;
                }
            }
        }
        return start;
    }

    /** The acknowledgement of one frame. */
    void acked(FrameDesc d) {
        switch (d.kind()) {
            case STREAM -> {
                Stream st = streams.get(d.id());
                if (st == null || !st.hasSend || st.snd.state() == Stream.SEND_DATA_RECVD
                        || st.snd.state() == Stream.SEND_RESET_RECVD) return;
                PathStreamState m = st.snd.mp();
                if (d.n() > 0) {
                    long before = m.ret.history.acknowledged();
                    long payload = m.ret.history.applicationAcked();
                    long end = Math.min(st.snd.sent(), d.off() + d.n());
                    m.ret.history.acknowledge(d.off(), end, st.snd.preLen());
                    long acked = m.ret.history.acknowledged() - before;
                    conn.acknowledged(acked - (m.ret.history.applicationAcked() - payload));
                    if (acked != 0 && d.off() > m.ret.history.prefix()) {
                        st.snd.q().gaps(conn, d.off(), end);
                    }
                    unretain(acked);
                }
                if (d.fin()) {
                    m.ret.finAcked = true;
                    m.ret.finResend = false;
                }
                if (d.off() == 0 && m.openingPipe() != null) {
                    m.openingAcked();
                    pipes.wakeWriters(); // its datagrams go by the usual rule now
                }
                streamAckProgress(st);
            }
            case RESET -> {
                Stream st = streams.get(d.id());
                if (st != null && st.hasSend && st.snd.resetSent() && st.snd.state() != Stream.SEND_RESET_RECVD) {
                    destroyCopies(st.snd.mp().ret.copies);
                    st.snd.mp().ret.resetAcked = true;
                    streamAckProgress(st);
                }
            }
            case PRIORITY -> {
                Stream st = streams.get(d.id());
                if (st != null) StreamSend.priorityAcked(st, d.val());
            }
            case ABANDON -> {
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null) port.abandonAcked(p);
            }
            case STATUS -> {
                // The peer applied the request, a local hold included; the acknowledgement may come on another pipe's lane.
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null && !p.mp().health.retired()) port.statusAcked(p, d.val());
            }
            default -> { }
        }
    }

    /** Releases acknowledged bytes and finishes the part. */
    void streamAckProgress(Stream st) {
        StreamSend.SendPart sp = st.snd;
        PathStreamState m = sp.mps();
        long pre = m.ret.history.prefix();
        if (pre > sp.queueBase()) {
            streams.releaseAcked(st, Math.min(pre, sp.queueEnd()));
        }
        reclaimCopies(m.ret.copies);
        if (m.ret.advanceOriginals(pre)) checkLeaving();
        long end = sp.reset() ? sp.resetRel() : sp.queueEnd();
        if (sp.reset() && m.ret.resetAcked && pre >= end) streams.sendTerminal(st, Stream.SEND_RESET_RECVD);
        if (!sp.reset() && sp.finSent() && m.ret.finAcked && pre >= end) streams.sendTerminal(st, Stream.SEND_DATA_RECVD);
    }

    /** Turns one frame's information into pending sending. */
    void lost(FrameDesc d) {
        switch (d.kind()) {
            case STREAM -> {
                Stream st = streams.get(d.id());
                if (st == null || !st.hasSend) return;
                StreamSend.SendPart sp = st.snd;
                if (sp.state() == Stream.SEND_DATA_RECVD || sp.state() == Stream.SEND_RESET_RECVD) return;
                PathStreamState m = sp.mp();
                long lo = d.off(), hi = d.off() + d.n();
                if (sp.reset()) hi = Math.min(hi, sp.resetRel());
                endLeaving(st); // the loss owns the bytes
                m.ret.lose(lo, Math.min(hi, sp.sent()));
                if (d.fin() && !m.ret.finAcked && !sp.reset()) m.ret.finResend = true;
                sched.ensure(st);
            }
            case RESET -> {
                Stream st = streams.get(d.id());
                if (st != null && st.hasSend && st.snd.reset() && !st.snd.mp().ret.resetAcked && st.snd.state() != Stream.SEND_RESET_RECVD) ctl.stream(st, ControlQueue.RESET);
            }
            case STOP -> {
                Stream st = streams.get(d.id());
                if (st != null && st.hasRecv && st.rcv.stopped() && st.rcv.state() != Stream.RECV_DATA_READ
                        && st.rcv.state() != Stream.RECV_RESET_READ) {
                    ctl.stream(st, ControlQueue.STOP);
                }
            }
            case MAX_DATA -> ctl.forceMaxData();
            case MAX_STREAM_DATA -> {
                Stream st = streams.get(d.id());
                if (st != null && st.hasRecv && st.rcv.state() == Stream.RECV_RECV) {
                    StreamRecv.forceMaxStreamData(st);
                    ctl.stream(st, ControlQueue.MAX_STREAM_DATA);
                }
            }
            case MAX_STREAMS -> ctl.wantMaxStreams(Stream.typeIndex(d.bidi()));
            case DATA_BLOCKED -> {
                if (conn.blockedAtLimit()) ctl.wantDataBlocked();
            }
            case STREAM_DATA_BLOCKED -> {
                Stream st = streams.get(d.id());
                if (st != null && st.snd.blocked() == st.snd.maxData() + 1) ctl.stream(st, ControlQueue.BLOCKED);
            }
            case STREAMS_BLOCKED -> {
                int t = Stream.typeIndex(d.bidi());
                if (streams.streamsBlockedAtLimit(t)) ctl.wantStreamsBlocked(t);
            }
            case GOAWAY -> {
                if (life.goAwaySent()) ctl.wantGoAway();
            }
            case PRIORITY -> {
                Stream st = streams.get(d.id());
                if (st != null && StreamSend.priorityOwed(st)) ctl.stream(st, ControlQueue.PRIORITY);
            }
            case STATUS -> {
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null && !p.mp().health.retired()) port.statusLost(p, d.val());
            }
            case ABANDON -> {
                Pipe p = pipes.get(d.id());
                if (p != null && p.mp() != null) port.abandonLost(p);
            }
        }
        pipes.wakeWriters();
    }

    /**
     * Bounds the retained unacknowledged stream data: four times the summed delivery rate
     * times (smoothed RTT + the peer's ack delay) of the live outbound pipes, at least 1 MiB.
     * This is logical flight. Only a new physical allocation needs a grant.
     */
    long retransmitBudget() {
        double sum = 0;
        long pd = ack != null ? ack.peerDelay() : 25 * Time.MILLISECOND;
        for (Pipe p : pipes.all()) {
            Attach a = p.mp();
            if (a == null || p.out() == null || a.handshaking() || !a.liveOut()) continue;
            sum += p.out().snd.re().value() * (a.rtt().smoothed() + pd) / 1e9;
        }
        long b = (long) (4 * sum);
        return Math.max(b, 1L << 20);
    }

    boolean pipeIdle(Pipe p) {
        Attach a = p.mp();
        long quiet = Time.sub(port.now(), a.link.lastAdvance());
        return !a.link.unacked() && quiet >= IDLE_COPY_MIN && quiet >= port.tSuspect(p);
    }

    long copyBound() {
        return Math.max(cfg.spreadChunk(), retransmitBudget() / 64);
    }

    long copyLeft(CopyRec c) {
        Stream st = c.st;
        if (st.discarded || !st.hasSend
                || st.snd.state() == Stream.SEND_DATA_RECVD || st.snd.state() == Stream.SEND_RESET_RECVD) return 0;
        StreamSend.SendPart sp = st.snd;
        long end = sp.reset() ? Math.min(c.end, sp.resetRel()) : c.end;
        long lo = c.off;
        if (sp.mps() != null) lo = Math.max(lo, sp.mps().ret.history.prefix());
        if (lo >= end) return c.fin && sp.mps() != null && !sp.mps().ret.finAcked && !sp.reset() ? 1 : 0;
        return end - lo;
    }

    long copiesOutstanding() {
        long total = reclaimCopies(copies);
        for (var link = repairFlight.first(); link != null; ) {
            Retained entry = link.value();
            link = link.next();
            Stream st = streams.get(entry.d.id());
            long n = st == null || st.discarded || st.snd.reset() ? 0
                    : st.snd.mp().ret.history.unacknowledged(entry.d.off(), entry.d.off() + entry.d.n());
            if (n == 0) entry.settleCopy();
            else total += n;
        }
        for (var link = leaving.first(); link != null; link = link.next()) {
            Leaving run = link.value();
            total += run.st.snd.mp().ret.history.unacknowledged(run.at, run.end);
        }
        return total;
    }

    private long copyRoom() { return Math.max(0, copyBound() - copiesOutstanding()); }

    private long reclaimCopies(OwnerQueue<CopyRec> queue) {
        long sum = 0;
        for (var link = queue.first(); link != null; ) {
            CopyRec c = link.value();
            link = link.next();
            long n = copyLeft(c);
            if (n == 0) retireCopy(c);
            else sum += n;
        }
        return sum;
    }

    private void retireCopy(CopyRec c) {
        c.pending.remove();
        c.stream.remove();
        c.account.remove();
        conn.releaseOptional(COPY_CHARGE);
    }

    private void destroyCopies(OwnerQueue<CopyRec> queue) {
        while (queue.first() != null) retireCopy(queue.first().value());
    }

    void discarded(Stream st) {
        copyMsd.remove(st.id);
        if (st.hasSend && st.snd.mps() != null) {
            StreamSlot slot = st.snd.mps().ret;
            slot.clearOriginals();
            slot.clearResent();
            slot.clearLeaving();
            destroyCopies(slot.copies);
        }
    }

    void close() {
        unretain(retained);
        destroyCopies(copies);
        copyMsd.clear();
        while (prefixWatch.first() != null) prefixWatch.first().value().snd.mp().ret.clearOriginals();
        while (repairFlight.first() != null) repairFlight.first().value().forget();
        while (leaving.first() != null) leaving.first().value().st.snd.mp().ret.clearLeaving();
        prefixReady.clear();
    }

    /** Queues a copy after new data [off, off+n) of st went on the decision's pipe. */
    void copyChunk(PathScheduler.Decision d, RecordWriter w, Stream st, long off, long n, boolean fin) {
        Pipe p = d.p();
        Attach a = p.mp();
        copyBudget.original(port.now(), n);
        if (cfg.copyPolicy().maxCopies() == 1) return;
        if (w.firstNewData()) {
            if (pipeIdle(p)) a.ret.idleArm = cfg.spreadChunk();
        }
        long idle = Math.min(a.ret.idleArm, n);
        a.ret.idleArm -= idle;
        long end = off + n;
        if (!port.redundant(st)) { // a redundant stream copies the whole chunk
            if (idle <= 0 || !port.idleCopied(st)) return;
            end = off + idle;
            fin = fin && idle == n;
        }
        Tiers.Gate g = d.g();
        if (d.tier() < 0 || d.tier() > g.last()) return;
        Pipe target = port.fastestIn(g, d.tier(), end - off, p);
        boolean self = false;
        if (target == null) {
            if (!port.redundant(st) || copyLaneOf(p) == null) return;
            target = p;
            self = true;
        }
        long bytes = Math.max(1, end - off);
        if (bytes > copyBound() - copiesOutstanding() || copyBudget.remaining(port.now()) < end - off) return;
        OwnerQueue<CopyRec> queue = self ? a.ret.selfCopyQ : target.mp().ret.copyQ;
        if (queueCopy(st, off, end, fin, queue)) pipes.wake(target);
    }

    boolean queueCopy(Stream st, long off, long end, boolean fin, OwnerQueue<CopyRec> queue) {
        if (!conn.reserveOptional(COPY_CHARGE)) return false;
        CopyRec c;
        try {
            c = new CopyRec(st, off, end, fin);
            st.snd.mp().ret.copies.add(c.stream);
            copies.add(c.account);
            queue.add(c.pending);
        } catch (RuntimeException | Error failure) {
            conn.releaseOptional(COPY_CHARGE);
            throw failure;
        }
        return true;
    }

    /** Writes the copies of queue q ahead of p's other stream data; all are dropped when p is not eligible. */
    void writeCopies(PathScheduler.Decision d, RecordWriter w, OwnerQueue<CopyRec> q) {
        Pipe p = d.p();
        if (q.isEmpty()) return;
        if (d.g() == null || !port.admits(d.g(), p)) {
            dropCopies(p);
            return;
        }
        while (!q.isEmpty() && w.dataRoom() != 0) {
            CopyRec c = q.first().value();
            if (copyLeft(c) == 0) {
                retireCopy(c);
                continue;
            }
            Stream st = c.st;
            StreamSend.SendPart sp = st.snd;
            long start = Math.max(c.off, sp.queueBase());
            if (sp.mps() != null) start = Math.max(start, sp.mps().ret.history.prefix());
            if (start < sp.preLen()) start = 0;
            long end = Math.min(c.end, sp.queueEnd());
            if (sp.reset()) end = Math.min(end, sp.resetRel());
            boolean fin = sp.mp().ret.finOwed(sp, end);
            if (start > end) start = end;
            long n = end - start;
            int room = w.streamRoom(FrameEncoder.streamHeaderLength(st.id, start, (int) n, true));
            if (room <= 0) return;
            if (n > room) {
                n = room;
                fin = false;
            }
            SendQueue.Peek fragment = null;
            if (n > 0) {
                // [start, end) lies within the queue (end is capped at its end above).
                fragment = java.util.Objects.requireNonNull(sp.q().peek(start, (int) n), "copy range outside the send queue");
                if (fragment.data().remaining() < n) fin = false;
                n = fragment.data().remaining();
            }
            if (n == 0 && !fin) {
                retireCopy(c);
                continue;
            }
            if (copyBudget.remaining(port.now()) < n) {
                retireCopy(c);
                continue;
            }
            if (!w.stream(st, start, fragment, fin, false)) return;
            copyBudget.copy(port.now(), n);
            var copy = FrameDesc.copy(st.id, start, n, fin);
            w.logFrame(copy);
            cancelRepair(copy);
            st.payloadSent(start, n);
            w.spendData(n);

            stats.redundant(n);
            if (w.pipe() != null && w.pipe().mp() != null) w.pipe().mp().ret.redundantBytes += n;
            if (start + n >= end) {
                c.pending.remove();
            } else {
                c.off = start + n;
            }
        }
    }

    void dropCopies(Pipe p) {
        Attach a = p.mp();
        destroyCopies(a.ret.copyQ);
        destroyCopies(a.ret.selfCopyQ);
    }

    /** p became suspect, failed or started draining: its queued copies, idle copy and revalidation end. */
    void unsettle(Pipe p) {
        if (p.mp() == null) return;
        dropCopies(p);
        p.mp().ret.idleArm = 0;
        port.endRevalidation(p);
    }

    /** p's copy lane: the lowest-numbered confirmed lane above 0 with no bound stream direction. */
    Pipe.OutLane copyLaneOf(Pipe p) {
        Slot r = p.mp().ret;
        if (!p.out().lo.offered() || lanes.limit() <= 1) return null;
        Pipe.OutLane c = r.copyLane;
        if (c != null && !c.st.refused() && !c.st.shut() && p.out().lanes.contains(c)) return c;
        r.copyLane = null;
        for (int i = 1; i < p.out().lanes.size(); i++) {
            Pipe.OutLane x = p.out().lanes.get(i);
            if (x.st.confirmed() && !x.st.refused() && !x.st.shut() && x.bound.isEmpty()) {
                r.copyLane = x;
                return x;
            }
        }
        lanes.want(p);
        return null;
    }

    /** Whether the stream credit of a listed direction holds its new data back. */
    static boolean streamBlocked(Stream st) {
        StreamSend.SendPart sp = st.snd;
        if (st.discarded || !st.hasSend || sp.reset() || !st.idSet || sp.sendEnd() <= Math.max(sp.sent(), sp.queueBase())) return false;
        return sp.sent() >= sp.maxData();
    }

    private boolean connBlocked() {
        return conn.sent() >= conn.sendMax() && !sched.isEmpty();
    }

    boolean hasPrefixWork() {
        return !prefixWatch.isEmpty();
    }

    boolean prefixReady(Pipe p) { return hasPrefixWork() && prefixReady.contains(p); }

    void eachAwaitingAck(Consumer<Stream> visitor) {
        for (var link = prefixWatch.first(); link != null; link = link.next()) {
            if (!StreamScheduler.contains(link.value())) visitor.accept(link.value());
        }
    }

    /** Has the directions looked at that may leave a slow pipe. */
    void checkLeaving() {
        checkLeaving = true;
        port.prefixRepairChanged();
    }

    /** A pipe's data was acknowledged further. */
    void acknowledged() {
        if (overdue || leavingAt != Time.NEVER) checkLeaving();
    }

    /** An affinity direction is bound to another pipe now, which may have no other reason to write. */
    void moved(Stream st) {
        endLeaving(st);
        checkLeaving();
        pipes.wakeWriters();
    }

    /** No copies of st wait any more, sent or not: what is left may leave again. */
    void endLeaving(Stream st) {
        StreamSlot slot = st.snd.mp().ret;
        if (slot.leaving == null) return;
        slot.clearLeaving();
        checkLeaving();
    }

    /** Copies of n bytes up to end went on p. */
    void leavingSent(Pipe p, Stream st, long end, long n) {
        opportunisticSent(p, n);
        Leaving run = st.snd.mp().ret.leaving;
        run.at = end;
        if (end >= run.end) endLeaving(st);
    }

    private void leaveSlowPipes(Tiers.Gate gate) {
        checkLeaving = false;
        leavingAt = Time.NEVER;
        for (var link = prefixWatch.first(); link != null; link = link.next()) leaveSlow(gate, link.value());
    }

    /**
     * Lets a direction leave the pipes that its own is much faster than at once: what they still hold of it, and the
     * faster pipe would deliver earlier, goes out once more there, and its new data follows. A policy that spreads uses
     * slow pipes on purpose: a direction leaves them only while its credit lets it send no useful piece of new data.
     */
    private void leaveSlow(Tiers.Gate gate, Stream st) {
        StreamSend.SendPart sp = st.snd;
        StreamSlot slot = sp.mp().ret;
        if (st.discarded || sp.cancelled() || sp.reset() || slot.leaving != null || slot.history.resendBytes() != 0) return;
        boolean creditStalled = st.unsent() != 0 && !sendsUsefulPiece(st);
        if (port.spreads(st) && st.unsent() != 0 && !creditStalled) return;
        Pipe target = null, destination = null;
        long now = port.now();
        long start = 0, end = 0; // one contiguous run of what was not sent twice yet
        long pos = 0; // everything below is looked at
        long once = 0; // nothing from pos to here was sent twice
        Pipe source = null;

        for (var link = slot.originals.first(); link != null; link = link.next()) {
            Retained e = link.value();
            long from = Math.max(pos, e.d.off()), to = e.d.off() + e.d.n();
            if (end != 0 && from != end) break;
            if (e.source() != source) {
                source = e.source();
                target = port.leavingTarget(gate, st, source);
            }
            int state = source.mp().out();
            if (target == null || (state != Attach.OUT_ACTIVE && state != Attach.OUT_DRAINING)
                    || slot.resentEnd(from) >= to || overlapsCopy(st, e.d.off(), to)) continue;
            long due = port.leaveAt(source, target, e.order() - Math.min(e.order(), source.out().snd.cum()));
            if (due > now) {
                if (creditStalled) leavingAt = Math.min(leavingAt, due);
                continue;
            }
            if (end != 0 && destination != target) break;
            destination = target;
            while ((from = slot.history.nextUnacknowledged(from, to)) < to) {
                if (from >= once) {
                    long twice = slot.resentEnd(from);
                    if (twice > from) {
                        from = twice;
                        continue;
                    }
                    once = slot.nextResent(from);
                }
                if (end == 0) start = from;
                else if (from != end) break;
                from = end = slot.history.unacknowledgedEnd(from, Math.min(to, once));
            }
            pos = from;
        }
        if (end == 0) return;
        slot.leaving = new Leaving(st, destination, start, end);
        leaving.add(slot.leaving.link);
        sched.ensure(st);
        pipes.wakeWriters();
    }

    /** Whether the credit covers a spread chunk of the direction's new data, or all of a shorter rest. */
    private boolean sendsUsefulPiece(Stream st) {
        long unsent = st.unsent();
        return unsent != 0 && Math.min(st.snd.maxData() - st.snd.sent(), conn.room()) >= Math.min(unsent, cfg.spreadChunk());
    }

    /** Computes the owner deadline, or at expiry wakes only the writer selected for the exact range. */
    long prefixTimers(Tiers.Gate gate, boolean apply) {
        prefixReady.clear();
        if (!hasPrefixWork() || gate == null) return Time.NEVER;
        long now = port.now();
        checkLeaving |= now >= nextOverdue || (overdue && now >= leavingAt);
        if (!apply && checkLeaving && port.canJudgeBindings(now)) return now;
        if (checkLeaving && !port.mayLeaveSlowPipe()) {
            checkLeaving = false;
            leavingAt = Time.NEVER;
        }
        if (apply) {
            port.refreshBindings(gate);
            if (checkLeaving) leaveSlowPipes(gate);
        } else if (checkLeaving) {
            return now;
        }
        long next = Time.NEVER;
        overdue = false;
        long room = copyRoom();
        for (Prefix head : prefixes()) {
            Prefix range = head.limitedBy(room);
            Retained e = range.entry;
            Pipe dest = prefixDestination(gate, range, now);
            if (dest == null || range.bytes() > room || overlapsCopy(range.stream, range.start, range.end)) {
                e.targetRepair(null);
                long due = Math.min(e.repairDue(), e.confirmation.due(e.sent, range.bytes()));
                if (due > now) next = Math.min(next, due);
                else overdue = true;
                continue;
            }
            if (now < e.repairDue()) {
                next = Math.min(next, e.repairDue());
            } else if (apply) {
                e.targetRepair(dest);
                prefixReady.add(dest);
                pipes.wake(dest);
            } else if (e.repairTarget() == dest) {
                prefixReady.add(dest);
            } else {
                next = Math.min(next, e.repairDue());
            }
        }
        nextOverdue = next;
        return Math.min(next, Math.min(overdue ? leavingAt : Time.NEVER, port.bindingDeadline()));
    }

    void opportunistic(Tiers.Gate gate, RecordWriter w, Pipe dest) {
        if (gate == null || !prefixReady(dest) || w.dataRoom() == 0) return;
        long now = port.now();
        long copyRoom = copyRoom();
        for (Prefix head : prefixes()) {
            if (!w.historyRoom() || w.dataRoom() == 0) return;
            Prefix range = head.limitedBy(copyRoom);
            Retained e = range.entry;
            if (e.repairTarget() != dest || e.repairDue() > now || prefixDestination(gate, range, now) != dest) continue;
            long n = range.bytes();
            if (n > copyRoom || overlapsCopy(range.stream, range.start, range.end)) continue;
            Stream st = range.stream;
            var sp = st.snd;
            int room = w.streamRoom(FrameEncoder.streamHeaderLength(st.id, range.start, (int) n, true));
            if (room <= 0 || (range.start < sp.preLen() && range.start + Math.min(room, n) < sp.preLen())) return;
            long limit = Math.min(n, room);
            n = 0;
            boolean fin = false;
            while (n < limit) {
                long offset = range.start + n;
                SendQueue.Peek pk = sp.q().peek(offset, (int) (limit - n));
                if (pk == null) break;
                long next = n + pk.data().remaining();
                boolean last = sp.mp().ret.finOwed(sp, range.start + next);
                if (!w.stream(st, offset, pk, last, false)) break;
                n = next;
                fin = last;
            }
            if (n == 0) return;
            Pipe penalized = streamBlocked(st) || (connBlocked() && sp.sendEnd() > sp.sent()) ? e.source() : null;
            w.logFrame(FrameDesc.prefixRepair(st.id, range.start, n, fin, penalized));
            if (fin) sp.mp().ret.finResendDone();
            st.payloadSent(range.start, n);
            w.spendData(n);
            e.repaired(range.start + n, range.end);
            copyRoom -= n;
            opportunisticSent(dest, n);
        }
    }

    private record Prefix(Retained entry, Stream stream, long start, long end) {
        long bytes() { return end - start; }

        Prefix limitedBy(long budget) {
            long limit = Math.min(end, start + budget);
            if (budget == 0 || limit < stream.snd.preLen() || limit == end) return this;
            return new Prefix(entry, stream, start, limit);
        }
    }

    private void opportunisticSent(Pipe dest, long n) {
        stats.opportunistic(n);
        dest.mp().ret.oppBytes += n;
        port.prefixResent(dest, n);
    }

    /** Whether a redundant copy of some of [start, end) is queued or in flight. */
    private boolean overlapsCopy(Stream st, long start, long end) {
        for (var link = st.snd.mp().ret.copies.first(); link != null; link = link.next()) {
            var copy = link.value();
            if (copy.off < end && copy.end > start && copyLeft(copy) != 0) return true;
        }
        return false;
    }

    /** Each live stream contributes only its oldest outstanding original. */
    private ArrayList<Prefix> prefixes() {
        var ranges = new ArrayList<Prefix>();
        for (var link = prefixWatch.first(); link != null; ) {
            Stream st = link.value();
            var slot = st.snd.mp().ret;
            link = link.next();
            if (st.discarded || st.snd.cancelled() || st.snd.reset()) {
                slot.clearOriginals();
                slot.clearLeaving();
                continue;
            }
            if (slot.originals.isEmpty()) {
                slot.watched.remove();
                continue;
            }
            Retained e = slot.originals.first().value();
            Pipe p = e.source();
            if (p.mp().out() != Attach.OUT_ACTIVE || p.out().failed()
                    || (p.mp().topologyExcluded() & Action.DIR_OUT) != 0 || !port.peerAttached(p)
                    || slot.history.resendBytes() != 0 || slot.leaving != null) continue;
            long prefix = slot.history.prefix();
            if (e.d.off() > prefix) continue;
            long end = e.d.off() + e.d.n();
            long from = Math.max(prefix, e.repairedTo());
            if (prefix < e.repairEnd()) end = Math.min(end, e.repairEnd());
            else if (slot.resentEnd(prefix) > prefix) continue;
            end = slot.history.unacknowledgedEnd(from, Math.min(end, from + cfg.spreadChunk()));
            if (from < end && (from >= st.snd.preLen() || end >= st.snd.preLen())) {
                ranges.add(new Prefix(e, st, from, end));
            }
        }
        return ranges;
    }

    private Pipe prefixDestination(Tiers.Gate gate, Prefix range, long now) {
        Retained e = range.entry;
        Pipe source = e.source();
        long bytes = range.bytes();
        long sourceEta = Time.add(port.eta(source, bytes), metrics.srtt(source) / 2);
        boolean liveIn = health.liveReturn();
        Pipe best = null;
        long bestEta = Time.NEVER, bestMargin = 0;
        for (Pipe q : pipes.all()) {
            if (q == source || q.mp() == null || q.out() == null || !port.takes(gate, q) || !metrics.laneZeroOpen(q)
                    || bytes > port.reinjectAllowance(q) || !Seq.first(q.out().lanes).st.confirmed()
                    || Seq.first(q.out().lanes).st.shut() || ack.historyHeld(q) || Seq.first(q.out().lanes).log.room() == 0
                    || Shaping.delaying(q, now) || !health.deliveringAfter(q, e.sent, now, liveIn)) continue;
            long eta = port.eta(q, bytes);
            long margin = Math.max(50 * Time.MILLISECOND, Time.add(metrics.srtt(q) / 2, ack.peerDelay()));
            if (Time.add(eta, margin) >= sourceEta) continue;
            if (best == null || eta < bestEta || (eta == bestEta && q.id < best.id)) {
                best = q;
                bestEta = eta;
                bestMargin = margin;
            }
        }
        if (best != null) {
            long sourceDue = e.confirmation.due(e.sent, bytes);
            long alternateDue = Time.add(e.sent, Time.add(bestEta, bestMargin));
            e.boundRepair(Math.min(sourceDue, alternateDue));
        }
        return best;
    }

    /** Halves R_p, discards its samples and keeps new data off p until everything sent on it is acknowledged. */
    void penalize(Pipe p) {
        Attach a = p.mp();
        if (a.ret.penalized) return;
        a.ret.penalized = true;
        stats.penalty();
        a.ret.penaltyEnd = p.out().snd.so();
        p.out().snd.re().penalize();
        port.healthChanged(p);
        port.capacityChanged();
        port.checkTakeover();
        checkLeaving();
    }

    void penaltyAcked(Pipe p) {
        Attach a = p.mp();
        if (a.ret.penalized && p.out().snd.cum() >= a.ret.penaltyEnd) {
            a.ret.penalized = false;
            port.healthChanged(p);
            port.capacityChanged();
            port.checkTakeover();
            pipes.wakeWriters();
        }
    }

    /** The retransmit budget left for new data. */
    long retainRoom() {
        long b = retransmitBudget();
        return retained >= b ? 0 : b - retained;
    }

    /** n new bytes were sent and are retained until acknowledged. */
    void retain(long n) {
        retained += n;
        conn.flight(retained);
    }

    /** n retained bytes were released. */
    void unretain(long n) {
        retained -= Math.min(retained, n);
        conn.flight(retained);
    }

    /** The retained unacknowledged stream bytes. */
    long retained() {
        return retained;
    }

    /** The copy queues, penalty and reinjection counters of one attachment. */
    static final class Slot {
        private long idleArm;
        private boolean penalized;
        private long penaltyEnd;
        private long reinjectedBytes;
        private long oppBytes;
        private long redundantBytes;
        /** Duplicate stream bytes received on the inbound pipe. */
        private long duplicateBytes;

        void duplicate(long n) {
            duplicateBytes += n;
        }

        long duplicateBytes() {
            return duplicateBytes;
        }
        private final OwnerQueue<CopyRec> copyQ = new OwnerQueue<>();
        private final OwnerQueue<CopyRec> selfCopyQ = new OwnerQueue<>();
        /** The lane that carries the pipe's own redundant copies; null until one is chosen. */
        private Pipe.OutLane copyLane;

        Slot() {
        }

        long idleArm() {
            return idleArm;
        }

        boolean penalized() {
            return penalized;
        }

        long penaltyEnd() {
            return penaltyEnd;
        }

        long reinjectedBytes() {
            return reinjectedBytes;
        }

        long redundantBytes() {
            return redundantBytes;
        }

        long oppBytes() {
            return oppBytes;
        }

        OwnerQueue<CopyRec> copyQ() {
            return copyQ;
        }

        Pipe.OutLane copyLane() {
            return copyLane;
        }

        OwnerQueue<CopyRec> selfCopyQ() {
            return selfCopyQ;
        }
    }

    /** A stream's retention state in the path layer: acknowledged and lost ranges, FIN, opportunistic copies. */
    static final class StreamSlot {
        final SendHistory history;
        private final OwnerQueue<CopyRec> copies = new OwnerQueue<>();
        private final OwnerQueue.Link<Stream> watched;
        private final OwnerQueue<Retained> originals = new OwnerQueue<>();
        /** The unacknowledged frames that repeat earlier bytes, for whatever reason. */
        private final OwnerQueue<Retained> resent = new OwnerQueue<>();
        /** The copies that wait to go out, so that the direction leaves slow pipes; null without any. */
        private Leaving leaving;
        private boolean finAcked;
        private boolean resetAcked;
        private boolean finResend;

        StreamSlot(SendHistory history, Stream stream) {
            this.history = history;
            this.watched = new OwnerQueue.Link<>(stream);
        }

        /** Whether originals above the acknowledged prefix remain. */
        boolean advanceOriginals(long prefix) {
            while (originals.first() != null) {
                Retained first = originals.first().value();
                if (first.d.off() + first.d.n() > prefix) return true;
                first.forget();
            }
            watched.remove();
            return false;
        }

        void clearOriginals() {
            watched.remove();
            while (originals.first() != null) originals.first().value().forget();
        }

        void clearResent() {
            while (resent.first() != null) resent.first().value().forget();
        }

        void clearLeaving() {
            if (leaving != null) leaving.link.remove();
            leaving = null;
        }

        Leaving leaving() { return leaving; }

        /** Whether lost data or a lost FIN waits to go out again. */
        boolean lossPending() { return finResend || history.resendBytes() != 0; }

        /** The bytes that wait to go out again. */
        long waitingBytes() {
            return history.resendBytes() + (leaving == null ? 0 : history.unacknowledged(leaving.at, leaving.end));
        }

        /** Whether a repeated range that ends at end carries the FIN: it was sent, and the last byte repeats it. */
        boolean finOwed(StreamSend.SendPart sp, long end) {
            return end == sp.queueEnd() && sp.finSent() && !finAcked && !sp.reset();
        }

        /** The end of what was sent twice from from on; from when that byte was sent once. */
        long resentEnd(long from) {
            long end = from;
            for (boolean more = true; more; ) {
                more = false;
                for (var link = resent.first(); link != null; link = link.next()) {
                    FrameDesc copy = link.value().d;
                    if (copy.off() > end || copy.off() + copy.n() <= end) continue;
                    end = copy.off() + copy.n();
                    more = true;
                }
            }
            return end;
        }

        /** The first offset above from that was sent twice. */
        long nextResent(long from) {
            long next = Long.MAX_VALUE;
            for (var link = resent.first(); link != null; link = link.next()) {
                long off = link.value().d.off();
                if (off > from) next = Math.min(next, off);
            }
            return next;
        }

        /** Only uncovered bytes need another send while a copy is already outstanding. */
        void lose(long from, long to) {
            long pos = from;
            while (pos < to) {
                long next = to, covered = pos;
                for (var link = resent.first(); link != null; link = link.next()) {
                    if (link.value().reinjected()) continue;
                    FrameDesc copy = link.value().d;
                    if (copy.off() <= pos) covered = Math.max(covered, copy.off() + copy.n());
                    else next = Math.min(next, copy.off());
                }
                if (covered > pos) {
                    pos = covered;
                } else {
                    history.lost(pos, next);
                    pos = next;
                }
            }
        }

        boolean finAcked() { return finAcked; }

        boolean finResend() { return finResend; }

        /** A lost range went out again. */
        void resent(long off, long n, boolean fin) {
            history.resent(off, off + n);
            if (fin) finResend = false;
        }

        /** No lost FIN is left to send. */
        void finResendDone() {
            finResend = false;
        }
    }

    /** The copies, one contiguous range, that a direction leaves slow pipes with. They keep the pipe they were chosen for. */
    static final class Leaving {
        private final Stream st;
        private final Pipe to;
        private long at;
        private final long end;
        private final OwnerQueue.Link<Leaving> link = new OwnerQueue.Link<>(this);

        Leaving(Stream st, Pipe to, long at, long end) {
            this.st = st;
            this.to = to;
            this.at = at;
            this.end = end;
        }

        Pipe to() { return to; }

        long at() { return at; }

        long end() { return end; }
    }

    /** One redundant copy, queued or sent, counted against the copy bound until acknowledged or no longer owed. */
    static final class CopyRec {
        private final Stream st;
        private long off;
        private final long end;
        private final boolean fin;
        private final OwnerQueue.Link<CopyRec> account = new OwnerQueue.Link<>(this);
        private final OwnerQueue.Link<CopyRec> pending = new OwnerQueue.Link<>(this);
        private final OwnerQueue.Link<CopyRec> stream = new OwnerQueue.Link<>(this);

        CopyRec(Stream st, long off, long end, boolean fin) {
            this.st = st;
            this.off = off;
            this.end = end;
            this.fin = fin;
        }
    }
}
