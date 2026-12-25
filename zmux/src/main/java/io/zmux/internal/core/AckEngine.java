package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.WireException;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

/**
 * Pipe acknowledgement of a session with acknowledgement:
 * when PIPE_ACK is due and what it carries, send-order bookkeeping of produced batches, and
 * RTT and delivery-rate samples from acknowledged advances. Owned by the session's loop;
 * effects on other components go through {@link Port}.
 */
final class AckEngine {
    /** What AckEngine asks of the session. */
    interface Port {
        /** An acknowledgement covered a record that restarts the idle timer. */
        void activity();

        /** An RTT sample was taken; min is the pipe's minimum RTT. */
        void rttSampled(Pipe pipe, long min);

        /** A lane's acknowledged position advanced; cum is whether the pipe's cumulative point moved. */
        void advanced(Pipe p, Pipe.OutLane ol, boolean cum);

        /** A delivery window of the pipe closed and its measurement was published. */
        default void deliveryClosed(Pipe pipe) {}

        /** Whether the peer holds the pipe's attachment (a pipe without multipath always is). */
        default boolean peerAttached(Pipe pipe) { return true; }

        /** Counts the changes of the multipath topology a delivery window must not span; 0 without multipath. */
        default long deliveryTopology() { return 0; }

        /** Whether the session's credit holds back data: the connection limit is reached and data waits for it. */
        default boolean connCreditHolds() { return false; }

        /** Whether any stream holds written data that is not sent yet. */
        default boolean unsentData() { return false; }

        /** Whether the multipath session is quiet: its RTT samples stay out of min_rtt. */
        boolean quiet();
    }

    private final Port port;
    private final Pacer pacer;
    private final List<Pipe> pipes;
    private final long threshold;
    private final long delay;
    private final long peerDelay;
    private boolean immediate;
    // An ack-eliciting record arrived on an inbound pipe without a PIPE_ACK during the preceding
    // zmux_max_ack_delay: acknowledged at once, so that a sparse record is not held back by the delay
    // and the peer's RTT samples stay free of it.
    private boolean prompt;
    private boolean woken;
    private final TimerHeap pending = new TimerHeap();
    private int thresholdPipes;
    private final ArrayList<Row> rows = new ArrayList<>(2);
    /**
     * The first (pipe, lane) a snapshot that the write batch cut short has still to list; -1 when none is: the next
     * snapshot starts there instead of listing the same prefix again.
     */
    private long resumePipe = -1, resumeLane;

    /** zmux_ack_time is in use (both sent it; acknowledgement is, as this engine exists): snapshots carry ACK Time. */
    private boolean ackTimeInUse;
    private long origin;
    private PeerQuality quality;
    private boolean reportQuality;
    /** The ACK Time of the PIPE_ACK being processed, valid when rxHasAckTime. */
    private long rxAckTime;
    private boolean rxHasAckTime;

    AckEngine(TransportParams local, TransportParams peer, List<Pipe> pipes, Pacer pacer, Port port) {
        this.threshold = local.has(TransportParams.ACK_THRESHOLD) ? local.ackThreshold : 65536;
        this.delay = local.has(TransportParams.ACK_DELAY) ? Time.millis(local.maxAckDelayMillis) : 25 * Time.MILLISECOND;
        this.peerDelay = peerDelay(peer);
        this.pipes = pipes;
        this.pacer = pacer;
        this.port = port;
    }

    void configure(long sessionOrigin, Features features, PeerQuality reports) {
        origin = sessionOrigin;
        ackTimeInUse = features.ackTime();
        quality = reports;
        reportQuality = features.peerQuality() && reports != null;
    }

    /** The ACK Time of the PIPE_ACK about to be processed; has: it carried one. */
    void receiving(boolean has, long ackTime) {
        rxHasAckTime = has;
        rxAckTime = ackTime;
    }

    /** The peer's maximum acknowledgement delay. */
    static long peerDelay(TransportParams peer) {
        return peer.has(TransportParams.ACK_DELAY) ? Time.millis(peer.maxAckDelayMillis) : 25 * Time.MILLISECOND;
    }

    /** zmux_max_ack_delay of this endpoint. */
    long delay() {
        return delay;
    }

    long peerDelay() {
        return peerDelay;
    }

    /** A PIPE_ACK must go out at the next write (PIPE_PING, a pipe ending). */
    void ackNow() {
        immediate = true;
    }

    /**
     * Accounts an inbound record of n position bytes; true when a PIPE_ACK is now due. elicit counts the record
     * toward the acknowledgement delay of the primary pipe; atOnce makes that acknowledgement due at once (a PIPE_PING
     * answered there). A quiet session's PIPE_PING alone does neither: its answer goes on the probed pipe pair
     * only.
     */
    boolean onRecord(Pipe p, Pipe.InLane il, long n, boolean elicit, boolean atOnce, long now) {
        if (elicit) {
            if (il.ack.elicit == 0) pending.schedule(il.ack, Time.add(now, delay));
            il.ack.elicit += n;
            InPipeAck a = p.in().ack;
            if (a.pending < threshold) {
                a.pending = Math.min(threshold, a.pending + n);
                if (a.pending == threshold) thresholdPipes++;
            }
            if (!a.acked || Time.sub(now, a.ackedAt) >= delay) prompt = true;
        }
        if (atOnce) immediate = true;
        return due(now);
    }

    /** Whether a PIPE_ACK must be sent now. */
    boolean due(long now) {
        long first = pending.earliest();
        return immediate || prompt || thresholdPipes != 0 || resumePipe >= 0 || (first != Time.NEVER && now >= first);
    }

    /** The earliest acknowledgement delay deadline. */
    long deadline() {
        return woken ? Time.NEVER : release();
    }

    /**
     * The latest time the pending acknowledgement may be sent: zmux_max_ack_delay after the first ack-eliciting byte it
     * covers (MULTIPATH.md Section 6.3), the one bound a shaping delay of the record carrying it never passes;
     * {@link Time#NEVER} when none is pending.
     */
    long release() {
        return pending.earliest();
    }

    boolean laneEnded(Pipe.InLane lane) {
        if (lane.rx.pos() <= lane.ack.reported) return false;
        ackNow();
        return true;
    }

    void pipeRetired(Pipe pipe) {
        if (pipe.in() == null) return;
        if (pipe.in().ack.pending == threshold) thresholdPipes--;
        pipe.in().ack.pending = 0;
        for (Pipe.InLane lane : pipe.in().lanes) pending.remove(lane.ack);
    }

    void clearTimers() {
        pending.clear();
    }

    /** Runs the delay timer; true when writers must wake to send a due PIPE_ACK. */
    boolean onTimeout(long now) {
        if (!due(now)) return false;
        woken = true;
        return true;
    }

    /**
     * Writes a PIPE_ACK snapshot when one is due, or when unreported positions can ride along with the credit frames
     * of the same write (credit: MAX_DATA or MAX_STREAM_DATA is pending).
     */
    void write(RecordWriter w, long now, boolean credit) {
        if (due(now) || (credit && unreported())) snapshot(w, now, true);
    }

    /** Whether an inbound lane holds a position not yet reported. */
    boolean unreported() {
        for (Pipe p : pipes) {
            if (p.in() == null) continue;
            for (Pipe.InLane il : p.in().lanes) if (il.rx.pos() > il.ack.reported) return true;
        }
        return false;
    }

    /** Writes a snapshot that answers what is due on the primary pipe. */
    boolean snapshot(RecordWriter w, long now) {
        return snapshot(w, now, true);
    }

    /** One listed position of a snapshot: the inbound lane, its position and the delay since it was reached. */
    private record Row(Pipe pipe, Pipe.InLane lane, long position, long delay) {
        static int order(Row a, Row b) {
            return a.pipe.id != b.pipe.id ? Long.compare(a.pipe.id, b.pipe.id) : Long.compare(a.lane.lane, b.lane.lane);
        }
    }

    /**
     * Writes a snapshot: the positions of every inbound pipe and lane above 0, over as many PIPE_ACK frames, and
     * records of the write batch, as they need.
     * settles: the snapshot answers what is due (the primary pipe's acknowledgement); a copy on another pipe (the
     * first record of a pipe, the answer to a PIPE_PING on its pipe pair) leaves that obligation in place. A settling
     * snapshot that the batch has no room for in full returns false after the frames it wrote, and the next one
     * continues behind them; a copy that wrote anything returns true, the primary acknowledgement lists the rest.
     */
    boolean snapshot(RecordWriter w, long now, boolean settles) {
        ArrayList<Row> es = rows;
        es.clear();
        for (Pipe p : pipes) {
            if (p.in() == null || (p.mp() != null && p.mp().health.retired())) continue;
            for (Pipe.InLane il : p.in().lanes) {
                if (il.rx.pos() == 0) continue;
                long d = Math.max(Time.sub(now, il.rx.posAt()) / Time.MICROSECOND, 0);
                es.add(new Row(p, il, il.rx.pos(), d));
            }
        }
        es.sort(Row::order);
        int first = 0;
        if (settles && resumePipe >= 0) {
            while (first < es.size() && (es.get(first).pipe.id < resumePipe
                    || (es.get(first).pipe.id == resumePipe && es.get(first).lane.lane < resumeLane))) first++;
        }
        if (first == es.size()) {
            es.clear();
            if (settles) {
                resumePipe = -1;
                immediate = false;
                prompt = false;
                woken = false;
            }
            return true;
        }
        // ACK Time: this endpoint's clock in microseconds, the same for every frame of the snapshot.
        long ackTime = ackTimeInUse ? Time.sub(now, origin) / Time.MICROSECOND : -1;
        int i = first;
        while (i < es.size()) {
            int k = es.size() - i;
            int n;
            while (true) {
                n = FrameEncoder.pipeAckHeaderLength(ackTime, k);
                for (int j = i; j < i + k; j++) {
                    Row e = es.get(j);
                    n += FrameEncoder.ackEntryLength(e.pipe.id, e.lane.lane, e.position, e.delay);
                }
                if (w.fits(n) || k == 1) break;
                k = (k + 1) / 2;
            }
            int from = i, cnt = k;
            if (!w.pathFrame(FrameKind.PIPE_ACK, n, false, true, bb -> {
                if (ackTime >= 0) FrameEncoder.pipeAckHeader(bb, ackTime, cnt);
                else FrameEncoder.pipeAckHeader(bb, cnt);
                for (int j = from; j < from + cnt; j++) {
                    Row e = es.get(j);
                    FrameEncoder.ackEntry(bb, e.pipe.id, e.lane.lane, e.position, e.delay);
                }
            })) {
                return cutShort(es, first, i, now, settles);
            }
            i += k;
        }
        for (int j = first; j < i; j++) es.get(j).lane.ack.reported = es.get(j).position;
        es.clear();
        for (Pipe p : pipes) {
            if (p.in() == null) continue;
            p.in().ack.ackedAt = now;
            p.in().ack.acked = true;
        }
        if (!settles) return true;
        resumePipe = -1;
        immediate = false;
        prompt = false;
        woken = false;
        settleLanes();
        return true;
    }

    /** The batch had no room for rows[written] on: what was listed counts as reported, and a settling snapshot resumes there. */
    private boolean cutShort(ArrayList<Row> es, int first, int written, long now, boolean settles) {
        if (written > first) {
            for (int j = first; j < written; j++) {
                Row e = es.get(j);
                e.pipe.in().ack.ackedAt = now;
                e.pipe.in().ack.acked = true;
                if (settles) e.lane.ack.reported = e.position;
            }
            if (settles) {
                Row next = es.get(written);
                resumePipe = next.pipe.id;
                resumeLane = next.lane.lane;
                settleLanes();
            }
        }
        es.clear();
        return !settles && written > first;
    }

    /**
     * Clears the pending acknowledgement of every lane whose position is reported; a lane that moved on after it was
     * listed (in an earlier batch of the same snapshot) keeps its own, and so does a pipe with such a lane.
     */
    private void settleLanes() {
        for (Pipe p : pipes) {
            if (p.in() == null) continue;
            boolean retired = p.mp() != null && p.mp().health.retired();
            boolean all = true;
            for (Pipe.InLane il : p.in().lanes) {
                if (il.rx.pos() > il.ack.reported && !retired) {
                    all = false;
                    continue;
                }
                il.ack.elicit = 0;
                if (retired) il.ack.reported = il.rx.pos();
                pending.remove(il.ack);
            }
            if (!all) continue;
            if (p.in().ack.pending == threshold) thresholdPipes--;
            p.in().ack.pending = 0;
        }
    }

    /** Stops normal writes before the ACK history is full, leaving one progress record on lane zero. */
    boolean historyHeld(Pipe p) {
        if (p.out().snd.samples.size() >= Seq.first(p.out().lanes).log.capacity() - 1) return true;
        for (Pipe.OutLane lane : p.out().lanes) {
            if (lane.segs.size() >= lane.log.capacity() - 1 || lane.activity.size() >= lane.log.capacity() - 1) return true;
        }
        return false;
    }

    boolean canMarkActivity(Pipe.OutLane lane) { return lane.activity.size() < lane.log.capacity(); }

    /** Records a produced batch for RTT samples and idle accounting. */
    void onSent(Pipe p, Pipe.OutLane ol, long startPos, WriteHandoff w, long now) {
        if (w.activity()) ol.activity.add(ol.tx.pos());
        if (ol.lane != 0 && !ol.st.confirmed()) return;
        AckEngine.Send ps = p.out().snd;
        long so = ps.so;
        long n = ol.tx.pos() - startPos;
        int k = ol.segs.size();
        if (k > 0 && ol.segs.b(k - 1) == startPos && ol.segs.c(k - 1) + (startPos - ol.segs.a(k - 1)) == so) {
            ol.segs.setB(k - 1, ol.tx.pos());
        } else {
            ol.segs.add(startPos, ol.tx.pos(), so);
        }
        ps.so += n;
        int capacity = Seq.first(p.out().lanes).log.capacity();
        for (int i = 0; i < w.deliveryEnds.size(); i++) {
            ps.deliveryEnds.addBounded(so + w.deliveryEnds.get(i), capacity);
        }
        if (w.elicitEnd() != 0) {
            long end = so + w.elicitEnd();
            if (ps.samples.isEmpty()) {
                // Nothing was in flight: the pipe was idle, and a delivery window never spans a gap.
                Pacer.idle(p, now, Time.sub(now, ps.deliveredAt));
                ps.deliveredAt = now;
                ps.firstSentAt = now;
                ps.delivery.discard();
            }
            ps.elicitEnd = Math.max(ps.elicitEnd, end);
            if (w.paced() != 0) ps.pacedEnd = end;
            // The limiter holds data but lets control pass. Bytes in flight that are all control take up none of the
            // path's rate, and over the peer's ACK Delay they would read as a rate of a few bytes a millisecond: they
            // are application-limited however much data waits.
            boolean bubble = ps.re.bubbleInFlight(ps.cum) || ps.pacedEnd <= ps.cum;
            var sample = new Pipe.Sample(end, now, ps.delivered, ps.deliveredAt, ps.firstSentAt,
                    ps.re.blockEpoch(), bubble, Math.max(0, so - ps.cum), w.suspicion(), end - so, ps.so - end, 0, 0, 0,
                    w.streamData(), p.mp() == null ? 0 : p.out().queuedBytes(), sentLimits(p, ps, w), false);
            // Reserve the oldest unacknowledged samples for stall timing. Emergency
            // control may replace the last estimator sample while data stays held; it keeps that sample's limits.
            if (ps.samples.size() >= capacity) ps.samples.set(ps.samples.size() - 1, sample.absorbing(Seq.last(ps.samples)));
            else ps.samples.add(sample);
        } else if (n != 0 && !ps.samples.isEmpty()) {
            int newest = ps.samples.size() - 1;
            ps.samples.set(newest, ps.samples.get(newest).withTail(so, ps.so, now));
        }
    }

    /**
     * What keeps the bytes of the batch just written from proving a backlog: an application-limited moment or a credit
     * block observed at a write opportunity whose bytes are still in flight (not the bubble a new pipe starts with),
     * and a share or a local limit the pipe does not unrestrictedly have.
     */
    private int sentLimits(Pipe p, Send ps, WriteHandoff w) {
        int limits = 0;
        if (ps.cum < ps.appBubble) limits = DeliveryWindow.BUBBLE;
        if (ps.cum < ps.creditBubble) limits |= DeliveryWindow.CREDIT;
        if (w.constrained() || !deliveryUnrestricted(p, ps)) limits |= DeliveryWindow.RESTRICTED;
        return limits;
    }

    private boolean deliveryUnrestricted(Pipe p, Send ps) {
        return !shaped(p) && ps.re.bound() == 0 && !Pacer.paced(p)
                && (p.mp() == null || (port.peerAttached(p) && FrameClass.DATA.maySend(p)));
    }

    private static boolean shaped(Pipe p) { return p.shape() != null && p.shape().active(); }

    /**
     * The send time of the byte before send-order number top, from the samples in flight: the byte whose arrival the
     * peer's ACK Delay counts from (MULTIPATH.md Section 6.2). Bytes that elicit nothing after an ack-eliciting batch
     * (an acknowledgement sent after a PIPE_PING) arrive later than it, so the batch's own send time would overstate
     * the RTT by the gap. Empty when the byte was in an earlier one of several such batches: the advance then gives no
     * RTT sample.
     */
    private static OptionalLong byteSent(List<Pipe.Sample> samples, long top) {
        for (int k = 0; k < samples.size(); k++) {
            Pipe.Sample g = samples.get(k);
            if (top > g.end() + g.rest()) continue;
            // Byte end - 1 is always the batch's own.
            if (g.containsTop(top)) return OptionalLong.of(g.sent());
            return k > 0 ? tailSent(samples.get(k - 1), top) : OptionalLong.empty();
        }
        return samples.isEmpty() ? OptionalLong.empty() : tailSent(Seq.last(samples), top);
    }

    private static OptionalLong tailSent(Pipe.Sample g, long top) {
        return g.tailStart() < top && top <= g.tailEnd() ? OptionalLong.of(g.tailSent()) : OptionalLong.empty();
    }

    /**
     * One past the send-order number of byte pos - 1 of the lane, the byte from whose arrival the peer counts the
     * entry's ACK Delay (MULTIPATH.md Section 6.2); -1 outside the map.
     */
    private static long laneTop(Pipe.OutLane ol, long pos) {
        for (int i = 0; i < ol.segs.size(); i++) {
            if (ol.segs.a(i) < pos && pos <= ol.segs.b(i)) return ol.segs.c(i) + (pos - ol.segs.a(i));
        }
        return -1;
    }

    /** Trims a lane's send-order map to its acknowledged position; returns the pipe's cumulative point. */
    private static long cumPoint(Pipe.OutDir d, Pipe.OutLane ol) {
        int i = 0;
        while (i < ol.segs.size() && ol.segs.b(i) <= ol.ack.acked) i++;
        ol.segs.removeFirst(i);
        long cum = d.snd.so;
        for (Pipe.OutLane l : d.lanes) {
            if (l.segs.size() == 0) continue;
            long c = l.segs.c(0);
            if (l.ack.acked > l.segs.a(0)) c += l.ack.acked - l.segs.a(0);
            cum = Math.min(cum, c);
        }
        return cum;
    }

    /** The PIPE_ACK entries of a single-pipe session; p0 is pipe 0 or null. */
    void onSinglePipeAck(Frame.AckEntries it, Pipe p0, long now) throws WireException {
        while (it.next()) {
            if (it.pipeId != 0) {
                throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "PIPE_ACK for a pipe other than 0", "pipe", it.pipeId);
            }
            if (it.position == 0) continue;
            Pipe.OutLane ol = p0 != null && p0.out() != null ? p0.out().lane(it.lane) : null;
            if (ol == null) {
                throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "PIPE_ACK for an unopened lane", "pipe", 0, "value", it.lane);
            }
            if (ol.st.refused()) continue;
            if (it.position > ol.tx.pos()) {
                throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "PIPE_ACK position beyond the bytes sent",
                        "pipe", 0, "pos", it.position);
            }
            if (it.position <= ol.ack.acked) continue;
            ol.ack.acked = it.position;
            advanced(p0, ol, it.position, it.delay, now);
            ol.log.trim(ol, p0.out().snd.historySize());
        }
    }

    // ---- delivery windows ----

    /**
     * Examines an advance of p's cumulative acknowledgement point for its delivery window: it opens the window,
     * closes it, or only moves the due time. roundEnd: the advance ended a round trip of R_p.
     */
    private void deliveryAdvance(Pipe p, long delayMicros, long now, boolean roundEnd) {
        Send ps = p.out().snd;
        DeliveryWindow w = ps.delivery;
        // A window neither opens nor closes outside ACTIVE: one open when the pipe turned suspect spans the stall, and
        // the advance that recovers the pipe is examined before the recovery.
        if (p.mp() != null && p.mp().health.out() != Attach.OUT_ACTIVE) {
            w.discard();
            return;
        }
        // The receipt of the acknowledged bytes: the arrival less the entry's ACK Delay (at most the peer's maximum),
        // and with ACK Time the peer's own clock, free of the acknowledgement's return trip.
        long at = now - Math.min(Time.mul(delayMicros, Time.MICROSECOND), peerDelay);
        boolean timed = rxHasAckTime && rxAckTime >= delayMicros;
        long peer = rxAckTime - delayMicros;
        // The floor keeps a window clear of the peer's acknowledgement batching.
        long floor = Math.max(peerDelay, Time.MICROSECOND);
        if (!w.isOpen()) {
            openDelivery(p, at, now, peer, timed, roundEnd, false);
            return;
        }
        if (!w.spans(port.deliveryTopology(), sendGeneration(p))) {
            openDelivery(p, at, now, peer, timed, roundEnd, false);
            return;
        }
        long d = w.duration(at, peer, timed);
        if (w.closes(d, floor, ps.re.round(), now)) {
            publishDelivery(p, w.start(), at, d, w.bytes(ps.cum), w.chained());
            openDelivery(p, at, now, peer, timed, roundEnd, true);
        }
    }

    private static long sendGeneration(Pipe p) { return p.mp() == null ? 0 : p.mp().projection.sendGeneration(); }

    /** Opens p's window at an advance received at, arriving now. */
    void openDelivery(Pipe p, long at, long now, long peer, boolean timed, boolean roundEnd, boolean chained) {
        Send ps = p.out().snd;
        ps.delivery.open(at, now, peer, timed, ps.re.round() + (roundEnd ? 0 : 1), ps.cum, port.deliveryTopology(), sendGeneration(p), chained);
    }

    /**
     * Classifies a closing window: peer credit and local limits blocking at its end, else Backlogged when it
     * acknowledges stream data and no batch it acknowledges was limited, CreditLimited when one was sent behind a
     * credit block, and ApplicationLimited when one was sent in a bubble and nothing waits now.
     */
    private io.zmux.PeerReceiveQuality.Load deliveryLoad(Pipe p, int limits, boolean carried) {
        var load = io.zmux.PeerReceiveQuality.Load.UNKNOWN;
        if (port.connCreditHolds()) return io.zmux.PeerReceiveQuality.Load.CREDIT_LIMITED;
        if (shaped(p) || p.out().snd.re.bound() > 0 || Pacer.paced(p)) return io.zmux.PeerReceiveQuality.Load.LOCALLY_LIMITED;
        if (limits == 0 && carried) return io.zmux.PeerReceiveQuality.Load.BACKLOGGED;
        if ((limits & DeliveryWindow.CREDIT) != 0) return io.zmux.PeerReceiveQuality.Load.CREDIT_LIMITED;
        if ((limits & DeliveryWindow.BUBBLE) != 0 && !port.unsentData()) return io.zmux.PeerReceiveQuality.Load.APPLICATION_LIMITED;
        return load;
    }

    /** Publishes a closed window to the peer report and the direction's measurement; chained: it follows the previous. */
    private void publishDelivery(Pipe p, long start, long end, long interval, long bytes, boolean chained) {
        Send ps = p.out().snd;
        var load = deliveryLoad(p, ps.delivery.limits(), ps.delivery.carried());
        publishDelivery(p, start, end, interval, bytes, load, chained);
    }

    /** Test seam: publishes a scripted window classified by the session's present state, as a window without limited batches. */
    void publishScripted(Pipe p, long start, long end, long bytes) {
        publishDelivery(p, start, end, end - start, bytes, deliveryLoad(p, 0, false), false);
    }

    void publishDelivery(Pipe p, long start, long end, long interval, long bytes, io.zmux.PeerReceiveQuality.Load load,
                         boolean chained) {
        Send ps = p.out().snd;
        if (reportQuality) {
            ps.ensurePeerReport().observe(start, end, interval, bytes, load, chained);
        }
        ps.deliveryStart = start;
        ps.deliveryEnd = end;
        ps.deliveryInterval = interval;
        ps.deliveryBytes = bytes;
        ps.deliveryLoad = load;
        port.deliveryClosed(p);
    }

    /** RTT samples and idle-timer evidence from a lane's advance; estimates move with the cumulative point only. */
    void advanced(Pipe p, Pipe.OutLane ol, long position, long delayMicros, long now) {
        int j = 0;
        while (j < ol.activity.size() && ol.activity.get(j) <= position) j++;
        if (j > 0) {
            ol.activity.removeFirst(j);
            port.activity();
        }
        if (reportQuality && p.lossBaseline() != null) p.lossBaseline().acknowledged(now);
        AckEngine.Send ps = p.out().snd;
        // The entry's ACK Delay counts from its own lane's newest byte, top - 1 in send order: the RTT sample is that
        // byte's (MULTIPATH.md Section 6.2). Without lanes it is the last byte below the cumulative point.
        long top = laneTop(ol, position);
        long cum = cumPoint(p.out(), ol);
        if (p.out().lanes.size() < 2) top = cum;
        if (cum <= ps.cum) {
            port.advanced(p, ol, false);
            return;
        }
        long from = ps.cum, newly = cum - from;
        ps.cum = cum;
        int covered = 0;
        while (covered < ps.deliveryEnds.size() && ps.deliveryEnds.get(covered) <= cum) covered++;
        if (covered > 0) {
            ps.ackedElicitEnd = ps.deliveryEnds.get(covered - 1);
            ps.deliveryEnds.removeFirst(covered);
        }
        ps.delivered += newly;
        boolean roundEnd = ps.re.advance(cum, ps.so);
        long sampleRtt = 0, sampleSentAt = 0, sampleFwd = 0;
        boolean hasRtt = false, hasFwd = false;
        double sampleRate = 0;
        Pipe.Sample last = null, newest = null;
        int i = 0;
        int limits = 0;
        boolean carried = false;
        while (i < ps.samples.size() && ps.samples.get(i).end() <= cum) {
            newest = last = ps.samples.get(i++);
            limits |= last.limits();
            carried |= last.streamData();
        }
        // The delivery window takes the limits of every batch the advance reaches, a partly acknowledged one
        // included. Where the batches absorbed into a sample begin is not kept: it counts as reached.
        if (i < ps.samples.size()) {
            var next = ps.samples.get(i);
            boolean reached = next.end() - next.lead() < cum;
            if (reached || next.merged()) limits |= next.limits();
            carried |= reached && next.streamData();
            if (reached) newest = next;
        }
        if (p.mp() != null) {
            // Before the advance changes the stall clock or the RTT estimate.
            long held = top == cum ? Math.min(Time.mul(delayMicros, Time.MICROSECOND), peerDelay) : 0;
            p.mp().service.advanced(from, cum, ps.samples.isEmpty() ? null : Seq.first(ps.samples),
                    newest == null || newest.merged() ? null : newest, held, ps.rtt, peerDelay, now);
        }
        // With all that asked for an acknowledgement acknowledged, no data was waiting.
        if (cum > ps.elicitEnd) limits |= DeliveryWindow.BUBBLE;
        ps.delivery.acknowledged(limits, carried);
        Pipe.Sample complete = last;
        if (covered > 0 && i < ps.samples.size()) {
            // A prompt ACK can cover an eliciting record before the end of its write.
            // The range already has the write's delivery state, and stays in flight for its remaining bytes.
            var prefix = ps.samples.get(i);
            if (ps.ackedElicitEnd > prefix.end() - prefix.lead()) last = prefix;
        }
        if (last != null) {
            var byteSent = top >= 0 && top <= cum ? byteSent(ps.samples, top) : OptionalLong.empty();
            boolean known = byteSent.isPresent();
            long sent = byteSent.orElse(last.sent());
            long rtt = Time.sub(now, sent);
            long ad = Time.mul(delayMicros, Time.MICROSECOND);
            RttEstimator r = ps.rtt;
            // Under multipath the attachment's estimator counts: pipe 0 starts it afresh.
            boolean late = ad > peerDelay && r.has() && Time.sub(now, r.sampledAt()) < Time.SECOND;
            // Queue-proven: the range's adjusted RTT exceeded min_rtt by at least 4 x min_rtt, so the
            // path held it back and was busy throughout (a deep carrier or path buffer that never
            // refuses bytes). Its rate sample is a bottleneck sample, also for bytes sent before
            // the pipe became SUSPECT; its RTT sample is skipped there all the same. It must also have
            // been sent behind a backlog of the pipe that takes at least 4 x min_rtt at R_p: a smaller
            // one (none, or a few control bytes) does not explain the delay, which a rise of the
            // propagation delay alone gives as well, and its sample of a few bytes over an idle
            // interval would replace R_p with a few hundred bytes a second.
            // A zero minimum provides no positive lower bound for the queue proof.
            ps.re.expire(now);
            // A tail timed in a separate write can give an RTT, but its delay cannot prove this write queued.
            boolean sameWrite = known && last.containsTop(top);
            boolean proven = sameWrite && r.severe(Time.sub(rtt, Math.min(ad, peerDelay)))
                    && last.backlog() * 1e9 / ps.re.value() >= 4.0 * r.min();
            boolean sampleOk = p.mp() == null || p.mp().sampleOk(last.sent());
            boolean rateOk = sampleOk || (proven && p.mp().health.out() != Attach.OUT_FAILED);
            if (complete != null && known && rtt >= 0 && !late && (p.mp() == null || p.mp().sampleOk(complete.sent())
                    || (complete.probe() && ps.paced(i, complete, now)))) {
                boolean first = !r.has();
                sampleRtt = r.update(rtt, Math.min(ad, peerDelay), peerDelay, now, p.mp() != null && port.quiet());
                sampleSentAt = sent;
                hasRtt = true;
                if (rxHasAckTime) {
                    // The one-way delay of the sampled byte in the peer's clock less ours: an unknown offset plus
                    // the forward delay.
                    sampleFwd = Time.sub(Time.sub(Time.mul(rxAckTime, Time.MICROSECOND), ad), sent);
                    hasFwd = true;
                }
                if (first && r.has()) p.receipt.firstRtt().settle(null);
                ps.rttSampleEnd = complete.end();
                port.rttSampled(p, r.min());
            }
            long iv = Math.max(Time.sub(last.sent(), last.firstSentAt()), Time.sub(now, last.deliveredAt()));
            double rate = (ps.delivered - last.delivered()) * 1e9 / iv;
            // The queue kept the pipe busy for the adjusted delay. Where that is less than half of the interval, the
            // sample measures a pause of the sender or an ACK the peer held back: the pipe is at least as fast.
            boolean idle = proven && rate <= ps.re.value() && ps.re.limited(last.bubble(), last.epoch())
                    && 2 * Time.sub(rtt, Math.min(ad, peerDelay)) < iv;
            if (iv > 0 && rateOk && !idle) {
                ps.re.bind(quality);
                sampleRate = p.mp() == null ? ps.re.sample(rate, last.bubble(), last.epoch(), proven, now)
                        : ps.re.acknowledge(rate, last, proven, r, sampleRtt, sameWrite && hasRtt && ad <= peerDelay, now);
            }
            ps.firstSentAt = last.sent();
            if (complete != null) {
                ps.prevSent = complete.sent();
                ps.prevAckAt = now;
                ps.prevOk = true;
            }
        }
        // Delivery evidence: the window is examined at R_p's round end and once its due time has passed; other
        // advances only move the cumulative point it reads.
        if ((roundEnd || ps.delivery.due(now)) && (reportQuality || p.mp() != null)) deliveryAdvance(p, delayMicros, now, roundEnd);
        ps.samples.discard(i);
        ps.deliveredAt = now;
        pacer.onAck(p, sampleRtt, hasRtt, sampleSentAt, sampleFwd, hasFwd, sampleRate, roundEnd, now);
        port.advanced(p, ol, true);
    }

    /** The peer acknowledged the lane up to pos (a multipath PIPE_ACK entry). */
    void acked(Pipe.OutLane ol, long pos) {
        ol.ack.acked = pos;
    }

    /** The acknowledged position of one outbound lane. */
    static final class LaneAck {
        private long acked;

        LaneAck() {
        }

        long acked() {
            return acked;
        }
    }

    /** The acknowledgement state of one inbound lane. */
    static final class InAck extends TimerHeap.Entry {
        private long elicit;
        private long reported;

        InAck() {
        }

        long elicit() {
            return elicit;
        }

        long reported() {
            return reported;
        }
    }

    /**
     * The last PIPE_ACK sent while an inbound pipe existed (acked: one was), for the immediate acknowledgement of an
     * ack-eliciting record after zmux_max_ack_delay without one.
     */
    static final class InPipeAck {
        private long pending;
        private long ackedAt;
        private boolean acked;

        InPipeAck() {
        }
    }

    /** The sender's view of an outbound pipe, counted in send order across its lanes. */
    static final class Send {
        private long so;
        private long cum;
        private PagedQueue<Pipe.Sample> samples = new PagedQueue<>();
        private long delivered;
        final QualityEvidence qualityEvidence = new QualityEvidence();
        /** The open delivery window. */
        final DeliveryWindow delivery = new DeliveryWindow();
        /** The send-order positions of the last application-limited moment and of the last block by peer credit. */
        private long appBubble, creditBubble;

        void appMoment(long position) { appBubble = position; }
        void creditMoment(long position) { creditBubble = position; }
        long appBubble() { return appBubble; }
        long creditBubble() { return creditBubble; }

        int historySize() {
            return Math.max(samples.size(), deliveryEnds.size());
        }

        private long deliveryStart, deliveryEnd, deliveryInterval, deliveryBytes;
        private io.zmux.PeerReceiveQuality.Load deliveryLoad = io.zmux.PeerReceiveQuality.Load.UNKNOWN;

        /** The newest published delivery window: its start and end on the local clock, its duration, bytes and load. */
        long deliveryStart() { return deliveryStart; }
        long deliveryEnd() { return deliveryEnd; }
        long deliveryInterval() { return deliveryInterval; }
        long deliveryBytes() { return deliveryBytes; }
        io.zmux.PeerReceiveQuality.Load deliveryLoad() { return deliveryLoad; }
        private PeerQuality.Send peerReport;

        PeerQuality.Send peerReport() { return peerReport; }

        PeerQuality.Send ensurePeerReport() {
            if (peerReport == null) peerReport = new PeerQuality.Send();
            return peerReport;
        }

        private long deliveredAt;
        private long firstSentAt;
        private RttEstimator rtt = new RttEstimator();
        private final RateEstimator re = new RateEstimator();
        private final LongList deliveryEnds = new LongList();
        /** The end of the first unacknowledged ack-eliciting record, no later than end. */
        long firstDeliveryEnd(long end) { return deliveryEnds.size() == 0 ? end : Math.min(end, deliveryEnds.get(0)); }

        private long ackedElicitEnd, rttSampleEnd;
        long ackedElicitEnd() { return ackedElicitEnd; }
        long rttSampleEnd() { return rttSampleEnd; }

        private long elicitEnd;
        /** The send order after the last write that carried what the limiter paces. */
        private long pacedEnd;
        /** The send time of the last batch an earlier advance acknowledged, and when that advance arrived (paced). */
        private long prevSent, prevAckAt;
        private boolean prevOk;

        /**
         * Whether the acknowledgement arriving now of last, the i-th and last sample it covers and a suspicion's
         * PIPE_PING, came apart from that of the bytes acknowledged before it by at least half the time between their
         * sending: the path delivered them at their own pace, as on a path whose round trip exceeds T_suspect, and the
         * sample measures that path. Released together after an outage (in one advance, or a gap that shrank to
         * nothing), the sample would measure the outage, which no sample does.
         */
        boolean paced(int i, Pipe.Sample last, long now) {
            if (i >= 2 || !prevOk) return false; // acknowledged together with earlier bytes, or nothing to compare
            return Time.sub(now, prevAckAt) >= Time.sub(last.sent(), prevSent) / 2;
        }

        Send() {
        }

        long so() {
            return so;
        }

        long cum() {
            return cum;
        }

        void clearHistory() {
            re.clearWindow();
            delivery.discard();
            samples = new PagedQueue<>();
            deliveryEnds.release();
        }

        List<Pipe.Sample> samples() {
            return samples;
        }

        long delivered() {
            return delivered;
        }

        PathEvidence quality(io.zmux.DirectionHealth health, long now, CoreConfig config) {
            var since = health.stableSince();
            if (since.isEmpty()) return new PathEvidence(health.evidenceGeneration(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            long stableSince = since.getAsLong();
            var current = timing(rtt.sampledAt(), rtt.smoothed(), config.rttEvidenceValidity(), stableSince, now);
            var baseline = timing(rtt.minAt(), rtt.min(), config.minRttEvidenceValidity(), stableSince, now);
            long expires = Time.add(deliveryEnd, RateEstimator.WINDOW);
            var delivery = deliveryStart >= stableSince && deliveryInterval > 0 && now < expires
                    ? java.util.Optional.of(new PathEvidence.Delivery(deliveryStart, deliveryEnd, deliveryInterval, deliveryBytes,
                            deliveryBytes * 1e9 / deliveryInterval, expires, deliveryLoad))
                    : java.util.Optional.<PathEvidence.Delivery>empty();
            return new PathEvidence(health.evidenceGeneration(), current, baseline, delivery);
        }

        private java.util.Optional<PathEvidence.Timing> timing(long at, long value, long validity, long stableSince, long now) {
            long expires = Time.add(at, validity);
            return rtt.has() && at >= stableSince && now < expires
                    ? java.util.Optional.of(new PathEvidence.Timing(at, expires, java.time.Duration.ofNanos(value)))
                    : java.util.Optional.empty();
        }

        long deliveredAt() {
            return deliveredAt;
        }

        long firstSentAt() {
            return firstSentAt;
        }

        RttEstimator rtt() {
            return rtt;
        }

        /** Takes r as the direction's estimator (the pipe's attachment's): one estimator per pipe. */
        void useRtt(RttEstimator r) {
            rtt = r;
        }

        RateEstimator re() {
            return re;
        }

        long elicitEnd() {
            return elicitEnd;
        }
    }
}
