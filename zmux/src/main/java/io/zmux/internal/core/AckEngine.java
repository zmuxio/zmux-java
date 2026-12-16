package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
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

        /** A fresh raw interval is available for classification by the session owner. */
        default void deliverySampled(Pipe pipe, long start, long end, boolean constrained) {}

        default PathEvidence.Loss loss(long pipe) { return null; }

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

    /** Records a produced batch for RTT samples and idle accounting; ahead is queue_p at its hand-over (unsent_ahead over R_p, both then). */
    void onSent(Pipe p, Pipe.OutLane ol, long startPos, WriteHandoff w, long now, long queue) {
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
        if (p.mp() != null && (w.constrained() || Pacer.paced(p) || ps.re.bound() > 0
                || (p.shape() != null && p.shape().active()))) ps.constrain(so, ps.so, capacity);
        if (w.elicitEnd() != 0) {
            long end = so + w.elicitEnd();
            if (ps.samples.isEmpty()) {
                ps.deliveredAt = now;
                ps.firstSentAt = now;
            }
            ps.elicitEnd = Math.max(ps.elicitEnd, end);
            boolean bubble = ps.re.bubbleInFlight(ps.cum);
            var sample = new Pipe.Sample(end, now, ps.delivered, ps.deliveredAt, ps.firstSentAt,
                    ps.re.blockEpoch(), bubble, Math.max(0, so - ps.cum), queue, w.suspicion(), end - so, ps.so - end, 0, 0, 0,
                    w.streamData(), p.mp() == null ? 0 : p.out().queuedBytes());
            // Reserve the oldest unacknowledged samples for stall timing. Emergency
            // control may replace the last estimator sample while data stays held.
            if (ps.samples.size() >= capacity) ps.samples.set(ps.samples.size() - 1, sample);
            else ps.samples.add(sample);
        } else if (n != 0 && !ps.samples.isEmpty()) {
            int newest = ps.samples.size() - 1;
            ps.samples.set(newest, ps.samples.get(newest).withTail(so, ps.so, now));
        }
    }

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
            if (top + Math.max(g.lead(), 1) > g.end()) return OptionalLong.of(g.sent());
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

    /** RTT samples and idle-timer evidence from a lane's advance; estimates move with the cumulative point only. */
    void advanced(Pipe p, Pipe.OutLane ol, long position, long delayMicros, long now) {
        int j = 0;
        while (j < ol.activity.size() && ol.activity.get(j) <= position) j++;
        if (j > 0) {
            ol.activity.removeFirst(j);
            port.activity();
        }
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
        long newly = cum - ps.cum;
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
        Pipe.Sample last = null;
        int i = 0;
        while (i < ps.samples.size() && ps.samples.get(i).end() <= cum) last = ps.samples.get(i++);
        boolean complete = last != null;
        if (!complete && covered > 0 && !ps.samples.isEmpty()) {
            // A prompt ACK can cover an eliciting record before the end of its write.
            // The range already has the write's delivery state, and stays in flight for its remaining bytes.
            var prefix = Seq.first(ps.samples);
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
            boolean proven = known && r.severe(Time.sub(rtt, Math.min(ad, peerDelay)))
                    && last.backlog() * 1e9 / ps.re.value() >= 4.0 * r.min();
            boolean sampleOk = p.mp() == null || p.mp().sampleOk(last.sent());
            boolean rateOk = sampleOk || (proven && p.mp().health.out() != Attach.OUT_FAILED);
            if (complete && known && rtt >= 0 && !late && (sampleOk || (last.probe() && ps.paced(i, last, now)))) {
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
                if (first && r.has()) p.firstRtt.settle(null);
                ps.rttSampleEnd = last.end();
                port.rttSampled(p, r.min());
            }
            long iv = Math.max(Time.sub(last.sent(), last.firstSentAt()), Time.sub(now, last.deliveredAt()));
            if (iv > 0 && rateOk) {
                if (last.deliveredAt() < now) {
                    ps.deliveryStart = last.deliveredAt();
                    ps.deliveryEnd = now;
                    ps.deliveryBytes = ps.delivered - last.delivered();
                    boolean constrained = ps.constrained(last.delivered(), cum);
                    ps.deliveryLoad = constrained ? io.zmux.PeerReceiveQuality.Load.LOCALLY_LIMITED
                            : last.bubble() && !proven ? io.zmux.PeerReceiveQuality.Load.APPLICATION_LIMITED
                            : io.zmux.PeerReceiveQuality.Load.UNKNOWN;
                    port.deliverySampled(p, ps.deliveryStart, now, constrained);
                    if (reportQuality) {
                        var loss = port.loss(p.id);
                        var counts = loss != null && loss.start() == ps.deliveryStart && loss.sampledAt() == now
                                && loss.sent() >= 0 && loss.sent() <= VarInt.MAX && loss.lost() >= 0 && loss.lost() <= loss.sent()
                                ? new PeerQuality.Counts(loss.sent(), loss.lost(), loss.connection(), loss.counterGeneration(), loss.source())
                                : null;
                        ps.ensurePeerReport().observe(new PeerQuality.Interval(ps.deliveryStart, now, ps.deliveryBytes, ps.deliveryLoad, counts));
                    }
                }
                ps.re.bind(quality);
                double rate = (ps.delivered - last.delivered()) * 1e9 / iv;
                sampleRate = p.mp() == null ? ps.re.sample(rate, last.bubble(), last.epoch(), proven, now)
                        : ps.re.acknowledge(rate, last, proven, r, sampleRtt, hasRtt && ad <= peerDelay, now);
            }
            if (complete) {
                ps.firstSentAt = last.sent();
                ps.prevSent = last.sent();
                ps.prevAckAt = now;
                ps.prevOk = true;
            }
        }
        ps.samples.discard(i);
        long oldest = ps.samples.isEmpty() ? ps.delivered : Seq.first(ps.samples).delivered();
        while (ps.constrained != null && !ps.constrained.isEmpty() && ps.constrained.getFirst().end() <= oldest)
            ps.constrained.discard(1);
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
        private record Constrained(long start, long end) {}
        private PagedQueue<Constrained> constrained;
        final QualityEvidence qualityEvidence = new QualityEvidence();
        private Session.DeliveryBacklog deliveryBacklog;

        Session.DeliveryBacklog deliveryBacklog() { return deliveryBacklog; }
        void deliveryBacklog(Session.DeliveryBacklog next) { deliveryBacklog = next; }
        int historySize() {
            int ranges = constrained == null ? 0 : constrained.size();
            return Math.max(ranges, Math.max(samples.size(), deliveryEnds.size()));
        }

        private void constrain(long start, long end, int capacity) {
            if (constrained == null) constrained = new PagedQueue<>();
            int last = constrained.size() - 1;
            // Without room for another observation, conservatively classify
            // the intervening bytes as limited. ACK progress stays exact.
            if (last >= 0 && (constrained.get(last).end() == start || constrained.size() >= capacity)) {
                constrained.set(last, new Constrained(constrained.get(last).start(), end));
            } else {
                constrained.add(new Constrained(start, end));
            }
        }

        private boolean constrained(long start, long end) {
            if (constrained == null) return false;
            for (var range : constrained) {
                if (range.start() >= end) break;
                if (range.end() > start) return true;
            }
            return false;
        }

        private long deliveryStart, deliveryEnd, deliveryBytes;
        private io.zmux.PeerReceiveQuality.Load deliveryLoad = io.zmux.PeerReceiveQuality.Load.UNKNOWN;
        private PeerQuality.Send peerReport;

        PeerQuality.Send peerReport() { return peerReport; }

        PeerQuality.Send ensurePeerReport() {
            if (peerReport == null) peerReport = new PeerQuality.Send();
            return peerReport;
        }

        /** Test seam: takes a scripted ACK interval as the acknowledgement path takes a measured one. */
        void recordDelivery(long start, long end, long bytes) {
            deliveryStart = start;
            deliveryEnd = end;
            deliveryBytes = bytes;
            deliveryLoad = io.zmux.PeerReceiveQuality.Load.UNKNOWN;
        }

        void backlogged() { deliveryLoad = io.zmux.PeerReceiveQuality.Load.BACKLOGGED; }
        void creditLimited() { deliveryLoad = io.zmux.PeerReceiveQuality.Load.CREDIT_LIMITED; }
        private long deliveredAt;
        private long firstSentAt;
        private RttEstimator rtt = new RttEstimator();
        private final RateEstimator re = new RateEstimator();
        private final LongList deliveryEnds = new LongList();
        private long ackedElicitEnd, rttSampleEnd;
        long ackedElicitEnd() { return ackedElicitEnd; }
        long rttSampleEnd() { return rttSampleEnd; }

        private long elicitEnd;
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
            constrained = null;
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
            var delivery = deliveryStart >= stableSince && deliveryStart < deliveryEnd && now < expires
                    ? java.util.Optional.of(new PathEvidence.Delivery(deliveryStart, deliveryEnd, deliveryBytes,
                            deliveryBytes * 1e9 / (deliveryEnd - deliveryStart), expires,
                            deliveryLoad))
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
