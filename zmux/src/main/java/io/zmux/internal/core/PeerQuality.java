package io.zmux.internal.core;

import io.zmux.PeerReceiveQuality;
import io.zmux.PipeId;
import io.zmux.QualityReference;
import io.zmux.SessionTarget;
import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameType;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/** Session-wide report pacing and receive accounting for the negotiated PIPE_QUALITY extension. */
final class PeerQuality {
    private static final long US = Time.MICROSECOND;

    record Counts(long sent, long lost, Object connection, long generation, Object source) {
        boolean compatible(Counts other) {
            return other != null && connection.equals(other.connection) && generation == other.generation
                    && source.equals(other.source);
        }
    }

    record Interval(long start, long end, long delivered, PeerReceiveQuality.Load load, Counts loss) {
        Interval withoutLoss() { return new Interval(start, end, delivered, load, null); }

        Interval merge(Interval next) {
            if (next.start != end || Time.sub(next.end, start) > Time.SECOND
                    || (load != PeerReceiveQuality.Load.BACKLOGGED && next.load != PeerReceiveQuality.Load.BACKLOGGED)) return next;
            Counts pair = loss != null && loss.compatible(next.loss)
                    && loss.sent <= VarInt.MAX - next.loss.sent && loss.lost <= VarInt.MAX - next.loss.lost
                    ? new Counts(loss.sent + next.loss.sent, loss.lost + next.loss.lost,
                            loss.connection, loss.generation, loss.source) : null;
            return new Interval(start, next.end, Time.add(delivered, next.delivered), load.weakest(next.load), pair);
        }
    }

    static final class Send {
        private Interval pending;
        private long end = Long.MIN_VALUE;
        private Counts reportedLoss;
        private long reportedLossEnd;

        private boolean lossAlreadyCovered(Interval interval) {
            return interval.loss != null && interval.start < reportedLossEnd && interval.loss.compatible(reportedLoss);
        }

        void observe(Interval next) {
            if (next.start < end) return; // Delivery estimator samples may overlap.
            long length = Time.sub(next.end, next.start) / US;
            if (length == 0 || length > FrameEncoder.MAX_QUALITY_INTERVAL
                    || (next.delivered == 0 && next.load == PeerReceiveQuality.Load.APPLICATION_LIMITED)) return;
            pending = pending == null ? next : pending.merge(next);
            end = next.end;
        }
    }

    static final class Receive {
        private long bytes, accepted, sequence, boundDiscards;
        private Report report;
        private PhysicalLoss loss;

        void receivedBytes(long count) { bytes = Time.add(bytes, count); }
        long accepted() { return accepted; }
        long sequence() { return sequence; }
        long boundDiscards() { return boundDiscards; }
        Report report() { return report; }
        final QualityEvidence evidence = new QualityEvidence();
        private long nextTimingGeneration;
        long nextTimingGeneration() { return ++nextTimingGeneration; }
    }

    record Report(long sequence, long start, long end, long expires, long delivered, long interval, PeerReceiveQuality.Load load) {}
    record PhysicalLoss(long scopePipe, long sequence, long start, long end, long expires, long sent, long lost) {}

    private record Entry(Pipe pipe, Interval interval, long duration, long delay, Counts pair) {
        int size() {
            return VarInt.length(pipe.id) + VarInt.length(duration) + VarInt.length(delay)
                    + VarInt.length(interval.delivered) + 2 + (pair == null ? 0 : VarInt.length(pair.sent) + VarInt.length(pair.lost));
        }

        void encode(ByteBuffer out) {
            FrameEncoder.pipeQualityEntry(out, pipe.id, duration, delay, interval.delivered, interval.load.wire(),
                    pair == null ? 0 : 1, pair == null ? 0 : pair.sent, pair == null ? 0 : pair.lost);
        }
    }

    record Batch(long sequence, int size, List<Entry> entries) {
        void encode(ByteBuffer out) {
            FrameEncoder.pipeQualityHeader(out, sequence, entries.size());
            for (Entry entry : entries) entry.encode(out);
        }
    }

    private final SharedMemory.Receive budget;
    private final PipeTable table;
    private final SessionStats stats;
    private final List<Pipe> pipes;
    private final Frame.QualityEntries entries = new Frame.QualityEntries();
    private final long window, maxAge;
    private long batchSequence, lastBatch;
    private long reclaimAt = Time.NEVER;
    private Object lossSource;

    PeerQuality(PipeTable table, SessionStats stats, long window, long maxAge, SharedMemory.Receive budget) {
        this.budget = budget;
        this.table = table;
        this.stats = stats;
        this.pipes = table.all();
        this.window = window;
        this.maxAge = maxAge;
    }

    long window() { return window; }

    boolean reserveRate(long now) {
        if (budget != null && !budget.reserveReceiveView(RateEstimator.CHARGE)) return false;
        track(Time.add(now, RateEstimator.WINDOW + 1));
        return true;
    }

    void releaseRate() {
        if (budget != null) budget.releaseView(RateEstimator.CHARGE);
    }

    long deadline() { return reclaimAt; }

    void track(long expiry) { reclaimAt = Math.min(reclaimAt, expiry); }

    void expire(long now) {
        if (now < reclaimAt) return;
        reclaimAt = Time.NEVER;
        for (var pipe : pipes) {
            if (pipe.out() != null) {
                var send = pipe.out().snd;
                track(send.qualityEvidence.expire(now));
                send.re().expire(now);
                track(send.re().nextExpiry());
            }
            if (pipe.in() == null) continue;
            if (pipe.in().quality() != null) track(pipe.in().quality().evidence.expire(now));
            for (var lane : pipe.in().lanes) {
                if (lane.timing() != null) track(lane.timing().expire(now, window));
            }
        }
    }

    Batch plan(long now, int room) {
        int budget = Math.min(room, FrameEncoder.MAX_QUALITY_SIZE);
        if (batchSequence == VarInt.MAX || (batchSequence != 0 && Time.sub(now, lastBatch) < Time.SECOND)
                || budget < VarInt.length(FrameType.PIPE_QUALITY) + VarInt.length(batchSequence + 1) + 7) return null;
        var candidates = new ArrayList<Pipe>();
        for (Pipe pipe : pipes) {
            if (pipe.out() != null && pipe.out().snd.peerReport() != null && pipe.out().snd.peerReport().pending != null) candidates.add(pipe);
        }
        if (candidates.isEmpty()) return null;
        candidates.sort(Comparator.comparingLong(p -> p.id));
        var chosen = new ArrayList<Entry>();
        int size = VarInt.length(FrameType.PIPE_QUALITY) + VarInt.length(batchSequence + 1);
        Object source = lossSource;
        for (Pipe pipe : candidates) {
            Send send = pipe.out().snd.peerReport();
            Interval interval = send.pending;
            long reportDelay = Time.sub(now, interval.end);
            if (reportDelay < 0) continue;
            Counts pair = interval.loss;
            if (pair != null) {
                if ((source != null && !source.equals(pair.source))
                        || send.lossAlreadyCovered(interval) || alreadyReported(chosen, interval, pair)) pair = null;
            }
            var entry = new Entry(pipe, interval, Time.sub(interval.end, interval.start) / US, reportDelay / US, pair);
            if (size + entry.size() + VarInt.length(chosen.size() + 1L) > budget && pair != null) {
                pair = null;
                entry = new Entry(pipe, interval, entry.duration, entry.delay, null);
            }
            if (size + entry.size() + VarInt.length(chosen.size() + 1L) > budget) continue;
            chosen.add(entry);
            size += entry.size();
            if (pair != null) source = pair.source;
        }
        return chosen.isEmpty() ? null : new Batch(batchSequence + 1, size + VarInt.length(chosen.size()), chosen);
    }

    private static boolean alreadyReported(List<Entry> chosen, Interval interval, Counts pair) {
        for (Entry entry : chosen) {
            if (entry.interval.start < interval.end && interval.start < entry.interval.end && pair.compatible(entry.pair)) return true;
        }
        return false;
    }

    void commit(Batch batch, long now) {
        batchSequence = batch.sequence;
        lastBatch = now;
        for (Entry entry : batch.entries) {
            entry.pipe.out().snd.peerReport().pending = null;
            if (entry.pair != null) {
                lossSource = entry.pair.source;
                for (Pipe pipe : pipes) {
                    if (pipe.out() == null || pipe.qualityCarrier(true) != entry.pipe.qualityCarrier(true)) continue;
                    var send = pipe.out().snd.ensurePeerReport();
                    if (!entry.pair.compatible(send.reportedLoss) || entry.interval.end > send.reportedLossEnd) {
                        send.reportedLoss = entry.pair;
                        send.reportedLossEnd = entry.interval.end;
                    }
                    var pending = send.pending;
                    if (pending != null && pending.start < entry.interval.end && entry.interval.start < pending.end
                            && entry.pair.compatible(pending.loss)) send.pending = pending.withoutLoss();
                }
            }
        }
    }

    boolean timedAck(Pipe p, Pipe.InLane lane, long now, long timestamp) {
        var update = lane.ensureTiming(budget).observe(now, timestamp, srtt(p), window);
        if (update == ReceiveTiming.Update.RESET && lane.qualityGeneration() != 0) {
            incoming(p).evidence.invalidate(PathEvidence.Field.QUEUE_DELAY, lane.qualityGeneration());
            lane.qualityGeneration(0);
        }
        if (update != ReceiveTiming.Update.REPEATED) track(Time.add(now, window));
        return update != ReceiveTiming.Update.REPEATED;
    }

    static Receive incoming(Pipe pipe) {
        return pipe.in().ensureQuality();
    }

    static long srtt(Pipe pipe) {
        if (pipe.out() == null) return -1;
        RttEstimator rtt = pipe.out().snd.rtt();
        return rtt.has() ? rtt.smoothed() : -1;
    }

    boolean receive(Pipe path, Pipe.InLane lane, Frame frame, long now, long margin) {
        var estimate = lane.timing() == null ? null : lane.timing().estimate(now, window);
        long srtt = srtt(path);
        long delay = estimate != null && estimate.downlink() >= 0 ? estimate.downlink() : srtt < 0 ? -1 : srtt / 2;
        entries.reset(frame);
        boolean accepted = false;
        while (entries.next()) {
            Pipe pipe = table.get(entries.pipe);
            if (pipe == null || pipe.in() == null || entries.lost > entries.sent
                    || (pipe.mp() != null && (pipe.mp().retired() || pipe.mp().handshaking()))) continue;
            Receive receive = incoming(pipe);
            if (frame.seq <= receive.sequence) continue;
            if (entries.delivered > Time.add(receive.bytes, margin) - receive.accepted) {
                receive.boundDiscards++;
                stats.qualityDeliveryExceeded();
                continue;
            }
            receive.sequence = frame.seq;
            accepted = true;
            receive.accepted += entries.delivered;
            receive.report = null;
            // A delay that uses the entire validity interval cannot produce an observation.
            if (delay < 0 || delay >= maxAge || entries.delay > (maxAge - delay - 1) / US) continue;
            long end = Time.sub(Time.sub(now, entries.delay * US), delay);
            long start = Time.sub(end, entries.interval * US);
            long expires = Time.add(end, maxAge);
            receive.report = new Report(frame.seq, start, end, expires, entries.delivered, entries.interval,
                    PeerReceiveQuality.Load.fromWire(entries.load));
            if (entries.flags == 1) applyLoss(pipe, frame.seq, start, end, expires, entries.sent, entries.lost);
        }
        return accepted;
    }

    PeerReceiveQuality view(Pipe pipe, long now, long rttValidity) {
        Receive receive = incoming(pipe);
        var rtt = pipe.out() == null ? null : pipe.out().snd.rtt();
        PeerReceiveQuality.Timing measured = null;
        if (rtt != null && rtt.has() && now < Time.add(rtt.sampledAt(), rttValidity)) {
            long at = rtt.sampledAt();
            long expires = Time.add(at, rttValidity);
            var ref = reference(pipe, PathEvidence.Field.CURRENT_RTT, rtt.smoothed(), at, expires, 0, now);
            if (ref != null) measured = new PeerReceiveQuality.Timing(Duration.ofNanos(rtt.smoothed()), ref);
        }
        Pipe.InLane selected = null;
        ReceiveTiming.Estimate best = null;
        for (Pipe.InLane lane : pipe.in().lanes) {
            var estimate = lane.timing() == null ? null : lane.timing().estimate(now, window);
            if (estimate != null && (best == null || estimate.at() > best.at())) {
                best = estimate;
                selected = lane;
            }
        }
        PeerReceiveQuality.Timing queue = null;
        if (best != null) {
            if (selected.qualityGeneration() == 0) selected.qualityGeneration(receive.nextTimingGeneration());
            var ref = reference(pipe, PathEvidence.Field.QUEUE_DELAY, best, best.at(), best.expires(), selected.qualityGeneration(), now);
            if (ref != null) queue = new PeerReceiveQuality.Timing(Duration.ofNanos(best.queue()), ref);
        }
        var report = receive.report;
        PeerReceiveQuality.Delivery delivery = null;
        PeerReceiveQuality.LoadObservation load = null;
        if (report != null && now < report.expires) {
            var ref = reference(pipe, PathEvidence.Field.DELIVERY, report, report.end, report.expires, 0, now);
            if (ref != null) delivery = new PeerReceiveQuality.Delivery(report.start, report.delivered, report.delivered * 1e6 / report.interval, ref);
            var loadRef = reference(pipe, PathEvidence.Field.LOAD, report, report.end, report.expires, 0, now);
            if (loadRef != null) load = new PeerReceiveQuality.LoadObservation(report.load, loadRef);
        }
        var loss = receive.loss;
        PeerReceiveQuality.PhysicalLoss physical = null;
        if (loss != null && now < loss.expires) {
            var ref = reference(pipe, PathEvidence.Field.LOSS, loss, loss.end, loss.expires, 0, now);
            if (ref != null) physical = new PeerReceiveQuality.PhysicalLoss(PipeId.of(loss.scopePipe), loss.sequence,
                    loss.start, loss.end, loss.sent, loss.lost, ref);
        }
        return new PeerReceiveQuality(pipe.id, Optional.ofNullable(measured), Optional.ofNullable(queue), Optional.ofNullable(delivery),
                Optional.ofNullable(load), Optional.ofNullable(physical));
    }

    private QualityReference reference(Pipe pipe, PathEvidence.Field field, Object value, long at,
                                       long expires, long subGeneration, long now) {
        var sample = incoming(pipe).evidence.observeReceive(field, value, at, expires, subGeneration, now, budget);
        if (sample == null) return null;
        track(expires);
        return new QualityReference(SessionTarget.QualityInput.Field.valueOf(field.name()), sample.identity(),
                PipeId.of(pipe.id), at, expires, subGeneration);
    }

    private void applyLoss(Pipe pipe, long sequence, long start, long end, long expires, long sent, long lost) {
        Object scope = pipe.qualityCarrier(false);
        var sample = new PhysicalLoss(pipe.id, sequence, start, end, expires, sent, lost);
        for (Pipe p : pipes) {
            if (p.in() == null || p.qualityCarrier(false) != scope) continue;
            var incoming = incoming(p);
            if (incoming.loss == null || incoming.loss.sequence < sequence) incoming.loss = sample;
        }
    }
}
