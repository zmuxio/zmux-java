package io.zmux.internal.core;

import io.zmux.PeerReceiveQuality;
import io.zmux.PipeId;
import io.zmux.control.QualityReference;
import io.zmux.control.SessionTarget;
import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.util.Seq;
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
import java.util.function.LongUnaryOperator;

/**
 * Session-wide report pacing and receive accounting for the negotiated PIPE_QUALITY extension. Delivery spans of pipes
 * and losses of carriers are separate tables of a report: either can be empty, and neither waits for the other.
 */
final class PeerQuality {
    private static final long US = Time.MICROSECOND;

    /**
     * A span of delivery windows a delivery entry reports: start and end on the local clock, interval its duration
     * (timed on the peer's clock when the windows were), delivered the bytes acknowledged within it. Mutable and
     * reused by its pipe's {@link Send}.
     */
    static final class Span {
        private long start, end, interval, delivered;
        private PeerReceiveQuality.Load load = PeerReceiveQuality.Load.UNKNOWN;

        private void set(long start, long end, long interval, long delivered, PeerReceiveQuality.Load load) {
            this.start = start;
            this.end = end;
            this.interval = interval;
            this.delivered = delivered;
            this.load = load;
        }

        /** Takes in the window that follows; false when the two exceed what one span reports. */
        private boolean extend(long end, long interval, long delivered, PeerReceiveQuality.Load load) {
            long total = this.interval + interval;
            if (total > DeliveryWindow.TARGET || this.delivered > VarInt.MAX - delivered) return false;
            this.end = end;
            this.interval = total;
            this.delivered += delivered;
            this.load = this.load.weakest(load);
            return true;
        }

        long start() { return start; }

        long end() { return end; }

        long interval() { return interval; }

        long delivered() { return delivered; }

        PeerReceiveQuality.Load load() { return load; }
    }

    /**
     * The spans one pipe reports. A window chained to the pending span extends it, its interval and bytes added and
     * the weakest load taken, while the span stays within DeliveryWindow.TARGET; otherwise the pending span is complete
     * and waits as the ready one. A report carries one span of a pipe and reports are at least 1 s apart, so a span
     * completed while the ready one waits replaces it: reports are the latest samples, not an account of every byte.
     */
    static final class Send {
        private Span pending, ready, spare;

        /** The span the next report carries: the ready one first; null when there is none. */
        Span report() { return ready != null ? ready : pending; }

        void reported() {
            Span done = report();
            if (ready != null) ready = null;
            else pending = null;
            spare = done;
        }

        /** Adds a delivery window; chained: it starts where the previous window of the pipe ended. */
        void observe(long start, long end, long interval, long delivered, PeerReceiveQuality.Load load, boolean chained) {
            if (interval < US || delivered < 0 || delivered > VarInt.MAX
                    || (delivered == 0 && load == PeerReceiveQuality.Load.APPLICATION_LIMITED)) return;
            if (pending != null) {
                if (chained && pending.extend(end, interval, delivered, load)) return;
                Span old = ready;
                ready = pending;
                pending = old;
            }
            if (pending == null) {
                pending = spare != null ? spare : new Span();
                spare = null;
            }
            pending.set(start, end, interval, delivered, load);
        }
    }

    static final class Receive {
        private long bytes, accepted, sequence, boundDiscards;
        private Report report;
        private CarrierReport carrier;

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

    /** The loss reports of one inbound carrier, shared by the pipes on it and ordered by their own sequence. */
    private static final class CarrierReport {
        private long sequence;
        private PhysicalLoss loss;
    }

    /** An entry of either table; its times are the microseconds it carries. */
    private sealed interface Entry {
        int size();
        void encode(ByteBuffer out);
        void reported();
    }

    private record DeliveryEntry(Pipe pipe, Span span, long interval, long delay) implements Entry {
        @Override public int size() {
            return entrySize(pipe.id, interval, delay, span.delivered, span.load.wire());
        }

        @Override public void encode(ByteBuffer out) {
            FrameEncoder.pipeQualityDelivery(out, pipe.id, interval, delay, span.delivered, span.load.wire());
        }

        @Override public void reported() { pipe.out().snd.peerReport().reported(); }
    }

    private record LossEntry(long pipe, LossBaseline.Loss loss, long interval, long delay) implements Entry {
        @Override public int size() {
            return entrySize(pipe, interval, delay, loss.sent(), loss.lost());
        }

        @Override public void encode(ByteBuffer out) {
            FrameEncoder.pipeQualityLoss(out, pipe, interval, delay, loss.sent(), loss.lost());
        }

        @Override public void reported() { loss.reported(); }
    }

    /** The size of an entry of either table, which have five fields each. */
    private static int entrySize(long pipe, long interval, long delay, long count, long last) {
        return VarInt.length(pipe) + VarInt.length(interval) + VarInt.length(delay) + VarInt.length(count) + VarInt.length(last);
    }

    private static int reportSize(long sequence, int deliveries, int losses, int entryBytes) {
        return VarInt.length(FrameType.PIPE_QUALITY) + VarInt.length(sequence) + VarInt.length(deliveries) + VarInt.length(losses)
                + entryBytes;
    }

    /** A report being filled within its room; what does not fit stays due and leaves the report incomplete. */
    static final class Batch {
        private final long sequence;
        private final int room;
        private final List<Entry> deliveries = new ArrayList<>(), losses = new ArrayList<>();
        private int entryBytes;
        private boolean incomplete;

        private Batch(long sequence, int room) {
            this.sequence = sequence;
            this.room = room;
        }

        private void fill(List<Entry> table, List<? extends Entry> due) {
            for (Entry entry : due) {
                int bytes = entry.size();
                table.add(entry);
                entryBytes += bytes;
                if (size() <= room) continue;
                Seq.removeLast(table);
                entryBytes -= bytes;
                incomplete = true;
            }
        }

        int size() { return reportSize(sequence, deliveries.size(), losses.size(), entryBytes); }

        void encode(ByteBuffer out) {
            FrameEncoder.pipeQualityHeader(out, sequence);
            encode(out, deliveries);
            encode(out, losses);
        }

        private static void encode(ByteBuffer out, List<Entry> table) {
            VarInt.put(out, table.size());
            for (Entry entry : table) entry.encode(out);
        }
    }

    private final SharedMemory.Receive budget;
    private final PipeTable table;
    private final SessionStats stats;
    private final List<Pipe> pipes;
    private final Frame.QualityEntries entries = new Frame.QualityEntries();
    private final long window, maxAge;
    private long batchSequence, lastBatch;
    /** Which table takes the room of the next report first: it changes after a report that left out an entry. */
    private boolean lossesFirst;
    private long reclaimAt = Time.NEVER;
    /** A carrier sample time on the session clock. */
    private final LongUnaryOperator sampleClock;

    PeerQuality(PipeTable table, SessionStats stats, long window, long maxAge, SharedMemory.Receive budget,
                LongUnaryOperator sampleClock) {
        this.sampleClock = sampleClock;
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

    /** The report a record with this much room carries, null when none is due or nothing fits. */
    Batch plan(long now, int room) {
        if (room <= 0 || batchSequence == VarInt.MAX || (batchSequence != 0 && Time.sub(now, lastBatch) < Time.SECOND)) return null;
        if (!fitsOne(now, Math.min(room, FrameEncoder.MAX_QUALITY_SIZE) - reportSize(batchSequence + 1, 1, 0, 0))) return null;
        var deliveries = dueDeliveries(now);
        var losses = dueLosses(now);
        var batch = new Batch(batchSequence + 1, Math.min(room, FrameEncoder.MAX_QUALITY_SIZE));
        if (lossesFirst) batch.fill(batch.losses, losses);
        batch.fill(batch.deliveries, deliveries);
        if (!lossesFirst) batch.fill(batch.losses, losses);
        return batch;
    }

    /**
     * Whether an entry is due that takes at most {@code room}. A shaping allowance can stay too small for any for long,
     * with every record asking, so this builds no entries.
     */
    private boolean fitsOne(long now, int room) {
        for (Pipe pipe : pipes) {
            var send = pipe.out() == null ? null : pipe.out().snd.peerReport();
            var span = send == null ? null : send.report();
            if (span != null && span.end <= now && entrySize(pipe.id, span.interval / US, Time.sub(now, span.end) / US, span.delivered,
                    span.load.wire()) <= room) return true;
            var loss = pipe.lossBaseline() == null || !namesCarrier(pipe) ? null : pipe.lossBaseline().due();
            if (loss != null && entrySize(pipe.id, loss.interval() / US, lossDelay(loss, now) / US, loss.sent(), loss.lost()) <= room) return true;
        }
        return false;
    }

    /** How long before {@code now} the interval of a loss ended; the sampler can finish after the session read its clock. */
    private long lossDelay(LossBaseline.Loss loss, long now) {
        return Math.max(0, Time.sub(now, sampleClock.applyAsLong(loss.to().at())));
    }

    private List<DeliveryEntry> dueDeliveries(long now) {
        List<DeliveryEntry> due = List.of();
        for (Pipe pipe : pipes) {
            var send = pipe.out() == null ? null : pipe.out().snd.peerReport();
            var span = send == null ? null : send.report();
            if (span == null || span.end > now) continue;
            if (due.isEmpty()) due = new ArrayList<>();
            due.add(new DeliveryEntry(pipe, span, span.interval / US, Time.sub(now, span.end) / US));
        }
        if (due.size() > 1) due.sort(Comparator.comparingLong(entry -> entry.pipe.id));
        return due;
    }

    /** One entry for each carrier with a loss to report, under the lowest of its pipes. */
    private List<LossEntry> dueLosses(long now) {
        List<LossEntry> due = List.of();
        for (Pipe pipe : pipes) {
            var loss = pipe.lossBaseline() == null || !namesCarrier(pipe) ? null : pipe.lossBaseline().due();
            if (loss == null) continue;
            if (due.isEmpty()) due = new ArrayList<>();
            int known = 0;
            while (known < due.size() && due.get(known).loss.carrier() != loss.carrier()) known++;
            if (known < due.size() && due.get(known).pipe < pipe.id) continue;
            var entry = new LossEntry(pipe.id, loss, loss.interval() / US, lossDelay(loss, now) / US);
            if (known < due.size()) due.set(known, entry);
            else due.add(entry);
        }
        if (due.size() > 1) due.sort(Comparator.comparingLong(LossEntry::pipe));
        return due;
    }

    /** Whether the peer has the pipe's attachment, so that a loss entry can name it. */
    private static boolean namesCarrier(Pipe pipe) {
        Attach a = pipe.mp();
        if (pipe.out() == null) return false;
        return a == null || (!a.retired() && !a.handshaking() && !a.health.abandonSent() && !a.health.abandonRecv()
                && (a.out() == Attach.OUT_ACTIVE || a.out() == Attach.OUT_SUSPECT || a.out() == Attach.OUT_DRAINING));
    }

    void commit(Batch batch, long now) {
        batchSequence = batch.sequence;
        lastBatch = now;
        if (batch.incomplete) lossesFirst = !lossesFirst;
        for (Entry entry : batch.deliveries) entry.reported();
        for (Entry entry : batch.losses) entry.reported();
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
        while (entries.nextDelivery()) {
            Pipe pipe = reported(entries.pipe);
            if (pipe == null) continue;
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
            long end = intervalEnd(now, delay);
            receive.report = end == Time.NEVER ? null : new Report(frame.seq, Time.sub(end, entries.interval * US), end,
                    Time.add(end, maxAge), entries.delivered, entries.interval, PeerReceiveQuality.Load.fromWire(entries.load));
        }
        while (entries.nextLoss()) {
            Pipe pipe = reported(entries.pipe);
            if (pipe == null || entries.lost > entries.sent) continue;
            var carrier = carrierReport(pipe);
            if (carrier == null) {
                carrier = new CarrierReport();
                incoming(pipe).carrier = carrier;
            }
            if (frame.seq <= carrier.sequence) continue;
            carrier.sequence = frame.seq;
            accepted = true;
            long end = intervalEnd(now, delay);
            if (end != Time.NEVER) {
                carrier.loss = new PhysicalLoss(pipe.id, frame.seq, Time.sub(end, entries.interval * US), end,
                        Time.add(end, maxAge), entries.sent, entries.lost);
            }
        }
        return accepted;
    }

    /** The current inbound attachment an entry names, null when there is none. */
    private Pipe reported(long id) {
        Pipe pipe = table.get(id);
        return pipe == null || pipe.in() == null || (pipe.mp() != null && (pipe.mp().retired() || pipe.mp().handshaking())) ? null : pipe;
    }

    /** The loss reports of the carrier the pipe receives on, whichever of its pipes they named; null before the first. */
    private CarrierReport carrierReport(Pipe pipe) {
        var own = incoming(pipe);
        if (own.carrier != null) return own.carrier;
        Object scope = pipe.receiveCarrier();
        for (Pipe other : pipes) {
            var quality = other.in() == null ? null : other.in().quality();
            if (quality == null || quality.carrier == null || other.receiveCarrier() != scope) continue;
            own.carrier = quality.carrier;
            break;
        }
        return own.carrier;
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
        var carrier = carrierReport(pipe);
        var loss = carrier == null ? null : carrier.loss;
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

    /**
     * The local time the interval of the current entry ended, given the one-way delay of the record, negative when
     * unknown. NEVER when it is past its validity already or no clock reading can precede the interval.
     */
    private long intervalEnd(long now, long delay) {
        if (delay < 0 || delay >= maxAge || entries.delay > (maxAge - delay - 1) / US || entries.interval > Long.MAX_VALUE / US) return Time.NEVER;
        return Time.sub(Time.sub(now, entries.delay * US), delay);
    }
}
