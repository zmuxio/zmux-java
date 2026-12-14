package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.VarInt;
import io.zmux.shaping.RecordPlan;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** One scheduler selection. Cuts refer to the same frame payloads in both encodings. */
final class RecordGroup {
    static final class Frame {
        final long id, offset;
        final int preamble;
        final ByteBuffer control;
        final byte[] datagram;
        final boolean original, elicits, setup;
        private boolean quality, fin, constrained;
        private java.util.function.Consumer<WriteHandoff> event;

        void onHandoff(java.util.function.Consumer<WriteHandoff> next) {
            event = event == null ? next : event.andThen(next);
        }
        private int length, own;
        final ArrayList<SendQueue.Peek> parts = new ArrayList<>();
        final ArrayList<FrameDesc> history = new ArrayList<>();
        private CarrierCharge datagramCharge;
        private int chargedBytes;

        Frame(ByteBuffer control, byte[] datagram, long id, long offset, int preamble,
              boolean original, boolean elicits, boolean setup) {
            this.control = control;
            this.datagram = datagram;
            this.id = id;
            this.offset = offset;
            this.preamble = preamble;
            this.original = original;
            this.elicits = elicits;
            this.setup = setup;
            length = control != null ? control.remaining() : datagram != null ? datagram.length : 0;
        }

        boolean stream() { return control == null && datagram == null; }
        int length() { return length; }
        boolean fin() { return fin; }
        boolean quality() { return quality; }
        int own() { return own; }

        void appendStream(SendQueue.Peek fragment, int bytes, boolean finish) {
            if (fragment != null) parts.add(fragment);
            length += bytes;
            fin = finish;
        }

        void qualityOpportunity(boolean value) { quality = value; }
        void ownPayload(int bytes) { own = Math.max(0, bytes); }
        void constrainDelivery() { constrained = true; }

        void chargeDatagram(CarrierCharge charge, int bytes) {
            datagramCharge = charge;
            chargedBytes = bytes;
        }

        void attachCharge(Batch batch) { batch.charge(datagramCharge, 0, chargedBytes); }

        void handOff(WriteHandoff handoff, boolean firstPart) {
            if (firstPart && event != null) event.accept(handoff);
            if (constrained) handoff.constrainDelivery();
        }

        int header(int at, int n, boolean explicit) {
            if (control != null) return 0;
            return stream() ? FrameEncoder.streamHeaderLength(id, offset + at, n, explicit)
                    : 1 + (explicit ? VarInt.length(n) : 0);
        }

        int size(boolean explicit) { return header(0, length, explicit) + length; }
    }

    record Part(Frame frame, int from, int length) {
        int size(boolean explicit) { return frame.header(from, length, explicit) + length; }

        List<FrameDesc> history() {
            if (length == frame.length) return frame.history;
            var result = new ArrayList<FrameDesc>();
            long start = frame.offset + from, end = start + length;
            for (var d : frame.history) {
                long lo = Math.max(start, d.off()), hi = Math.min(end, d.off() + d.n());
                if (lo < hi || (hi == lo && d.fin() && end == d.off() + d.n())) {
                    result.add(new FrameDesc(d.kind(), d.bidi(), d.fin() && hi == d.off() + d.n(),
                            d.id(), lo, hi - lo, d.val()));
                }
            }
            return result;
        }
    }

    static final class PlannedRecord {
        final RecordPlan plan;
        final boolean writeStart;
        final long wait;
        final ArrayList<Part> parts = new ArrayList<>();
        private int frames, sizeExtra, headerExtra;

        PlannedRecord(RecordPlan plan, boolean writeStart, long wait) {
            this.plan = plan;
            this.writeStart = writeStart;
            this.wait = wait;
        }

        int prefix() {
            if (parts.isEmpty()) return 0;
            var tail = Seq.last(parts);
            return frames + tail.size(true) - tail.size(false);
        }

        void add(Part part) {
            frames = prefix() + part.size(false);
            parts.add(part);
        }

        int frames() { return frames; }
        int sizeExtra() { return sizeExtra; }
        int headerExtra() { return headerExtra; }

        int assignFramingExtra(int sizeBytes, long remaining) {
            var first = Seq.first(parts);
            if (first.from() != 0) {
                headerExtra = (int) Math.min(remaining, first.frame().header(first.from(), first.length(), false));
            }
            sizeExtra = (int) Math.min(remaining - headerExtra, sizeBytes);
            return headerExtra + sizeExtra;
        }
    }

    final ArrayList<Frame> frames = new ArrayList<>();
    private int prefix;

    void add(Frame f) {
        if (!frames.isEmpty()) prefix += Seq.last(frames).size(true);
        frames.add(f);
    }

    int size(boolean explicit) { return frames.isEmpty() ? 0 : prefix + Seq.last(frames).size(explicit); }

    List<PlannedRecord> layout(RecordWriter w, Shaping.PipeShape shape) {
        var result = new ArrayList<PlannedRecord>();
        var info = shape.carrierInfo(w);
        var r = new PlannedRecord(shape.recordPlan(), w.writeStart() || info.writesEachRecord(), 0);
        result.add(r);
        for (var frame : frames) {
            int from = 0;
            for (;;) {
                int left = frame.length - from;
                int cap = Math.min(w.recMax(), shape.maxFrames(r.plan, info.overhead(r.writeStart)));
                int room = cap - r.prefix() - frame.header(from, left, false);
                boolean fits = left <= room;
                // Independent frames keep their ordinary boundaries when they fit a fresh record.
                boolean cut = w.mayCutStream() && frame.stream() && !fits && room > 0 && (from != 0 || room >= frame.preamble)
                        && (r.parts.isEmpty() || frame.size(false) > cap);
                if (!r.parts.isEmpty() && (r.plan.isFlush() || (!fits && !cut))) {
                    r = next(w, shape, result, info);
                    continue;
                }
                int take = cut ? room : left;
                r.add(new Part(frame, from, take));
                from += take;
                if (from == frame.length) break;
                r = next(w, shape, result, info);
            }
        }
        return result;
    }

    private static PlannedRecord next(RecordWriter w, Shaping.PipeShape shape, ArrayList<PlannedRecord> records, CarrierInfo info) {
        var previous = Seq.last(records);
        boolean start = previous.plan.isFlush() || info.framing() == Framing.RECORDS;
        var plan = previous.plan.isStop() ? new RecordPlan() : shape.sample(w, records.size(), start);
        long wait = w.mayDelay() ? shape.suffixWait(w, plan) : 0;
        var next = new PlannedRecord(plan, start || wait > previous.wait, Math.max(wait, previous.wait));
        records.add(next);
        return next;
    }

    PlannedRecord ordinary(RecordPlan plan, boolean start) {
        var r = new PlannedRecord(plan, start, 0);
        for (var f : frames) r.add(new Part(f, 0, f.length));
        return r;
    }
}
