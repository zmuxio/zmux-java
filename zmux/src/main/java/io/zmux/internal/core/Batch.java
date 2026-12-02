package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;

import io.zmux.internal.buffer.WriteWorkspace;
import io.zmux.internal.wire.VarInt;
import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.RuntimeReason;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The output of one transmit poll: records for one outbound lane, as header bytes
 * in an arena and referenced payloads. A transport writes its segments and then reports
 * the write. The encoder arena and the referenced blocks remain live until the write
 * receipt and all provider handles have returned.
 */
public final class Batch implements io.zmux.carrier.OutboundBatch {
    private ByteBuffer arena = ByteBuffer.allocate(512);
    /** A read-only view of the arena's array, for segment views (null until needed). */
    private ByteBuffer arenaView;
    /** The active write and its provider handles share this encoder workspace. */
    private WriteWorkspace workspace;
    private boolean encoded;
    private boolean ownerReturned;
    private boolean bounded;
    private final Runnable returnPins = this::finishEncoding;
    private static final int MAX_ARENA = Session.DEFAULT_BATCH + Long.BYTES;

    /** Codec entries include frame/fragment staging, receipts and gather views. */
    static final int MAX_CODEC_ENTRIES = Session.DEFAULT_BATCH / 256;
    /** Includes both arenas during growth, metadata arrays, and their growth overlap. */
    public static final long ENCODING_WORKSPACE = 2L * MAX_ARENA + MAX_CODEC_ENTRIES * 512L + 4096;

    int codecEntries() { return bounded ? MAX_CODEC_ENTRIES : Integer.MAX_VALUE; }

    public void workspace(WriteWorkspace workspace) {
        if (this.workspace != null) throw new IllegalStateException("batch already has a workspace");
        this.workspace = workspace;
        bounded = true;
    }

    public boolean ready() { return workspace == null || workspace.available(); }
    // Segments: either ext (a referenced view) or arena[a0, a1).
    private ByteBuffer[] ext = new ByteBuffer[16];
    private int[] a0 = new int[16];
    private int[] a1 = new int[16];
    private int segs;
    // Records: segment range and frame bytes.
    private int[] recEnd = new int[8];
    private int[] recSize = new int[8];
    private int[] wireEnd = new int[8];
    private int recs;
    private int[] receipt = new int[8];
    private record Charge(int record, CarrierCharge reservation, long start, long end) {}
    private ArrayList<Charge> charges;
    private boolean stagedCharges;
    private record Span(int offset, int length) {}
    private ArrayList<Span> extras;
    private int standaloneRecord = -1;
    private record Envelope(int transform, int outer) {}
    private java.util.TreeMap<Integer, Envelope> splitFixed;
    private java.util.TreeMap<Integer, Long> writeStarts;
    private java.util.TreeMap<Integer, OverheadLedger.Reservation> reservations;
    private java.util.TreeMap<Integer, WriteHandoff> handoffs;
    private WriteHandoff preparedHandoff;
    void handoff(int record, WriteHandoff value) {
        if (handoffs == null) handoffs = new java.util.TreeMap<>();
        handoffs.put(record, value);
    }
    WriteHandoff preparedHandoff() { return preparedHandoff; }

    private long readyAt;
    private OverheadLedger.Reservation overhead;
    private HandshakePlans.Padding handshakePadding = HandshakePlans.Padding.NONE;
    private OverheadLedger.HandshakeReservation handshake;

    public void handshakePadding(HandshakePlans.Padding span) { handshakePadding = span; }

    void submitHandshake(Shaping owner, int fixed, boolean atomic, OutputObservation observation) {
        handshake = owner.submitHandshake(bytes(), fixed, handshakePadding, atomic, observation);
    }

    /** Applies the Join write's carrier prefix to its committed receipt. */
    public void handshakeProgress(int confirmed, boolean terminal) {
        if (handshake != null) {
            handshake.report(confirmed, terminal, unknownProgress);
            if (terminal) handshake = null;
        }
    }

    private long measuredBase, measuredExtra;
    private long measuredWire;
    private OutputObservation.Dispatch output;
    private int deliveredRecords, progressPrefix;
    private boolean unknownProgress;

    public void markProgressUnknown() { unknownProgress = true; }
    public boolean progressUnknown() { return unknownProgress; }

    private int sealedPayloadPrefix = -1, sealedWirePrefix, partialFraming;

    void reserve(int record, OverheadLedger.Reservation amount) {
        if (reservations == null) reservations = new java.util.TreeMap<>();
        var earlier = reservations.putIfAbsent(record, amount);
        if (earlier != null) earlier.absorb(amount);
    }

    void reserveWrites(Shaping owner, Pipe pipe) {
        reserve(0, owner.reserve(0, pipe));
        if (writeStarts != null) for (int r : writeStarts.keySet()) reserve(r, owner.reserve(0, pipe));
    }

    void splitRecord(int record, int transform, int outer) {
        if (splitFixed == null) splitFixed = new java.util.TreeMap<>();
        splitFixed.put(record, new Envelope(transform, outer));
    }

    boolean startsWrite(int record) { return writeStarts != null && writeStarts.containsKey(record); }

    void startWrite(int record, long wait, int envelope) {
        if (writeStarts == null) writeStarts = new java.util.TreeMap<>();
        writeStarts.put(record, wait);
        if (envelope != 0) splitRecord(record, 0, envelope);
    }

    int extraWrites() { return writeStarts == null ? 0 : writeStarts.size(); }
    long readyAt() { return readyAt; }
    int priorWriteStarts(int record) { return writeStarts == null ? 0 : writeStarts.headMap(record).size(); }

    /** Partition the final encoding at actual write starts. All views share the original pinned payloads. */
    void partition(java.util.ArrayDeque<Batch> parked) {
        if (writeStarts == null || writeStarts.isEmpty()) return;
        var starts = new ArrayList<>(writeStarts.keySet());
        starts.addFirst(0);
        starts.add(recs);
        var held = pins.toArray(Pin[]::new);
        pins.clear();
        var backing = new io.zmux.internal.buffer.ReadBuf(arena, _ -> {
            for (var pin : held) pin.unref();
        });
        // The original arena now belongs to the slices. The next encoder gets its own workspace.
        int spanIndex = 0, coverIndex = 0, chargeIndex = 0;
        for (int w = 0; w + 1 < starts.size(); w++) {
            int from = starts.get(w), to = starts.get(w + 1);
            int base = from == 0 ? 0 : wireEnd[from - 1], end = wireEnd[to - 1];
            var part = new Batch();
            part.preparedHandoff = handoffs.get(from);
            part.pipe = pipe;
            part.lane = lane;
            part.readyAt = writeStarts.getOrDefault(from, 0L);
            part.shutdown = shutdown && to == recs;
            for (int r = from; r < to; r++) {
                int first = part.segs;
                for (int i = r == 0 ? 0 : recEnd[r - 1]; i < recEnd[r]; i++) part.refSeg(segment(i));
                part.addRecord(first, part.segs, recSize[r]);
                part.receipt[r - from] = receipt[r];
                if (r == standaloneRecord) part.standalone(r - from);
                if (splitFixed != null && splitFixed.containsKey(r)) {
                    var fixed = splitFixed.get(r);
                    part.splitRecord(r - from, fixed.transform(), fixed.outer());
                }
                if (reservations != null && reservations.containsKey(r)) part.reserve(r - from, reservations.remove(r));
            }
            while (extras != null && spanIndex < extras.size() && extras.get(spanIndex).offset < end) {
                var span = extras.get(spanIndex++);
                part.extraSpan(span.offset - base, span.length);
            }
            while (covers != null && coverIndex < covers.size() && covers.get(coverIndex).start < end) {
                var c = covers.get(coverIndex++);
                c.start -= base;
                c.record -= from;
                c.segment -= from == 0 ? 0 : recEnd[from - 1];
                part.addCover(c);
            }
            while (charges != null && chargeIndex < charges.size() && charges.get(chargeIndex).record < to) {
                var c = charges.get(chargeIndex++);
                if (part.charges == null) part.charges = new ArrayList<>();
                part.charges.add(new Charge(c.record - from, c.reservation, c.start, c.end));
            }
            backing.ref();
            part.keepBacking(backing);
            parked.addLast(part);
        }
        backing.unref();
        if (charges != null) charges.clear();
        arena = ByteBuffer.allocate(512);
        arenaView = null;
        reset(pipe, lane);
        takePrepared(parked.removeFirst());
    }

    void takePrepared(Batch part) {
        for (int r = 0, i = 0; r < part.recs; r++) {
            int first = segs;
            while (i < part.recEnd[r]) refSeg(part.segment(i++));
            addRecord(first, segs, part.recSize[r]);
            receipt[r] = part.receipt[r];
        }
        pins.addAll(part.pins);
        part.pins.clear();
        covers = part.covers;
        charges = part.charges;
        extras = part.extras;
        standaloneRecord = part.standaloneRecord;
        splitFixed = part.splitFixed;
        shutdown = part.shutdown;
        reservations = part.reservations;
        preparedHandoff = part.preparedHandoff;
    }

    void standalone(int record) { standaloneRecord = record; }

    void extraSpan(int offset, int length) {
        if (length == 0) return;
        if (extras == null) extras = new ArrayList<>();
        extras.add(new Span(offset, length));
    }

    /** Map a byte-stream ciphertext prefix through fixed record headers and tags for shaping only. */
    public void sealedProgress(int confirmed, int header, int tag) {
        if (confirmed < sealedWirePrefix || (overhead == null && output == null)) return;
        sealedWirePrefix = confirmed;
        partialFraming = 0;
        int payload = 0;
        for (int i = 0; i < recs; i++) {
            int length = recSize[i];
            if (confirmed < header + length + tag) {
                int body = Math.clamp(confirmed - header, 0, length);
                payload += body;
                partialFraming = confirmed - body;
                break;
            }
            payload += length;
            confirmed -= header + length + tag;
        }
        sealedPayloadPrefix = payload;
    }

    private void settleOverhead(int proved, int records, boolean terminal) {
        if (overhead == null && output == null) return;
        long extra = 0;
        if (extras != null) {
            for (Span s : extras) extra += Math.clamp(proved - s.offset(), 0, s.length());
        }
        var info = owner.st.info();
        long total = proved + (long) partialFraming;
        long unresolved = 0;
        for (int i = 0; i < records; i++) {
            int fixed = info.overhead(i == 0);
            var split = splitFixed == null ? null : splitFixed.get(i);
            // The returned record prefix proves transform bytes. An additional outer write can be opaque.
            int outer = split == null ? 0 : split.outer();
            unresolved += outer;
            total += fixed - outer;
            if (i == standaloneRecord) extra += fixed;
            else if (split != null) extra += split.transform();
        }
        var partial = splitFixed == null ? null : splitFixed.get(records);
        if (records == standaloneRecord) extra += partialFraming;
        else if (partial != null) {
            extra += Math.min(partialFraming, partial.transform());
            if (partialFraming > 0 || proved > (records == 0 ? 0 : wireEnd[records - 1])) unresolved += partial.outer();
        }
        long unknownLimit = unknownProgress ? Long.MAX_VALUE : unresolved;
        if (terminal && unresolved > 0) markProgressUnknown();
        if (output != null) {
            output.progress(Math.max(0, total - measuredWire), terminal);
            measuredWire = Math.max(measuredWire, total);
            if (terminal) output = null;
        }
        if (overhead == null) return;
        long base = total - extra;
        if (terminal) {
            overhead.settle(base - measuredBase, extra - measuredExtra, unknownProgress, unknownLimit);
            overhead = null;
        } else {
            overhead.progress(base - measuredBase, extra - measuredExtra);
        }
        measuredBase = base;
        measuredExtra = extra;
    }

    private Batch unsealed;
    private int sealOverhead;
    private ArrayList<CoverReceipt> covers;

    private static final class CoverReceipt {
        private int record, segment, start;
        final RecordWriter.CoverResult result;
        private OverheadLedger.Reservation reservation;
        private int measured;

        CoverReceipt(int record, int segment, int start, RecordWriter.CoverResult result, Pipe pipe) {
            this.record = record;
            this.segment = segment;
            this.start = start;
            this.result = result;
            reservation = result.shape().owner().reserveCover(result, pipe);
        }

        void cancel(RuntimeReason reason) {
            if (reservation == null) return;
            reservation.release();
            reservation = null;
            result.shape().owner().finishCover(result, reason);
        }
    }
    private boolean pending;
    private Shaping.PipeShape shape;
    private Pipe.OutLane owner;
    private Framing framing;

    void committed(Pipe.OutLane lane, Framing format, Shaping.PipeShape observer, OutputObservation observation) {
        if (covers != null) for (var cover : covers) reserve(cover.record, cover.reservation);
        if (reservations != null && !reservations.isEmpty()) {
            overhead = reservations.pollFirstEntry().getValue();
            for (var amount : reservations.values()) overhead.absorb(amount);
            reservations.clear();
            overhead.commit();
        }
        owner = lane;
        framing = format;
        shape = observer;
        pending = true;
        if (observation != null) {
            var info = lane.st.info();
            output = observation.submit(n + (long) info.overhead(true) + (long) (recs - 1) * info.overhead(false));
        }
        if (covers != null) for (var cover : covers) {
            cover.reservation = null;
            cover.result.shape().owner().finishCover(cover.result, null);
        }
        measuredWire = 0;
    }

    Pipe.OutLane owner() { return owner; }

    void cover(int record, int segment, int start, RecordWriter.CoverResult result, Pipe pipe) {
        addCover(new CoverReceipt(record, segment, start, result, pipe));
    }

    private void addCover(CoverReceipt cover) {
        if (covers == null) covers = new ArrayList<>();
        covers.add(cover);
    }

    boolean hasCover(Predicate<CoverIntent> selected) {
        if (covers != null) for (var cover : covers) if (selected.test(cover.result.request())) return true;
        return false;
    }

    void withdrawCover(Framing format, Predicate<CoverIntent> selected, RuntimeReason reason) {
        removeCover(format, c -> selected.test(c.result.request()) ? reason : null);
    }

    void recheckCover(Framing format) {
        removeCover(format, c -> {
            var request = c.result.request();
            if (c.result.shape().targetMet(request)) return RuntimeReason.TARGET_MET;
            if (request.target()) return c.result.shape().owner().exact() ? null : RuntimeReason.OVERHEAD_LIMIT;
            return c.reservation.reconcile() ? null : RuntimeReason.OVERHEAD_LIMIT;
        });
    }

    /** Withdraw only invalidated receipts, in publication order, retaining ordinary frames and pins. */
    private void removeCover(Framing format, Function<CoverReceipt, RuntimeReason> refusal) {
        if (covers == null) return;
        for (int index = 0; index < covers.size();) {
            var cover = covers.get(index);
            RuntimeReason reason = refusal.apply(cover);
            if (reason == null) {
                index++;
                continue;
            }
            int r = cover.record;
            int first = r == 0 ? 0 : recEnd[r - 1];
            int start = r == 0 ? 0 : wireEnd[r - 1];
            int oldSize = recSize[r];
            int size = oldSize - cover.result.bytes();
            int oldHead = format == Framing.BYTES ? VarInt.length(oldSize) : 0;
            int head = format == Framing.BYTES && size != 0 ? VarInt.length(size) : 0;
            int wireRemoved = cover.result.bytes() + oldHead - head;
            int posRemoved = positionBytes(oldSize) - (size == 0 ? 0 : positionBytes(size));
            long end = 0;
            for (int i = 0; i <= r; i++) end += positionBytes(recSize[i]);
            preparedHandoff.shorten(end, posRemoved, size == 0);

            trimExtras(cover.start, cover.result.bytes());
            trimExtras(start + head, oldHead - head);
            // Standalone cover is appended after all ordinary records.
            if (size == 0) {
                if (r != recs - 1 || r != standaloneRecord) throw new IllegalStateException("unexpected cover-only record");
                dropSegs(first);
                standaloneRecord = -1;
                recs--;
            } else {
                if (head != 0) {
                    var prefix = ByteBuffer.allocate(head);
                    VarInt.put(prefix, size);
                    ext[first] = prefix.flip();
                }
                // Partitioned writes represent every segment as an external read-only view.
                System.arraycopy(ext, cover.segment + 1, ext, cover.segment, segs - cover.segment - 1);
                ext[--segs] = null;
                n -= wireRemoved;
                recSize[r] = size;
                for (int i = r; i < recs; i++) {
                    recEnd[i]--;
                    wireEnd[i] -= wireRemoved;
                }
            }
            covers.remove(index);
            for (int i = index; i < covers.size(); i++) {
                var later = covers.get(i);
                later.start -= wireRemoved;
                later.segment--;
            }
            cover.cancel(reason);
        }
    }

    /** Map exact evidence spans through removal of bytes from the frozen encoding. */
    private void trimExtras(int at, int count) {
        if (count == 0 || extras == null) return;
        extras.replaceAll(span -> {
            int start = span.offset();
            int end = start + span.length();
            int left = start - Math.clamp(start - at, 0, count);
            int right = end - Math.clamp(end - at, 0, count);
            return new Span(left, right - left);
        });
        extras.removeIf(span -> span.length() == 0);
    }

    int coverStart() { return covers.getFirst().start; }

    void recordReceipt(int own, boolean data, boolean control) {
        receipt[recs - 1] = own << 2 | (data ? 1 : 0) | (control ? 2 : 0);
    }

    /** Associates bytes in the record being built with a splice reservation. */
    void charge(CarrierCharge reservation, long start, long end) {
        if (reservation == null) return;
        reservation.retain();
        if (charges == null) charges = new ArrayList<>();
        charges.add(new Charge(recs, reservation, start, end));
    }

    /** Hold the splice owner until the final record ranges have their own receipts. */
    void holdCharge(CarrierCharge reservation) {
        stagedCharges = true;
        reservation.retain();
        if (charges == null) charges = new ArrayList<>();
        charges.add(new Charge(Integer.MAX_VALUE, reservation, 0, 0));
    }

    void releaseStagedCharges() {
        if (!stagedCharges) return;
        stagedCharges = false;
        charges.removeIf(c -> {
            if (c.record != Integer.MAX_VALUE) return false;
            c.reservation.release();
            return true;
        });
    }

    private void completeCharges(int records) {
        if (charges == null) return;
        for (Charge charge : charges) {
            if (charge.record() < records) charge.reservation().accepted(charge.start(), charge.end());
            charge.reservation().release();
        }
        charges.clear();
    }

    private int confirmedRecordCount(int confirmed) {
        int records = 0;
        while (records < recs && wireEnd[records] <= confirmed) records++;
        return records;
    }

    /** Keeps the original receipt reachable if the protected write outlives the session owner. */
    public void carrySealedReceipt(Batch source, int overhead) {
        unsealed = source;
        sealOverhead = overhead;
    }

    /** Releases a carrier write that has no protocol completion to run. */
    public void releaseAfterWrite(int confirmed) {
        try {
            handshakeProgress(confirmed, true);
            if (unsealed != null) {
                unsealed.releaseAfterWrite(unsealed.confirmedRecords(confirmed, sealOverhead));
                unsealed = null;
            }
            if (charges != null && !charges.isEmpty()) completeCharges(confirmedRecordCount(confirmed));
        } finally {
            release();
        }
    }

    void complete(Transmitter tx, Shaping shaping, int confirmed) {
        progress(tx, shaping, confirmed, true);
    }

    void progress(Transmitter tx, Shaping shaping, int confirmed, boolean terminal) {
        if (!pending) return;
        if (confirmed < 0 || confirmed > n) markProgressUnknown();
        if (confirmed >= 0 && confirmed <= n) progressPrefix = Math.max(progressPrefix, confirmed);
        int complete = confirmedRecordCount(progressPrefix);
        int proved = sealedPayloadPrefix >= 0 ? sealedPayloadPrefix : framing == Framing.BYTES ? progressPrefix
                : complete == 0 ? 0 : wireEnd[complete - 1];
        if (terminal && framing == Framing.RECORDS && sealedPayloadPrefix < 0 && proved < progressPrefix) markProgressUnknown();
        settleOverhead(proved, complete, terminal);
        if (terminal && unknownProgress && shaping != null) shaping.unknownProgress();
        if (covers != null) for (CoverReceipt cover : covers) {
            int covered = Math.clamp(proved - cover.start, 0, cover.result.bytes());
            int delta = covered - cover.measured;
            assert shaping != null : "cover records require shaping";
            shaping.coverSent(delta);
            cover.measured = covered;
            if (delta != 0 || (terminal && covered < cover.result.bytes())) {
                RuntimeReason result = !terminal || covered == cover.result.bytes() ? null
                        : proved == 0 && !unknownProgress ? RuntimeReason.CARRIER_REJECTED : RuntimeReason.PARTIAL_PROGRESS;
                shaping.completeCover(cover.result.shape(), lane, cover.result.request().id(), delta, result);
            }
        }
        while (deliveredRecords < complete) {
            int i = deliveredRecords++;
            int entry = receipt[i];
            tx.earn(entry >>> 2);
            if (shape != null) {
                assert shaping != null : "shaped records require shaping";
                shaping.outbound(shape, lane, owner.st.info().overhead(i == 0) + wireEnd[i] - (i == 0 ? 0 : wireEnd[i - 1]),
                        io.zmux.shaping.Event.Unit.RECORD, (entry & 1) != 0, (entry & 2) != 0);
            }
        }
        if (terminal) {
            pending = false;
            completeCharges(complete);
            shape = null;
            if (covers != null) covers.clear();
        }
    }

    private final ArrayList<Pin> pins = new ArrayList<>(0);
    /** Bytes in the segments. */
    private int n;
    int n() { return n; }

    private long pipe;
    private long lane;
    /** End the write side gracefully after writing the batch (after CONNECTION_CLOSE). */
    private boolean shutdown;

    public long pipe() { return pipe; }
    public long lane() { return lane; }
    public boolean shutdown() { return shutdown; }

    @Override public int bytes() { return n; }

    @Override public int messageCount() { return recs; }

    @Override public int messageEnd(int m) {
        if (m < 0 || m >= recs) throw new IndexOutOfBoundsException(m);
        return recEnd[m];
    }

    boolean beginEncoding(long pipe, long lane) {
        if (workspace == null) workspace = new WriteWorkspace();
        if (!workspace.tryTake()) return false;
        encoded = true;
        ownerReturned = false;
        reset(pipe, lane);
        return true;
    }

    /** Empties the batch after its owner holds the workspace. */
    void reset(long pipe, long lane) {
        arena.clear();
        Arrays.fill(ext, 0, segs, null);
        segs = 0;
        recs = 0;
        overhead = null;
        output = null;
        handshake = null;
        handshakePadding = HandshakePlans.Padding.NONE;
        if (extras != null) extras.clear();
        splitFixed = null;
        writeStarts = null;
        reservations = null;
        handoffs = null;
        preparedHandoff = null;
        readyAt = 0;
        stagedCharges = false;
        standaloneRecord = sealedPayloadPrefix = -1;
        measuredBase = measuredExtra = 0;
        deliveredRecords = progressPrefix = 0;
        unknownProgress = false;
        sealedWirePrefix = partialFraming = 0;
        if (covers != null) covers.clear();
        pending = false;
        owner = null;
        shape = null;
        unsealed = null;
        n = 0;
        shutdown = false;
        this.pipe = pipe;
        this.lane = lane;
    }

    /**
     * Fills the batch with the segments and records of src, for a carrier written outside a
     * session; src stays valid until this batch's write is reported.
     */
    public void wrap(io.zmux.carrier.OutboundBatch src) {
        if (!ready()) throw new IllegalStateException("batch workspace is still retained");
        reset(0, 0);
        for (int m = 0, from = 0; m < src.messageCount(); m++) {
            int to = src.messageEnd(m), first = segs, size = 0;
            for (int i = from; i < to; i++) {
                ByteBuffer v = src.segment(i);
                size += v.remaining();
                refSeg(v);
            }
            addRecord(first, segs, size);
            from = to;
        }
    }

    void appendUnit(byte[] unit) {
        refSeg(ByteBuffer.wrap(unit));
        addRecord(0, segs, unit.length);
    }

    /** The write side ends gracefully after this batch is written. */
    void shutdownAfter() {
        shutdown = true;
    }

    /** Plaintext prefix covered by fully accepted authenticated records. */
    public int confirmedRecords(int confirmed, int overhead) {
        int plain = 0;
        for (int i = 0; i < recs; i++) {
            int size = recSize[i];
            confirmed -= size + overhead;
            if (confirmed < 0) break;
            plain += size;
        }
        return plain;
    }

    /** Complete protocol records and the known incomplete prefix of the next record. */
    public record Tally(int bytes, int records, int partial) {}

    public Tally tally(int confirmed) {
        int limit = Math.clamp(confirmed, 0, n);
        if (limit == n) return new Tally(n, recs, 0);
        int records = 0, bytes = 0;
        for (int i = 0; i < recs; i++) {
            int end = bytes + (framing == Framing.BYTES ? positionBytes(recSize[i]) : recSize[i]);
            if (end > limit) break;
            bytes = end;
            records++;
        }
        return new Tally(bytes, records, limit - bytes);
    }

    /** The frame bytes of record i. */
    int recordSize(int i) {
        return recSize[i];
    }

    @Override
    public int segmentCount() {
        return segs;
    }

    /** The arena with room for {@code more} bytes at its position; bytes put there become a segment with {@link #arenaSeg}. */
    ByteBuffer arena(int more) {
        if (arena.remaining() < more) {
            long needed = (long) arena.position() + more;
            int limit = bounded ? MAX_ARENA : Integer.MAX_VALUE;
            if (needed > limit) throw new IllegalStateException("encoded batch exceeds its arena");
            ByteBuffer a = ByteBuffer.allocate(Math.clamp(arena.capacity() * 2L, (int) needed, limit));
            arena.flip();
            a.put(arena);
            arena = a;
            arenaView = null;
        }
        return arena;
    }

    /**
     * Makes arena bytes from {@code from} to the arena position a segment; they extend segment {@code last}
     * when it is the final segment and ends at {@code from}. Returns the segment.
     */
    int arenaSeg(int last, int from) {
        int to = arena.position();
        if (last >= 0 && last == segs - 1 && ext[last] == null && a1[last] == from) {
            a1[last] = to;
            n += to - from;
            return last;
        }
        return addSeg(null, from, to);
    }

    /** Adds a referenced payload segment. */
    void refSeg(ByteBuffer e) {
        addSeg(e, 0, 0);
    }

    /** Reserves an empty arena segment (a record's Size, filled by {@link #fillSeg}). */
    int reserveSeg() {
        return addSeg(null, 0, 0);
    }

    /** Fills a reserved segment with the arena bytes from {@code from} to the arena position. */
    void fillSeg(int i, int from) {
        a0[i] = from;
        a1[i] = arena.position();
        n += a1[i] - from;
    }

    /** Drops the segments from i on (an empty record's reserved Size). */
    void dropSegs(int i) {
        for (int k = i; k < segs; k++) {
            n -= ext[k] != null ? ext[k].remaining() : a1[k] - a0[k];
            ext[k] = null;
        }
        segs = i;
    }

    /** Adopts one reference to storage owned by the transport until the last retained view ends. */
    public void keepBacking(io.zmux.internal.buffer.ReadBuf backing) {
        pins.add(new Pin(backing));
    }

    /** Keeps a payload's block referenced until the batch is released. */
    void pin(Pin p) {
        p.ref();
        pins.add(p);
    }

    private int addSeg(ByteBuffer e, int from, int to) {
        if (segs == ext.length) {
            int c = segs * 2;
            ext = Arrays.copyOf(ext, c);
            a0 = Arrays.copyOf(a0, c);
            a1 = Arrays.copyOf(a1, c);
        }
        ext[segs] = e;
        a0[segs] = from;
        a1[segs] = to;
        n += e != null ? e.remaining() : to - from;
        return segs++;
    }

    void addRecord(int first, int end, int size) {
        assert first == (recs == 0 ? 0 : recEnd[recs - 1]) : "records partition the segments";
        if (recs == recEnd.length) {
            int c = recs * 2;
            recEnd = Arrays.copyOf(recEnd, c);
            recSize = Arrays.copyOf(recSize, c);
            wireEnd = Arrays.copyOf(wireEnd, c);
            receipt = Arrays.copyOf(receipt, c);
        }
        recEnd[recs] = end;
        recSize[recs] = size;
        wireEnd[recs] = n;
        recs++;
    }

    @Override
    public ByteBuffer segment(int i) {
        if (i < 0 || i >= segs) throw new IndexOutOfBoundsException(i);
        if (ext[i] != null) return ext[i].asReadOnlyBuffer();
        ByteBuffer v = arenaView;
        if (v == null) arenaView = v = ByteBuffer.wrap(arena.array()).asReadOnlyBuffer();
        return v.slice(a0[i], a1[i] - a0[i]);
    }

    @Override
    public ByteBuffer[] segments(ByteBuffer[] reuse) {
        ByteBuffer[] out = reuse != null && reuse.length >= segs ? reuse : new ByteBuffer[Math.max(segs, 16)];
        for (int i = 0; i < segs; i++) out[i] = segment(i);
        return out;
    }

    /**
     * Keeps every view of this batch valid until the handle closes. The encoder
     * and the retained payload roots become reusable after the last reference returns.
     */
    @Override
    public Retained retain() {
        if (encoded) {
            Runnable release = workspace.retain(returnPins);
            return release::run;
        }
        Pin[] held = pins.toArray(new Pin[0]);
        for (Pin p : held) p.ref();
        var open = new java.util.concurrent.atomic.AtomicBoolean(true);
        return () -> {
            if (!open.compareAndSet(true, false)) return;
            for (int i = 0; i < held.length; i++) {
                Pin pin = held[i];
                held[i] = null;
                pin.unref();
            }
        };
    }

    /** Releases the references of a batch whose write is never reported to its session. */
    public void discard() {
        unsealed = null;
        if (covers != null) covers.forEach(c -> c.cancel(RuntimeReason.CANCELLED));
        if (reservations != null) {
            reservations.values().forEach(OverheadLedger.Reservation::release);
            reservations.clear();
        }
        completeCharges(0);
        release();
    }

    /** Drops the block references of a written (or discarded) batch. */
    void release() {
        if (encoded) {
            if (!ownerReturned) {
                ownerReturned = true;
                workspace.giveBack(returnPins, false);
            }
        } else freePins();
    }

    private void finishEncoding() {
        try { freePins(); }
        finally { encoded = false; }
    }

    private void freePins() {
        for (Pin p : pins) p.unref();
        pins.clear();
    }

    /** Bytes a record of {@code size} frame bytes counts in positions. */
    static int positionBytes(int size) {
        return VarInt.length(size) + size;
    }
}
