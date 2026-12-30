package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.util.Bufs;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.FrameType;
import io.zmux.shaping.RuntimeReason;
import io.zmux.shaping.UnitClass;
import io.zmux.shaping.CoverIntent;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.function.Consumer;

/**
 * Builds records into a {@link Batch}. A STREAM or DATAGRAM frame stays pending
 * until the next frame or the end of its record, so the LEN field of the last
 * frame of a record is omitted.
 */
final class RecordWriter {
    /** Coalesces small outgoing segments with the encoded headers for vectored writes. */
    private static final int INLINE_PAYLOAD_LIMIT = 4096;

    private Batch b;
    Batch b() { return b; }

    /** Parked writes belong to the lane. Never retain the driver's last batch. */
    void detach() {
        b = null;
        pipe = null;
        handoff = firstWrite;
        firstWrite.clear();
        group = null;
        shape = stopShape = null;
        if (touched != NO_STREAMS) touched.clear();
        clearPayload();
    }

    private Framing framing;
    Framing framing() { return framing; }
    private int recMax;
    int recMax() { return recMax; }
    /** The shaped pipe's state; null: not shaped. */
    private Shaping.PipeShape shape;
    private Shaping.PipeShape stopShape;
    void stopAfterCommit(Shaping.PipeShape ps) { stopShape = ps; shape = null; }
    void committed() { if (stopShape != null) stopShape.stop(true); }
    Shaping.PipeShape shape() { return shape; }
    /** Backs PADDING frames (0x00 bytes); never written to. */
    private static final ByteBuffer ZERO_PAD = ByteBuffer.allocateDirect(65535).asReadOnlyBuffer();
    private int budget;
    private int recordWorkspace;
    private int codecEntries;
    int budget() { return budget; }
    private boolean open;
    private int sizeSeg;
    private int recBytes;
    private int own;
    private boolean reliable, data, control, prefix;
    private RecordGroup group;
    private boolean emittingGroup, pendingFlush, earlyStreams;
    void earlyStreams(boolean early) { earlyStreams = early; }
    boolean mayCutStream() { return !earlyStreams; }
    private int splitTail, splitSizeBytes, splitDataHeader, splitDataStart, pendingSplitHeader;
    private int stagedHistory;
    boolean writeStart() {
        if (recs == 0 || b.startsWrite(recs)) return true;
        return pendingFlush && shape != null && shape.carrierInfo(this).writeOverhead() <= shape.owner().room(pipe, flushChains);
    }
    boolean mayDelay() { return !noHold; }
    private long added;
    /** The payment of the cover the record being built carries, until the record ends. */
    private long coverPayment = Accounts.NONE;
    /** The chains of the record group being emitted (its first plan's) and of the write boundary a plan's Flush asked for. */
    private Accounts.Chains groupChains, flushChains;
    private int coverStart, coverLength, coverSegment;
    private int bareFrames, lengthStart, lengthBytes, paddingStart, paddingBytes;
    private PeerQuality peerQuality;
    private Shaping qualityBudget;
    private long qualityAt;
    private boolean firstAttachmentRecord, qualityOpportunity;
    private int qualityStart, qualityBytes;
    /** Bytes stream data leaves in the next record for a report that is due. */
    private int reportRoom;

    /** shaping: the session's; a report in a record without a plan pays under it unless it is absent or disabled. */
    void peerQuality(PeerQuality reports, long now, boolean first, Shaping shaping) {
        peerQuality = reports;
        qualityBudget = shaping == null || shaping.disabled() ? null : shaping;
        qualityAt = now;
        firstAttachmentRecord = first;
        // Bulk data that fills every record would otherwise keep the reports back for good. The room holds the entries
        // of several pipes; what does not fit stays due. With shaping the reports take the place of padding instead.
        if (qualityBudget == null && !first && reports != null && reports.due(now)) {
            reportRoom = Math.min(REPORT_ROOM, Math.min(recMax, budget) / 4);
        }
    }

    private static final int REPORT_ROOM = 256;

    private ArrayList<CoverResult> coverResults;

    record CoverResult(Shaping.PipeShape shape, CoverIntent request, int bytes, int cost, boolean standalone, RuntimeReason rejection) {}

    long added() { return added; }
    java.util.List<CoverResult> coverResults() { return coverResults == null ? java.util.List.of() : coverResults; }
    boolean canStandaloneCover() {
        return !closed && !held && !noHold && FrameClass.maySend(pipe, FrameKind.PADDING, -1);
    }
    private int recs;
    int recs() { return recs; }
    private boolean elicit;
    private final WriteHandoff firstWrite = new WriteHandoff();
    private WriteHandoff handoff = firstWrite;
    private boolean trackDelivery;
    WriteHandoff firstWrite() { return firstWrite; }
    void trackDelivery() { trackDelivery = true; }
    private void startHandoff() {
        if (recs > 0 && b.startsWrite(recs)) {
            handoff = new WriteHandoff();
            b.handoff(recs, handoff);
        }
    }
    private boolean closed;
    boolean closed() { return closed; }
    /** The planned record waits for its delay: no frame goes into it. */
    private boolean held;
    /** The batch carries frames that no delay holds. */
    private boolean noHold;
    private boolean laneOnly;
    boolean laneOnly() { return laneOnly; }
    private static final java.util.List<Stream> NO_STREAMS = java.util.Collections.emptyList();
    java.util.List<Stream> touched = NO_STREAMS;

    void touch(Stream stream) {
        if (touched == NO_STREAMS) touched = new ArrayList<>();
        touched.add(stream);
    }
    void constrainDelivery() {
        if (group != null) Seq.last(group.frames).constrainDelivery();
        else handoff.constrainDelivery();
    }
    private boolean newData;
    private int pacedFrames;
    private long dataSpent;
    long dataSpent() { return dataSpent; }
    /** Stream data the limiter lets through; negative: no limit. */
    private long dataRoom;
    long dataRoom() { return dataRoom; }
    /** Multipath: log the frames for retention. */
    private boolean retain;
    private int historySlots;
    private Pipe pipe;
    Pipe pipe() { return pipe; }

    private void onHandoff(java.util.function.Consumer<WriteHandoff> event) {
        if (group == null) event.accept(handoff);
        else Seq.last(group.frames).onHandoff(event);
    }

    void atDispatch(java.util.function.LongConsumer event) { onHandoff(sent -> sent.observe(event)); }
    void abandonSent(Pipe p) { onHandoff(sent -> sent.abandon(p)); }
    void epochAnswer(long n) { onHandoff(sent -> sent.answerEpoch(n)); }

    // The pending STREAM or DATAGRAM frame.
    private boolean pendOn;
    private boolean pendDatagram;
    private long pendId;
    private long pendOff;
    private boolean pendFin, pendFinOnly;
    private int pendN;
    private ArrayList<ByteBuffer> pendData;
    private ArrayList<Pin> pendPins;

    private void appendPayload(ByteBuffer data, Pin pin) {
        if (pendData == null) {
            pendData = new ArrayList<>(2);
            pendPins = new ArrayList<>(2);
        }
        pendData.add(data);
        pendPins.add(pin);
    }

    private void clearPayload() {
        if (pendData == null) return;
        pendData.clear();
        pendPins.clear();
    }

    void init(Batch b, Framing framing, int recMax, int budget) {
        init(b, framing, recMax, budget, null);
    }

    void init(Batch b, Framing framing, int recMax, int budget, Pipe destination) {
        this.b = b;
        codecEntries = b.codecEntries();
        this.framing = framing;
        this.recMax = recMax;
        this.budget = budget;
        recordWorkspace = 0;
        open = false;
        sizeSeg = 0;
        recBytes = 0;
        recs = 0;
        elicit = closed = laneOnly = newData = held = noHold = false;
        handoff = firstWrite;
        firstWrite.clear();
        trackDelivery = false;
        if (touched != NO_STREAMS) touched.clear();
        dataSpent = 0;
        added = 0;
        coverPayment = Accounts.NONE;
        groupChains = flushChains = null;
        coverLength = splitTail = 0;
        group = null;
        earlyStreams = emittingGroup = pendingFlush = false;
        pendingSplitHeader = stagedHistory = splitDataHeader = splitSizeBytes = 0;
        peerQuality = null;
        qualityBudget = null;
        reportRoom = 0;
        if (coverResults != null) coverResults.clear();
        dataRoom = -1;
        shape = stopShape = null;
        retain = false;
        historySlots = Integer.MAX_VALUE;
        pipe = destination;
        pingRequests = 0;
        pendOn = pendFinOnly = false;
        clearPayload();
    }

    private int sizeCost() {
        return framing == Framing.RECORDS ? 0 : VarInt.length(recMax);
    }

    void chargeRecordWorkspace(int bytes) { recordWorkspace = bytes; }

    /** Batch room spent once per new record, independent of its wire size. */
    private int startCost() { return sizeCost() + recordWorkspace; }

    private int pendLen(boolean withLen) {
        if (!pendOn) return 0;
        if (pendDatagram) return 1 + pendN + (withLen ? VarInt.length(pendN) : 0);
        return FrameEncoder.streamHeaderLength(pendId, pendOff, pendN, withLen) + pendN;
    }

    /** Frame bytes that still fit in the open record (or a new one) within the batch budget. */
    int room() {
        if (!open && shape != null && (held || roomWithoutPlan() > 0)) prep();
        return roomWithoutPlan();
    }

    int roomWithoutPlan() {
        if (closed || codecEntries == 0 || held) return 0;
        if (group != null) return Math.min(recMax, budget - startCost()) - group.size(true);
        if (open) {
            int r = recMax - recBytes - pendLen(true);
            return Math.min(r, budget - pendLen(true));
        }
        return Math.min(recMax, budget - startCost());
    }

    private void prep() {
        if (emittingGroup || group != null) return;
        held = false;
        if (!shape.prep(this)) shape = null;
    }

    private void begin() {
        if (open) return;
        if (shape != null) prep();
        startHandoff();
        open = true;
        budget -= recordWorkspace;
        recBytes = own = pacedFrames = 0;
        bareFrames = -1;
        qualityBytes = lengthBytes = paddingBytes = 0;
        reliable = data = control = prefix = qualityOpportunity = false;
        elicit = false;
        sizeSeg = b.segmentCount();
        if (framing == Framing.BYTES) b.reserveSeg(); // filled at end()
    }

    /** Whether a frame of n bytes fits, header included. */
    boolean fits(int n) {
        if (closed || codecEntries == 0) return false;
        if (group != null) return n <= roomWithoutPlan();
        if (!open) {
            if (n > recMax || startCost() + n > budget) return false;
            if (shape != null) prep();
            return !held;
        }
        if (held) return false;
        int tail = pendLen(true) + n;
        return recBytes + tail <= recMax && tail <= budget;
    }

    /** Called only once the next ordinary frame has been selected. */
    private boolean stage() {
        if (group != null) return true;
        if (open || shape == null || !shape.planned()) return false;
        if (pendingFlush) {
            pendingFlush = false;
            var info = shape.carrierInfo(this);
            if (!info.writesEachRecord() && recs != 0) {
                int fixed = info.writeOverhead();
                boolean accepted = fixed <= shape.owner().room(pipe, flushChains);
                shape.countBoundaries(1, accepted);
                if (accepted) {
                    b.startWrite(recs, 0, fixed);
                    reserveBoundary(recs, fixed, flushChains);
                    shape.refit(this);
                }
            }
        }
        if (shape.recordPlan().maxLength() <= 0 && !shape.recordPlan().isFlush()) return false;
        group = new RecordGroup();
        return true;
    }

    private boolean fitFrame(int n) {
        if (fits(n)) return true;
        if ((!open && group == null) || !newRecordFits(n)) return false;
        end(false);
        return fits(n);
    }

    private void reserveBoundary(int record, long extra, Accounts.Chains chains) {
        if (extra > 0) b.reserve(shape.owner(), pipe, record, chains, extra, 0);
    }

    private boolean newRecordFits(int n) {
        return !closed && codecEntries != 0 && n <= recMax && startCost() + n <= budget - (open ? pendLen(false) : 0);
    }

    /** Appends a frame of n bytes written by f; false when it does not fit. */
    boolean frame(int n, boolean elicits, Consumer<ByteBuffer> f) {
        return controlFrame(n, elicits, false, f);
    }

    boolean copiedFrame(int n, boolean elicits, Consumer<ByteBuffer> f) {
        return controlFrame(n, elicits, true, f);
    }

    private boolean controlFrame(int n, boolean elicits, boolean repeated, Consumer<ByteBuffer> f) {
        return FrameClass.CONTROL.maySend(pipe) && frame(n, elicits, f, false, !repeated);
    }

    boolean pathFrame(FrameKind kind, int bytes, boolean elicits, boolean repeated, Consumer<ByteBuffer> encode) {
        if (!FrameClass.maySend(pipe, kind, -1) || !frame(bytes, elicits, encode, false, !repeated)) return false;
        if (group != null) Seq.last(group.frames).qualityOpportunity(kind == FrameKind.PIPE_ACK);
        else qualityOpportunity |= kind == FrameKind.PIPE_ACK;
        return true;
    }

    /** A frame that needs room in the retransmission history if multipath is in use. */
    boolean trackedFrame(int bytes, boolean repeated, Consumer<ByteBuffer> encode, FrameDesc desc) {
        boolean allowed = switch (desc.kind()) {
            case ABANDON -> FrameClass.maySend(pipe, FrameKind.PIPE_ABANDON, desc.id());
            case STATUS -> FrameClass.maySend(pipe, FrameKind.PIPE_STATUS, desc.id());
            default -> FrameClass.CONTROL.maySend(pipe);
        };
        if (!allowed || !historyRoom() || !frame(bytes, true, encode, false, !repeated)) return false;
        logFrame(desc);
        return true;
    }

    boolean historyRoom() { return historySlots != 0; }

    /** The mandatory first frame of the bootstrap pipe precedes every negotiated frame. */
    boolean bootstrapParameters(byte[] parameters) {
        int n = VarInt.length(FrameType.TRANSPORT_PARAMETERS)
                + VarInt.length(parameters.length) + parameters.length;
        return frame(n, true, b -> FrameEncoder.transportParameters(b, parameters), true, false);
    }

    boolean setupFrame(int n, boolean elicits, Consumer<ByteBuffer> f) {
        return FrameClass.CONTROL.maySend(pipe) && frame(n, elicits, f, true, false);
    }

    boolean closeFrame(int bytes, Consumer<ByteBuffer> encode) {
        return FrameClass.maySend(pipe, FrameKind.CONNECTION_CLOSE, -1) && frame(bytes, false, encode, true, false);
    }

    private boolean frame(int n, boolean elicits, Consumer<ByteBuffer> f, boolean setup, boolean original) {
        // The record floor keeps every unsplittable frame within a record: one beyond it would wait forever.
        if (n > recMax) throw new IllegalStateException("a " + n + "-byte frame exceeds the " + recMax + "-byte record limit");
        if (!fitFrame(n)) return false;
        if (stage()) {
            var out = ByteBuffer.allocate(n);
            f.accept(out);
            group.add(new RecordGroup.Frame(out.flip(), null, -1, 0, 0, original, elicits, setup));
            codecEntries--;
            return true;
        }
        codecEntries--;
        begin();
        flushPend(true);
        ByteBuffer a = b.arena(n);
        int p0 = a.position();
        f.accept(a);
        int l = a.position() - p0;
        b.arenaSeg(p0);
        recBytes += l;
        budget -= l;
        if (elicits) elicit = true;
        prefix |= setup;
        if (original) {
            own += l;
            control |= shape != null && shape.wantsOutbound();
        }
        return true;
    }

    /** Adds STREAM data; a contiguous continuation of the pending frame joins it. */
    boolean stream(Stream stream, long off, SendQueue.Peek fragment, boolean fin, boolean original) {
        return stream(stream.id, off, fragment, fin, original, Math.toIntExact(stream.snd.preLen()));
    }

    boolean stream(long id, long off, ByteBuffer data, Pin pn, boolean fin, boolean original) {
        return stream(id, off, data == null ? null : new SendQueue.Peek(data, pn, null, 0, 0), fin, original, 0);
    }

    private boolean stream(long id, long off, SendQueue.Peek fragment, boolean fin, boolean original, int preamble) {
        if (!FrameClass.DATA.maySend(pipe) || !historyRoom() || codecEntries == 0) return false;
        ByteBuffer data = fragment == null ? null : fragment.data();
        Pin pn = fragment == null ? Pin.NONE : fragment.pin();
        int len = data == null ? 0 : data.remaining();
        int n = FrameEncoder.streamHeaderLength(id, off, len, true) + len;
        if (open && continues(id, off, len)) {
            int grow = FrameEncoder.streamHeaderLength(id, pendOff, pendN + len, true) + len
                    - FrameEncoder.streamHeaderLength(id, pendOff, pendN, true);
            int grown = recBytes + pendLen(true) + grow;
            if (grown <= recMax && pendLen(true) + grow <= budget) {
                codecEntries--;
                appendPayload(data, pn);
                pendN += len;
                pendFin = fin;
                if (fragment != null) fragment.attachReceipt(b);
                reliable |= len > 0 || fin;
                if (original) ownsStream(len, fin);
                if (!pn.none()) b.pin(pn);
                return true;
            }
        }
        RecordGroup.Frame tail = group == null ? null : Seq.last(group.frames);
        boolean joins = tail != null && tail.stream() && !tail.fin() && tail.id == id
                && tail.offset + tail.length() == off && tail.original == original && len > 0;
        if (joins && len + tail.header(0, tail.length() + len, true) - tail.header(0, tail.length(), true) > roomWithoutPlan()) joins = false;
        if (!joins && !fitFrame(n)) return false;
        if (stage()) {
            if (!joins) {
                tail = new RecordGroup.Frame(null, null, id, off, preamble, original, true, false);
                group.add(tail);
            }
            tail.appendStream(fragment, len, fin);
            if (fragment != null) {
                if (!pn.none()) b.pin(pn);
                if (fragment.receiptBytes() > 0) b.holdCharge(fragment.receipt().charge());
            }
            codecEntries--;
            return true;
        }
        if (fragment != null) fragment.attachReceipt(b);
        codecEntries--;
        begin();
        flushPend(true);
        if (off == 0 && original && pipe != null && pipe.shape() != null) {
            pipe.shape().owner().firstFrame(this, id, recs);
        }
        pendOn = true;
        pendDatagram = false;
        reliable |= len > 0 || fin;
        pendId = id;
        pendOff = off;
        pendFin = fin;
        pendN = len;
        if (original) ownsStream(len, fin);
        appendPayload(data == null ? ByteBuffer.allocate(0) : data, pn);
        if (!pn.none()) b.pin(pn);
        elicit = true;
        qualityOpportunity = true;
        handoff.wroteData();
        return true;
    }

    private boolean continues(long id, long off, int len) {
        return pendOn && !pendDatagram && !pendFin && pendId == id && pendOff + pendN == off && len > 0;
    }

    /** The largest Size of this lane's records. */
    int recordLimit() {
        return recMax;
    }

    /** Adds a DATAGRAM frame (LEN omitted when it ends its record). */
    boolean datagram(byte[] data, int ownPayload, Datagrams.NativeWork item, Datagrams.SendFlow flow,
                     java.util.function.Predicate<Datagrams.NativeWork> eligible, Datagrams.Out separate) {
        if (!FrameClass.DATA.maySend(pipe)) return false;
        int length = (data == null ? 0 : data.length) + (separate == null ? 0 : separate.length);
        int n = 1 + VarInt.length(length) + length;

        if (item != null && !open && group == null && shape != null && newRecordFits(n)) shape.recordDatagram(this, item, flow, eligible);
        if (!fits(n)) {
            if ((!open && group == null) || !newRecordFits(n)) return false;
            end(false);
            if (item != null && shape != null) shape.recordDatagram(this, item, flow, eligible);
            if (!fits(n)) return false;
        }
        if (item != null && shape != null) shape.recordDatagramSent(item);
        if (stage()) {
            var frame = new RecordGroup.Frame(null, data, -1, 0, 0, ownPayload >= 0, true, false);
            frame.ownPayload(ownPayload);
            group.add(frame);
            codecEntries--;
            return true;
        }
        codecEntries--;
        begin();
        flushPend(true);
        pendOn = true;
        pendDatagram = true;
        if (ownPayload >= 0) {
            own += ownPayload;
            this.data = true;
        }
        pendN = length;
        if (data != null) appendPayload(ByteBuffer.wrap(data), Pin.NONE);
        if (separate != null && separate.length != 0) {
            Pin pin = separate.owner == null ? Pin.NONE : new Pin(separate.owner);
            if (!pin.none()) b.pin(pin);
            appendPayload(ByteBuffer.wrap(separate.payload, separate.offset, separate.length), pin);
        }
        elicit = true;
        qualityOpportunity = true;
        handoff.wroteData();
        return true;
    }

    void chargeDatagram(CarrierCharge charge, int payloadLength) {
        if (group == null) b.charge(charge, 0, payloadLength);
        else if (charge != null) {
            var f = Seq.last(group.frames);
            f.chargeDatagram(charge, payloadLength);
            b.holdCharge(charge);
        }
    }

    private boolean inline(int index) {
        return (!pendDatagram && pendData.get(index).remaining() < INLINE_PAYLOAD_LIMIT)
                || pendPins.get(index).none();
    }

    private void flushPend(boolean withLen) {
        if (!pendOn) return;
        pendOn = false;
        int hl = pendDatagram ? 1 + (withLen ? VarInt.length(pendN) : 0)
                : FrameEncoder.streamHeaderLength(pendId, pendOff, pendN, withLen);
        if (pendDatagram || pendN > 0) pacedFrames += hl + pendN;
        if (pendingSplitHeader != 0) {
            splitDataStart = b.bytes();
            splitDataHeader = pendingSplitHeader;
            pendingSplitHeader = 0;
        }
        if (pendFinOnly) own += hl - (withLen && bareFrames >= 0 ? lengthBytes : 0);
        pendFinOnly = false;
        // Reserve the header and every inline run together so that no
        // later fragment has to copy an earlier one during arena growth.
        int count = pendData == null ? 0 : pendData.size();
        int bytes = hl;
        for (int i = 0; i < count; i++) {
            if (inline(i)) bytes += pendData.get(i).remaining();
        }
        ByteBuffer a = b.arena(bytes);
        int p0 = a.position();
        if (pendDatagram) FrameEncoder.datagramHeader(a, pendN, withLen);
        else FrameEncoder.streamHeader(a, pendId, pendOff, pendN, pendFin, withLen);
        for (int i = 0; i < count; i++) {
            ByteBuffer d = pendData.get(i);
            if (inline(i)) {
                int at = a.position();
                int length = d.remaining();
                Bufs.get(d, d.position(), a.array(), a.arrayOffset() + at, length);
                a.position(at + length);
            } else {
                if (p0 != a.position()) b.arenaSeg(p0);
                b.refSeg(d);
                p0 = a.position();
            }
        }
        if (p0 != a.position()) b.arenaSeg(p0);
        clearPayload();
        int l = hl + pendN;
        recBytes += l;
        budget -= l;
    }

    /** Closes the open record and writes its Size. */
    void end() { end(true); }

    private void end(boolean allowQuality) {
        if (group != null) {
            endGroup(allowQuality);
            return;
        }
        if (!open) return;
        Shaping.PipeShape ps = shape;
        int bare = recBytes + pendLen(false);
        boolean merge = ps != null && bare > 0 && !prefix && canStandaloneCover()
                && ps.mergeTarget(this, recs);
        boolean report = allowQuality && peerQuality != null && qualityOpportunity && !prefix && codecEntries != 0
                && (!firstAttachmentRecord || recs != 0);
        if (ps != null && ps.planned() && bare > 0) {
            endShaped(ps, report, merge);
        } else {
            if (report) writeQuality(bare, Long.MAX_VALUE, false);
            reportRoom = 0;
            if (merge) merge(ps);
            flushPend(false);
        }
        if (ps != null && ps.firstLayout(this, recs)) ps.reject(RuntimeReason.CLIPPED_ROOM);
        open = false;
        if (recBytes == 0) {
            budget += recordWorkspace;
            if (framing == Framing.BYTES) b.dropSegs(sizeSeg);
            return;
        }
        int head = sizeBytes(recBytes);
        int start = b.bytes() - recBytes;
        boolean standalone = coverLength > 0 && Seq.last(coverResults).standalone();
        if (standalone) b.standalone(recs);
        int baselineHead = standalone ? 0 : sizeBytes(bareFrames < 0 ? recBytes : bareFrames);
        baselineHead -= splitSizeBytes;
        // Size growth follows the ordinary Size bytes and precedes the frames.
        b.extraSpan(start + baselineHead, head - baselineHead);
        b.extraSpan(head + splitDataStart, splitDataHeader);
        splitDataHeader = splitSizeBytes = 0;
        b.extraSpan(head + lengthStart, lengthBytes);
        b.extraSpan(head + qualityStart, qualityBytes);
        b.extraSpan(head + paddingStart, paddingBytes);
        b.extraSpan(head + coverStart, coverLength);
        int first = sizeSeg;
        if (framing == Framing.BYTES) {
            ByteBuffer a = b.arena(head);
            int p0 = a.position();
            VarInt.put(a, recBytes);
            b.fillSeg(sizeSeg, p0);
            budget -= a.position() - p0;
        }
        if (coverLength > 0) {
            var cover = Seq.last(coverResults);
            int growth = head - (standalone ? 0 : sizeBytes(recBytes - coverLength));
            b.cover(recs, coverSegment, coverStart + head, head - growth, growth, cover, coverPayment, pacedFrames != 0);
            coverPayment = Accounts.NONE;
            coverLength = 0;
        }
        b.addRecord(first, b.segmentCount(), recBytes);
        b.recordReceipt(own, data && !prefix, control && !prefix, reliable);
        recs++;
        // Charge encoded data and the canonical Size once per data-bearing record.
        if (pacedFrames != 0) handoff.addPaced(pacedFrames + VarInt.length(recBytes));
        handoff.addRecord(recBytes, elicit, trackDelivery);
    }

    private void endGroup(boolean allowQuality) {
        var selected = group;
        group = null;
        var ps = shape;
        int baseline = selected.size(false);
        var records = selected.layout(this, ps);
        var info = ps.carrierInfo(this);
        int bytes = 0, history = 0, pieces = 0;
        long envelopes = 0;
        for (int i = 0; i < records.size(); i++) {
            var r = records.get(i);
            bytes += r.frames() + sizeBytes(r.frames());
            if (i > 0) envelopes += info.overhead(r.writeStart);
            for (var part : r.parts) {
                history += part.history().size();
                if (part.from() != 0) pieces++;
            }
        }
        int extra = bytes - baseline - sizeBytes(baseline);
        long increment = Math.max(0, envelopes + extra);
        int boundaries = records.size() - 1;
        boolean fits = (long) bytes + (long) recordWorkspace * records.size() <= budget
                && pieces <= codecEntries && history - stagedHistory <= historySlots;
        // The first plan exists in both layouts: the whole group pays under its charge.
        var chains = ps.owner().chains(ps.recordPlan().charge(), UnitClass.RECORD);
        boolean accept = ps.active() && fits && increment <= ps.owner().room(pipe, chains);
        if (boundaries != 0 && fits) ps.countBoundaries(boundaries, accept);
        if (!accept) {
            records = java.util.List.of(selected.ordinary(ps.recordPlan(), writeStart()));
            bytes = baseline + sizeBytes(baseline);
            envelopes = increment = 0;
        } else codecEntries -= pieces;
        ps.finishSamples(records.size());
        historySlots += stagedHistory;
        stagedHistory = 0;

        // Assign the positive encoded difference to actual extra Size and continuation-header spans.
        // An implicit tail may have saved a LEN field. That saving offsets the added framing.
        long remaining = Math.max(0, increment - envelopes);
        for (int i = records.size() - 1; i >= 0; i--) {
            var r = records.get(i);
            remaining -= r.assignFramingExtra(sizeBytes(r.frames()), remaining);
        }
        long fixedLeft = Math.min(envelopes, increment);
        for (int i = 0; i < records.size(); i++) {
            var r = records.get(i);
            int fixed = i == 0 ? 0 : (int) Math.min(fixedLeft, info.overhead(r.writeStart));
            fixedLeft -= fixed;
            reserveBoundary(recs + i, (long) r.sizeExtra() + r.headerExtra() + fixed, chains);
            if (i != 0) {
                boolean waits = r.wait > records.get(i - 1).wait;
                if (waits || (r.writeStart && !info.writesEachRecord()))
                    b.startWrite(recs + i, waits ? ps.readyAfter(r.wait) : 0, 0);
                if (fixed != 0) {
                    int transform = Math.min(fixed, info.recordOverhead());
                    b.splitRecord(recs + i, transform, fixed - transform);
                }
            }
        }

        emittingGroup = true;
        groupChains = chains;
        int recordsLeft = records.size();
        for (var r : records) {
            pendingFlush = false;
            if (recordsLeft != records.size() && shape != null) ps.install(this, r.plan);
            bytes -= r.frames() + sizeBytes(r.frames());
            splitTail = bytes + --recordsLeft * recordWorkspace;
            splitSizeBytes = r.sizeExtra();
            begin();
            pendingSplitHeader = r.headerExtra();
            for (var part : r.parts) emit(part, ps);
            end(allowQuality && recordsLeft == 0);
            pendingFlush = r.plan.isFlush();
            // A write boundary this record's Flush adds pays under the plan that asked for it.
            flushChains = ps.owner().chains(r.plan.charge(), UnitClass.RECORD);
        }
        emittingGroup = false;
        splitTail = 0;
    }

    private void emit(RecordGroup.Part part, Shaping.PipeShape ps) {
        var f = part.frame();
        f.handOff(handoff, part.from() == 0);
        flushPend(true);
        elicit |= f.elicits;
        prefix |= f.setup;
        if (f.control != null) {
            b.refSeg(f.control);
            recBytes += f.length();
            budget -= f.length();
            if (f.original) {
                own += f.length();
                control |= ps.wantsOutbound();
            }
            qualityOpportunity |= f.quality();
        } else {
            qualityOpportunity = true;
            handoff.wroteData();
            pendOn = true;
            pendDatagram = f.datagram != null;
            pendN = part.length();
            if (pendDatagram) {
                appendPayload(ByteBuffer.wrap(f.datagram), Pin.NONE);
                own += f.own();
                data |= f.original;
                f.attachCharge(b);
            } else {
                pendId = f.id;
                pendOff = f.offset + part.from();
                pendFin = f.fin() && part.from() + pendN == f.length();
                reliable |= pendN > 0 || pendFin;
                if (f.original) {
                    ownsStream(pendN, pendFin);
                    if (pendOff == 0 && pipe != null && shape != null) ps.owner().firstFrame(this, pendId, recs);
                }
                int end = part.from() + pendN;
                int at = 0;
                for (var fragment : f.parts) {
                    int length = fragment.data().remaining();
                    int lo = Math.max(0, part.from() - at), hi = Math.min(length, end - at);
                    if (hi > lo) {
                        appendPayload(Bufs.slice(fragment.data(), fragment.data().position() + lo, hi - lo), fragment.pin());
                        int charged = Math.min(fragment.receiptBytes(), hi);
                        if (charged > lo) {
                            var receipt = fragment.receipt();
                            long start = receipt.offset() + fragment.position();
                            b.charge(receipt.charge(), start + lo, start + charged);
                        }
                    }
                    at += length;
                    if (at >= end) break;
                }
            }
        }
        for (var d : part.history()) logFrame(d);
    }

    private void endShaped(Shaping.PipeShape ps, boolean report, boolean merge) {
        int tail = pendLen(false);
        int bare = recBytes + tail;
        int full = recBytes + pendLen(true);
        bareFrames = bare;
        int target = ps.target(bare);
        var chains = emittingGroup ? groupChains : ps.owner().chains(ps.recordPlan().charge(), UnitClass.RECORD);
        long room = ps.owner().room(pipe, chains);
        int available = Math.min(maxFrames(), bare + (int) Math.min(recMax, room));
        if (ps.owner().noPadding() || !FrameClass.maySend(pipe, FrameKind.PADDING, -1)) available = bare;
        // Keep the existing record intact if the remaining budget has shrunk below its size.
        // Not Math.clamp: available may fall below bare, and then bare stands.
        int capped = Math.min(target, available);
        int padded = Math.max(capped, bare);
        while (padded > bare && cost(bare, padded) > room) padded--;
        long clipped = 0;
        if (padded < target) {
            long wanted = cost(bare, Math.min(maxFrames(), target));
            RuntimeReason unpaid = ps.owner().noPadding() || wanted <= room ? null : ps.owner().shortfall(pipe, chains, wanted);
            ps.owner().clip(ps.owner().noPadding() ? RuntimeReason.DISABLED : unpaid != null ? unpaid : RuntimeReason.CLIPPED_ROOM);
            // Both are complete layout differences, the size field's growth included.
            if (unpaid != null) clipped = wanted - cost(bare, padded);
        }
        if (report && writeQuality(bare, room, true)) {
            padded = Math.max(padded, recBytes);
            paddingStart = b.bytes();
            paddingBytes = padded - recBytes;
            pad(paddingBytes);
            pay(ps, chains, cost(bare, padded), clipped);
            if (merge) merge(ps);
        } else if (padded > full) {
            lengthBytes = full - bare;
            if (lengthBytes > 0) lengthStart = b.bytes() + pendLen(true) - pendN - lengthBytes;
            flushPend(true);
            paddingStart = b.bytes();
            paddingBytes = padded - full;
            pad(paddingBytes);
            pay(ps, chains, cost(bare, padded), clipped);
            if (merge) merge(ps);
        } else {
            paddingStart = b.bytes();
            paddingBytes = padded - bare;
            pad(paddingBytes);
            pay(ps, chains, cost(bare, padded), clipped);
            if (merge) merge(ps);
            flushPend(false);
        }
        ps.ended(this);
    }

    private boolean writeQuality(int bare, long room, boolean shaped) {
        int full = recBytes + pendLen(true);
        long allowance = !shaped && qualityBudget != null
                ? qualityBudget.room(pipe, qualityBudget.chains(null, UnitClass.RECORD)) : room;
        int limit = Math.min(maxFrames(), bare + (int) Math.min(recMax, allowance));
        while (limit > full && cost(bare, limit) > allowance) limit--;
        var batch = peerQuality.plan(qualityAt, limit - full);
        if (batch == null) return false;
        if (shaped) {
            bareFrames = bare;
            lengthBytes = full - bare;
            if (lengthBytes > 0) lengthStart = b.bytes() + pendLen(true) - pendN - lengthBytes;
        }
        flushPend(true);
        qualityStart = b.bytes();
        int bytes = batch.size();
        if (shaped) qualityBytes = bytes;
        ByteBuffer out = b.arena(bytes);
        int pos = out.position();
        batch.encode(out);
        b.arenaSeg(pos);
        recBytes += bytes;
        budget -= bytes;
        codecEntries--;
        peerQuality.commit(batch, qualityAt);
        return true;
    }

    private int sizeBytes(int frames) { return framing == Framing.BYTES ? VarInt.length(frames) : 0; }

    private int cost(int before, int after) { return after + sizeBytes(after) - before - sizeBytes(before); }

    /** Reserves the increment of the record being built under its chains, and notes the padding they did not admit. */
    private void pay(Shaping.PipeShape ps, Accounts.Chains chains, long cost, long clipped) {
        added += cost;
        if (cost == 0 && clipped == 0) return;
        b.reserve(ps.owner(), pipe, recs, chains, cost, clipped);
    }

    /** Exact record capacity with the remaining batch budget, including a length-width transition. */
    private int maxFrames() {
        int total = (open ? recBytes : -recordWorkspace) + budget - splitTail;
        int fit = Math.min(recMax, total);
        while (fit > 0 && fit + sizeBytes(fit) > total) fit--;
        return fit;
    }

    private void pad(int n) {
        if (n <= 0) return;
        b.refSeg(Bufs.slice(ZERO_PAD, 0, n));
        recBytes += n;
        budget -= n;
    }

    void cover() {
        Shaping.PipeShape ps = shape;
        end();
        if (!ps.standaloneDue()) return;
        int capacity = closed || held || codecEntries == 0 ? 0 : Math.max(0, maxFrames());
        int fixed = ps.overHere(this);
        if (capacity == 0 && b.n() != 0) return;
        int bytes = admit(ps, capacity, n -> n + sizeBytes(n) + fixed, priorWire(ps), true);
        if (bytes == 0) return;
        shape = null;
        codecEntries--;
        begin();
        coverPad(bytes);
        end();
        shape = ps;
    }

    private long priorWire(Shaping.PipeShape ps) {
        return b.bytes() - (open ? recBytes : 0) + ps.framingBytes(this);
    }

    private void merge(Shaping.PipeShape ps) {
        int baseline = recBytes + pendLen(false);
        if (bareFrames < 0) bareFrames = baseline;
        int cap = ps.maxFrames(ps.overHere(this));
        int capacity = Math.max(0, Math.min(maxFrames(), cap) - baseline);
        long candidate = priorWire(ps) + baseline + sizeBytes(baseline) + ps.overHere(this);
        int bytes = admit(ps, capacity, n -> cost(baseline, baseline + n), candidate, false);
        // A trailing implicit-length frame can keep its original encoding.
        if (bytes != 0) coverPad(bytes);
    }

    private int admit(Shaping.PipeShape ps, int capacity, java.util.function.IntUnaryOperator cost,
                      long candidate, boolean standalone) {
        CoverIntent request = ps.intent();
        var result = ps.owner().admit(ps, request, capacity, cost, candidate,
                standalone && !ps.owner().peerZmux(), pingRequests);
        if (!standalone && capacity == 0 && result.reason() == RuntimeReason.CLIPPED_ROOM
                && request.placement() == CoverIntent.Placement.MERGE_OPPORTUNISTIC) {
            ps.deferCoverToStandalone();
            return 0;
        }
        ps.clearInjection();
        if (coverResults == null) coverResults = new ArrayList<>(1);
        coverResults.add(new CoverResult(ps, request, result.bytes(), result.cost(), standalone, result.reason()));
        if (!request.target() && result.bytes() > 0 && result.bytes() < request.amount()) ps.owner().clamp();
        added += result.cost();
        if (result.cost() != 0) coverPayment = ps.owner().reserveCover(Seq.last(coverResults), pipe);
        return result.bytes();
    }

    private void coverPad(int n) {
        coverSegment = b.segmentCount();
        coverStart = b.bytes();
        coverLength = n;
        pad(n);
    }

    /** The shaped pipe of this batch. */
    void shape(Shaping.PipeShape ps) { shape = ps; }

    /** Check the existing data gate before sampling a record for an eligible STREAM range. */
    int streamRoom(int header) {
        int ordinary = roomWithoutPlan() - header;
        if (shape == null || ordinary <= 0) return ordinary - reportRoom;
        if (shape.dataFit(this, ordinary) <= 0) return 0;
        return dataFit(room() - header);
    }

    /** The planned record waits for its delay. */
    void holdRecord() { held = !noHold; }

    /** The batch carries frames that no planned delay holds. */
    void neverHold() {
        noHold = true;
        held = false;
    }

    /** Bounds the data bytes of a STREAM frame, room, by the shaping gate. */
    int dataFit(int room) {
        return shape == null ? room : shape.dataFit(this, room);
    }

    /** Records a frame of the record being built (multipath retention only). */
    void logFrame(FrameDesc d) {
        if (!retain) return;
        if (!historyRoom()) throw new IllegalStateException("missing history slot");
        historySlots--;
        if (group != null) {
            Seq.last(group.frames).history.add(d);
            stagedHistory++;
            return;
        }
        handoff.addFrame(d);
    }

    /** A frame that counts as activity and is not a PING request was written. */
    void wroteActivity() {
        onHandoff(WriteHandoff::wroteActivity);
    }

    /** A RESET_STREAM, RESET_STREAM_AT or STOP_SENDING frame was written. */
    void wroteTraffic() { onHandoff(WriteHandoff::wroteTraffic); }

    /** A PING request was written (activity; the batch may still be only PINGs). */
    void wrotePingRequest() {
        onHandoff(WriteHandoff::wrotePingRequest);
        pingRequests++;
    }

    /** QX_PING requests written in this batch. */
    private int pingRequests;
    int pingRequests() { return pingRequests; }

    /** CONNECTION_CLOSE was written: nothing more goes into this batch. */
    void close() {
        closed = true;
    }

    /** PIPE_LANE was written as the lane's only record. */
    void closeLaneOnly() {
        closed = true;
        laneOnly = true;
    }

    /** Whether this is the batch's first new stream data (and marks it written). */
    boolean firstNewData() {
        if (newData) return false;
        newData = true;
        return true;
    }

    /** Multipath: log the frames of a batch for pipe p for retention. */
    void retainFor(Pipe p, int slots) {
        retain = true;
        trackDelivery(); // Retained frames need record boundaries for partial ACKs.
        historySlots = slots;
        pipe = p;
    }

    /** A PIPE_PING was written. */
    void pingWritten(boolean suspicion) {
        onHandoff(sent -> sent.wrotePipePing(suspicion));
    }

    /** A revalidation PIPE_PING was written. */
    void revalPingWritten() {
        onHandoff(WriteHandoff::wroteRevalidation);
    }

    /** Limits the stream data of this batch to the pacer's room (0: none). */
    void limitData(long room) {
        dataRoom = room;
    }

    /** The just-written STREAM frame contains original bytes or an original FIN. */
    private void ownsStream(int n, boolean fin) {
        own += n;
        data |= n > 0;
        pendFinOnly = n == 0 && fin;
        control |= pendFinOnly;
    }

    /** Charges n bytes of stream data to the limiter's room. */
    void spendData(long n) {
        dataSpent += n;
        if (dataRoom > 0) dataRoom = Math.max(dataRoom - n, 0);
        if (shape != null) shape.spent(n);
    }
}
