package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import java.util.ArrayList;

/**
 * One attachment: an inbound and/or an outbound direction, each with its lanes. The state of a
 * direction or lane is split by owner: each component keeps its part in a slot it alone writes
 * ({@link Transmitter.LaneTx}, {@link AckEngine.LaneAck}, {@link Lanes.LaneState}, {@link RecordReceiver.LaneRx},
 * {@link AckEngine.InAck}, {@link AckEngine.Send}, {@link Lanes.Out}, {@link Pacer.Slot}, {@link QualityMonitor.PipeQ});
 * the few fields kept here change only through this class's transitions.
 */
final class Pipe {
    final long id;
    final PipeReceipt receipt;
    private InjectionTally injection;
    private long recordSplits, recordSplitRejectedOverheadLimit;

    long recordSplits() { return recordSplits; }
    long recordSplitRejectedOverheadLimit() { return recordSplitRejectedOverheadLimit; }

    void recordSplits(int count, boolean accepted) {
        if (accepted) recordSplits = BalanceMeter.addSat(recordSplits, count);
        else recordSplitRejectedOverheadLimit = BalanceMeter.addSat(recordSplitRejectedOverheadLimit, count);
    }

    void recordInjection(io.zmux.shaping.RuntimeReason reason) {
        if (injection == null) injection = new InjectionTally();
        injection.record(reason);
    }

    io.zmux.shaping.InjectionStats injectionStats() {
        return injection == null ? io.zmux.shaping.InjectionStats.ZERO : injection.snapshot();
    }

    void endFirstRtt(Throwable cause) {
        receipt.firstRtt().settle(cause == null ? receipt.gone() : cause);
    }
    private boolean holdLocal;
    private boolean holdPeer;

    boolean held() { return holdLocal || holdPeer; }

    boolean holdLocal() { return holdLocal; }

    boolean holdPeer() { return holdPeer; }

    /** Applies the host's hold and reports a change of source. */
    boolean setLocalHold(boolean value) {
        if (holdLocal == value) return false;
        holdLocal = value;
        return true;
    }

    /** Applies an authenticated peer request and reports a change of source. */
    boolean setPeerHold(boolean value) {
        if (holdPeer == value) return false;
        holdPeer = value;
        return true;
    }

    private SessionCapacity.Member member;

    SessionCapacity.Member member() { return member; }

    void member(SessionCapacity.Member value) { member = value; }

    /** The carrier connection of lane 0, compared by identity (lanes). */
    private Object conn;
    private Object receiveCarrier;
    private LossBaseline lossBaseline;
    long carrierMinimum = -1;
    long observedPriority;
    int observedClass;

    void receiveCarrier(Object connection) { receiveCarrier = connection; }

    /** The physical carrier the pipe receives on, compared by identity. */
    Object receiveCarrier() { return receiveCarrier != null ? receiveCarrier : conn != null ? conn : this; }

    /** What the session's peer reports count the loss of the sending carrier from; null without counters or reports. */
    LossBaseline lossBaseline() { return lossBaseline; }

    void lossBaseline(LossBaseline baseline) { lossBaseline = baseline; }

    /** The kind of the pipe's carrier, null when undeclared. */
    private final io.zmux.CarrierKind carrier;
    private final InDir in;
    private final OutDir out;
    /** The session queued this carrier's terminal action, independently of inbound EOF. */
    private boolean carrierCloseRequested;

    boolean requestCarrierClose() {
        if (carrierCloseRequested) return false;
        carrierCloseRequested = true;
        return true;
    }

    /** Multipath side storage; null outside multipath. */
    private volatile Attach mp;
    /** Record shaping of the outbound direction; null until a shaper was set. */
    private Shaping.PipeShape shape;
    private OutputObservation wireObservation = new OutputObservation();
    OutputObservation wireObservation() { return wireObservation; }
    void wireObservation(OutputObservation output) { wireObservation = output; }

    /** The account scope of the outbound attachment; null until its first planned unit. */
    Accounts.Scope accounts() { return wireObservation.accounts(); }

    /** When a record carrying a traffic frame last went out or came in completely; MIN_VALUE: never. */
    private long lastTraffic = Long.MIN_VALUE;

    long lastTraffic() { return lastTraffic; }

    void traffic(long now) { lastTraffic = now; }

    Shaping.PipeShape shape() { return shape; }

    /** The admission value of the carrier that joined the pipe, opaque; null without one. */
    private Object admitted;

    Object admitted() { return admitted; }

    /** The activation hold: any state but NONE is not sendable for the scheduler or reinjection. */
    private HoldState hold = HoldState.NONE;

    boolean activeHeld() { return hold != HoldState.NONE; }

    HoldState holdState() { return hold; }

    void holdState(HoldState state) { hold = state; }

    void admitted(Object v) { admitted = v; }

    /** Installs the outbound direction's shaping state (Shaping only). */
    void shape(Shaping.PipeShape ps) { shape = ps; }

    Pipe(long id, InDir in, OutDir out, Attach mp, io.zmux.CarrierKind carrier) {
        this.id = id;
        receipt = new PipeReceipt(id, new FirstRtt(out == null ? CoreException.pipeDirection(id) : null));
        this.carrier = carrier;
        this.in = in;
        this.out = out;
        this.mp = mp;
        shareRtt();
    }

    /**
     * One RTT estimator per pipe: an attachment and the outbound direction share it. A pipe
     * attached once it had samples keeps them; otherwise the attachment's initial estimate stands.
     */
    private void shareRtt() {
        if (mp == null || out == null) return;
        if (out.snd.rtt().has()) mp.useRtt(out.snd.rtt());
        else out.snd.useRtt(mp.rtt());
    }

    InDir in() {
        return in;
    }

    OutDir out() {
        return out;
    }

    Attach mp() {
        return mp;
    }

    /** MULTIPATH Section 8.5 liveness includes held attachments. */
    boolean liveOut() {
        return out != null && mp != null && !mp.retired() && mp.liveOut();
    }

    boolean liveIn() {
        return in != null && mp != null && !mp.retired() && (mp.in() == Attach.IN_JOINING || mp.in() == Attach.IN_OPEN);
    }

    boolean servingOut() { return liveOut() && !held(); }

    boolean servingIn() { return liveIn() && !held(); }

    Object conn() {
        return conn;
    }

    io.zmux.CarrierKind carrier() {
        return carrier;
    }

    /** The host's label of the transform the pipe's carrier runs, "" when none. */
    private String variant = "";

    String variant() { return variant; }

    void variant(String v) { variant = v; }

    /** The label the application gave the pipe's carrier, or null. */
    private String label;

    String label() {
        return label;
    }

    void label(String l) {
        label = l;
    }

    /** Records the carrier connection of lane 0. */
    void conn(Object c) {
        conn = c;
    }

    /** The session moved to multipath: a pipe attached before it gets its attachment state, once. */
    void attach(Attach a) {
        if (mp != null) throw new IllegalStateException("pipe " + id + " already attached");
        mp = a;
        shareRtt();
    }

    static final class InDir {
        /** In arrival order, lane 0 first; add only through {@link #add}. */
        final ArrayList<InLane> lanes = new ArrayList<>(1);
        /** Lanes other than 0 by number; null until the peer opens one. */
        private LongMap<InLane> byLane;
        private boolean ended;
        private boolean closeRead;
        private PeerQuality.Receive quality;

        PeerQuality.Receive quality() { return quality; }

        PeerQuality.Receive ensureQuality() {
            if (quality == null) quality = new PeerQuality.Receive();
            return quality;
        }
        final AckEngine.InPipeAck ack = new AckEngine.InPipeAck();

        /** An inbound direction with lane 0. */
        InDir(InLane first) {
            add(first);
        }

        /** Lane 0, present from construction on. */
        InLane first() { return Seq.first(lanes); }

        InLane lane(long l) {
            if (l == 0) return first();
            return byLane == null ? null : byLane.get(l);
        }

        void add(InLane il) {
            lanes.add(il);
            if (il.lane == 0) return;
            if (byLane == null) byLane = new LongMap<>(InLane[]::new, 4);
            byLane.put(il.lane, il);
        }

        boolean ended() {
            return ended;
        }

        /** Whether the peer's CONNECTION_CLOSE was read on this pipe: it sends nothing after it. */
        boolean closeRead() {
            return closeRead;
        }

        void readClose() {
            closeRead = true;
        }

        /** The inbound direction ended: every lane ended, or the attachment failed. */
        void end() {
            ended = true;
        }
    }

    static final class InLane {
        final long lane;
        final RecordReceiver.LaneRx rx;
        private ReceiveTiming timing;
        private long qualityGeneration;

        ReceiveTiming timing() { return timing; }

        ReceiveTiming ensureTiming(io.zmux.internal.memory.SharedMemory.Receive budget) {
            if (timing == null) timing = new ReceiveTiming(budget);
            return timing;
        }

        long qualityGeneration() { return qualityGeneration; }

        void qualityGeneration(long generation) { qualityGeneration = generation; }
        final AckEngine.InAck ack = new AckEngine.InAck();

        InLane(long lane, boolean expectTp, boolean expectLane) {
            this.lane = lane;
            rx = new RecordReceiver.LaneRx(expectTp, expectLane);
        }
    }

    static final class OutDir {
        final Lanes.Out lo;
        /** Indexed by lane number: lanes are numbered in opening order from 0. */
        final ArrayList<OutLane> lanes = new ArrayList<>(1);
        final AckEngine.Send snd = new AckEngine.Send();
        final Pacer.Slot pace = new Pacer.Slot();
        QualityMonitor.PipeQ q;
        QualityMonitor.PipeQ quality() {
            if (q == null) q = new QualityMonitor.PipeQ();
            return q;
        }
        /** When a lane's carrier last took bytes. */
        private long tookAt;
        long tookAt() { return tookAt; }
        void took(long now) { tookAt = now; }
        /** The directions awaiting credit that are bound to this pipe. */
        final CreditHold creditHold = new CreditHold();
        private long records;
        private boolean failed;
        /** Own lanes of this direction the peer refused. */
        private long lanesRefused;
        /** Bytes sent and not acknowledged when the pipe failed. */
        private long bytesLost;
        /** The lane each bound stream direction is bound to (see {@link Lanes}). */
        private java.util.HashMap<Stream, OutLane> boundTo;
        /** The bytes sent over all lanes. */
        long sent() {
            long n = 0;
            for (OutLane l : lanes) n += l.tx.pos();
            return n;
        }

        long bytesLost() { return bytesLost; }

        /** The pipe failed: what was sent and not acknowledged is lost. */
        void lost() { long s = sent(); bytesLost = s - Math.min(s, snd.cum()); }

        void laneRefused() {
            lanesRefused++;
        }

        long lanesRefused() {
            return lanesRefused;
        }

        /** An outbound direction with its confirmed lane 0 on the carrier. */
        long queuedBytes() {
            long total = 0;
            for (var lane : lanes) total = Time.add(total, lane.tx.queued());
            return total;
        }

        OutDir(CarrierInfo info) {
            lo = new Lanes.Out(info.lanes());
            add(new OutLane(0, info, true));
        }

        OutLane lane(long l) {
            return l >= 0 && l < lanes.size() ? lanes.get((int) l) : null;
        }

        void add(OutLane ol) {
            if (ol.lane != lanes.size()) throw new IllegalStateException("lane " + ol.lane + " out of order");
            lanes.add(ol);
        }

        long records() {
            return records;
        }

        /**
         * The directions the batch being assembled on {@link #assemblingLane} carries so far, each once; empty
         * outside assembly. Placement counts them as bound to that lane.
         */
        private java.util.Set<Stream> assembling;
        private OutLane assemblingLane;
        /** The directions of {@link #assembling} not bound yet, kept by every change of either. */
        private int assemblingUnbound;

        /** A batch on ol starts assembling; {@code touched} is what the batch already carries. */
        void beginAssembly(java.util.List<Stream> touched, OutLane ol) {
            if (assembling == null) assembling = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>(4));
            else assembling.clear();
            assemblingUnbound = 0;
            assemblingLane = ol;
            for (Stream stream : touched) assembled(stream);
        }

        /** The batch being assembled carries st. */
        void assembled(Stream st) {
            if (assemblingLane != null && assembling.add(st) && boundLane(st) == null) assemblingUnbound++;
        }

        void endAssembly() {
            if (assembling != null) assembling.clear();
            assemblingUnbound = 0;
            assemblingLane = null;
        }

        /** The lane of the batch being assembled when it carries st; null otherwise. */
        OutLane assemblingLaneOf(Stream st) {
            return assemblingLane != null && assembling.contains(st) ? assemblingLane : null;
        }

        /** The directions the batch being assembled for x carries that are not bound yet, each once. */
        int assembledUnbound(OutLane x) {
            if (assemblingLane != x) return 0;
            assert assemblingUnbound == recountUnbound() : assemblingUnbound + " != " + recountUnbound();
            return assemblingUnbound;
        }

        private int recountUnbound() {
            int n = 0;
            for (Stream st : assembling) if (boundLane(st) == null) n++;
            return n;
        }

        /** The lane st is bound to, or null. */
        OutLane boundLane(Stream st) {
            return boundTo == null ? null : boundTo.get(st);
        }

        /** Binds st to ol unless it is bound already; returns the lane it is bound to. */
        OutLane bind(Stream st, OutLane ol) {
            if (boundTo == null) boundTo = new java.util.HashMap<>();
            OutLane on = boundTo.putIfAbsent(st, ol);
            if (on == null && assemblingLane != null && assembling.contains(st)) assemblingUnbound--;
            return on == null ? ol : on;
        }

        /** Drops st's binding; returns the lane it was bound to, or null. */
        OutLane unbind(Stream st) {
            OutLane on = boundTo == null ? null : boundTo.remove(st);
            if (on != null && assemblingLane != null && assembling.contains(st)) assemblingUnbound++;
            return on;
        }

        /** Records went out on the pipe. */
        void recordsWritten(long n) {
            records += n;
        }

        boolean failed() {
            return failed;
        }

        /** Writes on the outbound direction failed: nothing more goes out on it. */
        void fail() {
            failed = true;
            for (var lane : lanes) {
                lane.tx.discardParked();
                lane.bound = OutLane.EMPTY;
            }
            if (assemblingLane != null) assemblingUnbound = assembling.size();
            boundTo = null;
            cancelDeadlines();
        }

        void cancelDeadlines() {
            lo.cancel();
            pace.cancel();
        }
    }

    static final class OutLane {
        final long lane;
        private long nativeChannelId = Long.MIN_VALUE;

        long replaceNativeChannel(long id) {
            long previous = nativeChannelId;
            nativeChannelId = id;
            return previous;
        }
        final Shaping.Delay shapeDelay = new Shaping.Delay();
        final Transmitter.LaneTx tx = new Transmitter.LaneTx();
        final AckEngine.LaneAck ack = new AckEngine.LaneAck();
        final Lanes.LaneState st;
        private PipeTable.Writer writer;

        void writer(PipeTable.Writer writer) {
            if (this.writer != null) this.writer.invalidate();
            this.writer = writer;
        }

        void requestWrite() {
            if (writer != null) writer.changed();
        }

        boolean hasWriter() { return writer != null && writer.current(); }
        void grantRecord() { if (hasWriter()) writer.record(); }
        void grantChannel() { if (hasWriter()) writer.channel(); }
        /** Unacknowledged bytes in send order: (pos, end, so) triples. */
        final LongTriples segs = new LongTriples();
        /** End positions of records with activity frames. */
        final LongList activity = new LongList();
        /** The stream directions bound to this lane (see {@link Lanes}). */
        // Shared read-only sentinel. Lanes.bind creates the lane's own map before writing.
        static final java.util.IdentityHashMap<Stream, Lanes.Bound> EMPTY = new java.util.IdentityHashMap<>(0);
        java.util.IdentityHashMap<Stream, Lanes.Bound> bound = EMPTY;

        /** Lane positions sent and not acknowledged. */
        long unacked() {
            return tx.pos() - ack.acked();
        }
        /** Multipath retention log, in sending order. */
        final FrameHistory log = new FrameHistory();
        // The earliest copy of an outstanding epoch answer suffices for cumulative lane ACKs.
        private long epochAnswer;
        private long epochAnswerPosition;
        private final LongList pingEnds = new LongList();
        private long pingTailEnd;
        private long pingTailCount;

        void rememberEpochAnswer(long epoch, long pos) {
            if (epochAnswer == epoch) return;
            epochAnswer = epoch;
            epochAnswerPosition = pos;
        }

        boolean acknowledgedEpochAnswer(long epoch, long pos) {
            return epochAnswer == epoch && pos >= epochAnswerPosition;
        }

        void rememberPing(long end) {
            if (pingEnds.size() < log.capacity() && pingTailCount == 0) {
                pingEnds.add(end);
            } else {
                // Keep a count past the exact sampling window. A covering ACK releases all of it.
                pingTailEnd = end;
                pingTailCount++;
            }
        }

        int historySize() {
            return Math.max(pingEnds.size(), Math.max(segs.size(), activity.size()));
        }

        long drainAcknowledgedPings() {
            int count = 0;
            while (count < pingEnds.size() && ack.acked() >= pingEnds.get(count)) count++;
            pingEnds.removeFirst(count);
            if (pingTailCount == 0 || ack.acked() < pingTailEnd) return count;
            long answered = count + pingTailCount;
            pingTailCount = 0;
            return answered;
        }

        void retire() {
            writer(null);
            tx.discardParked();
            segs.release();
            activity.release();
            pingEnds.release();
            pingTailCount = 0;
            log.retire();
        }

        OutLane(long lane, CarrierInfo info, boolean confirmed) {
            this.lane = lane;
            st = new Lanes.LaneState(info, confirmed);
        }
    }

    /**
     * backlog: the pipe's bytes unacknowledged ahead of it when sent, which a queue-proven range waited behind. The
     * batch spans [end - lead, end + rest) in send order, all sent at sent; the bytes after end elicit nothing. The
     * latest batch after it that elicits nothing (an acknowledgement alone) was sent at tailSent over
     * [tailStart, tailEnd); tailEnd 0 when there is none. limits are the delivery-window limits of the bytes the
     * sample acknowledges, kept when batches are absorbed into it; merged: it absorbed earlier batches, which begin
     * before end - lead.
     */
    record Sample(long end, long sent, long delivered, long deliveredAt, long firstSentAt, long epoch,
                  boolean bubble, long backlog, boolean probe,
                  long lead, long rest, long tailStart, long tailEnd, long tailSent, boolean streamData, long unsentAhead,
                  int limits, boolean merged) {
        Sample(long end, long sent, long delivered, long deliveredAt, long firstSentAt, long epoch,
               boolean bubble, long backlog, boolean probe) {
            this(end, sent, delivered, deliveredAt, firstSentAt, epoch, bubble, backlog, probe, 0, 0, 0, 0, 0, false, 0, 0, false);
        }

        /** Whether the newest byte of this entry belongs to the sampled write itself. */
        boolean containsTop(long top) {
            return top + Math.max(lead, 1) > end && top <= end + rest;
        }

        /** This sample followed by a batch over [start, end) sent at sent that elicits nothing. */
        Sample withTail(long start, long tailEnd, long sent) {
            return new Sample(end, this.sent, delivered, deliveredAt, firstSentAt, epoch, bubble, backlog, probe,
                    lead, rest, start, tailEnd, sent, streamData, unsentAhead, limits, merged);
        }

        /** This sample, which replaces an older one, with that one's limits kept. */
        Sample absorbing(Sample older) {
            return new Sample(end, sent, delivered, deliveredAt, firstSentAt, epoch, bubble, backlog, probe,
                    lead, rest, tailStart, tailEnd, tailSent, streamData, unsentAhead, limits | older.limits, true);
        }
    }

    /** Whether the pipe's carrier reports its own failure, as its first outbound lane says (CarrierInfo.ownFailure). */
    boolean ownFailure() {
        return out() != null && !out().lanes.isEmpty() && Seq.first(out().lanes).st.info().ownFailure();
    }
}
