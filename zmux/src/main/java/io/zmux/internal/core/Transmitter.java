package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.RecordPlan;
import io.zmux.shaping.RuntimeReason;
import java.util.function.Predicate;

/**
 * Builds the batches of outbound lanes: the first record of the
 * bootstrap pipe, PIPE_LANE records, CONNECTION_CLOSE, coalesced control ahead of stream
 * data in priority order, the plan of each STREAM frame, pacing room and lane turns, and the
 * accounting of a produced batch. The path layer decides what a pipe carries; owned by the
 * session's loop.
 */
public final class Transmitter {
    /** What the transmitter asks of the session. */
    interface Port {
        long now();

        SessionState state();

        /** Both parameter blocks are exchanged: the local one written, the peer's processed. */
        boolean established();
        /** The peer's parameters were processed. */
        boolean peerKnown();

        boolean earlySending();
        boolean earlyWritesBlocked();
        void earlyStreamSent();

        boolean datagramAckDue();

        void writeDatagramAcks(RecordWriter writer);

        Features features();

        /** The session SRTT: the smoothed RTT over its pipes. */
        long srtt();

        /** Pipe acknowledgement, or null without it. */
        AckEngine ack();
        PeerQuality peerQuality();

        /** Pacing, or null without acknowledgement. */
        Pacer pacer();

        PathLayer path();

        /** CONNECTION_CLOSE was handed to an outbound lane. */
        void closeSent();

        /** Own bytes were proved on p's outbound attachment. */
        void earn(Pipe p, long n);
    }

    static final int MAX_STREAM_FRAME = 16384;
    static final int CHUNK_SENT = 0, CHUNK_SKIP = 1, CHUNK_FULL = 2;

    private final CoreConfig cfg;
    private final SessionStats stats;
    private final PipeTable pipes;
    private final Lanes lanes;
    private final StreamTable streams;
    private final StreamSend send;
    private final StreamRecv recv;
    private final StreamScheduler sched;
    private final ControlQueue ctl;
    private final ConnFlow conn;
    private final WindowTuner tuner;
    private final KeepAlive ka;
    private final Lifecycle life;
    private final Datagrams dg;
    private final Port port;
    private final RecordWriter writer = new RecordWriter();
    private final StreamScheduler.Iter schedIter = new StreamScheduler.Iter();
    private final ChunkPlan plan = new ChunkPlan();
    void datagramPathRetired(Pipe pipe) { dg.pathRetired(pipe); }

    CopyBudget copyBudget() { return dg.budget; }

    /** The peer's max_record_size once established. */
    private long peerMaxRecord = TransportParams.DEFAULT_MAX_RECORD_SIZE;

    Transmitter(CoreConfig cfg, SessionStats stats, PipeTable pipes, Lanes lanes, StreamTable streams, StreamSend send, StreamRecv recv,
                StreamScheduler sched, ControlQueue ctl, ConnFlow conn, WindowTuner tuner, KeepAlive ka, Lifecycle life,
                Datagrams dg, Port port) {
        this.cfg = cfg;
        this.recv = recv;
        this.stats = stats;
        this.pipes = pipes;
        this.lanes = lanes;
        this.streams = streams;
        this.send = send;
        this.sched = sched;
        this.ctl = ctl;
        this.conn = conn;
        this.tuner = tuner;
        this.ka = ka;
        this.life = life;
        this.dg = dg;
        this.port = port;
    }

    /** The peer's max_record_size, at most 65535. */
    int peerRecordLimit() {
        return (int) Math.min(peerMaxRecord, 65535);
    }

    /** The peer's max_record_size arrived. */
    void peerRecordLimit(long v) {
        peerMaxRecord = v;
    }

    private PathSession mp() {
        return (PathSession) port.path();
    }

    /** The largest Size of records on an outbound lane. */
    private int recMax(Pipe.OutLane ol) {
        int m = (int) Math.min(peerMaxRecord, 65535);
        if (!port.peerKnown() && !port.earlySending()) m = TransportParams.DEFAULT_MAX_RECORD_SIZE;
        return Math.min(m, carrierRecordCap(ol));
    }

    int recordRoom(Pipe pipe) {
        Pipe.OutLane lane = pipe.out().lane(0);
        return lane == null ? 0 : recMax(lane);
    }

    /** The record cap the lane's carrier sets (a TLS record, the carrier's own bound), 65535 when none. */
    private static int carrierRecordCap(Pipe.OutLane ol) {
        int m = ol.st.info().tls() ? RecordPlan.MAX_RECORD_LENGTH : 65535;
        int carrier = ol.st.info().maxRecord();
        if (carrier > 0) m = Math.min(m, carrier);
        return m;
    }

    /** The largest carrier record cap of the usable outbound lanes: a datagram beyond it fits on no pipe now; 0 when none. */
    int largestRecordCap() {
        int hi = 0;
        for (Pipe p : pipes.all()) {
            if (p.out() == null || p.out().failed()) continue;
            for (Pipe.OutLane ol : p.out().lanes) if (usable(p, ol)) hi = Math.max(hi, carrierRecordCap(ol));
        }
        return hi;
    }

    /**
     * Whether the outbound lane can carry new records: confirmed and not shut, on a pipe that is not retired,
     * handshaking, closing, draining or failed. Computed on each call from the live state (there are few lanes),
     * so no state change can leave a stale answer behind.
     */
    private static boolean usable(Pipe p, Pipe.OutLane ol) {
        if (p.out() == null || p.out().failed() || ol.st.shut() || !ol.st.confirmed()) return false;
        Attach a = p.mp();
        if (a == null) return true;
        int out = a.health.out();
        return FrameClass.DATA.maySend(p) && !a.health.retired() && !a.health.draining() && !a.handshaking()
                && out != Attach.OUT_FAILED && out != Attach.OUT_CLOSED && out != Attach.OUT_DRAINING;
    }

    // ---- interest ----

    /** Claims shared work on lane owners that can actually use the pending class of work. */
    void routeOutput(boolean nativeWork) {
        SessionState state = port.state();
        if (state == SessionState.CLOSED || port.earlyWritesBlocked()) return;
        // Shared stream work gets one owner. Control and native work have their own
        // destinations and can be granted independently during the same pass.
        if (port.established() && !sched.isEmpty() && (state != SessionState.CLOSING || life.closeWait())) {
            routeStreams();
        }
        for (Pipe pipe : pipes.all()) {
            if (pipe.out() == null || pipe.out().failed()) continue;
            for (Pipe.OutLane lane : pipe.out().lanes) {
                if (!lane.hasWriter() || lane.st.shut()) continue;
                if (lane.tx.hasParked()) {
                    if (!lane.tx.writing() && !lane.tx.notWritable() && parkedReady(pipe, lane)) lane.grantRecord();
                    continue;
                }
                if (lane.tx.closeSent) continue;
                if (nativeWork && lane.lane == 0) lane.grantChannel();
                if (lane.tx.writing() || lane.tx.notWritable()) continue;
                if (controlReady(pipe, lane, state)) lane.grantRecord();
            }
        }
    }

    private void routeStreams() {
        PathSession multipath = port.path() instanceof PathSession mp ? mp : null;
        if (multipath != null) multipath.beginRoute();
        var it = routeIter.reset(sched);
        for (Stream stream; (stream = it.next()) != null; ) {
            if (!canSendNow(stream)) {
                noteCreditBlock(stream);
                continue;
            }
            for (Pipe pipe : pipes.all()) {
                if (pipe.out() == null || pipe.out().failed() || Pacer.held(pipe)
                        || (port.ack() != null && port.ack().historyHeld(pipe))) continue;
                Pipe.OutLane lane = lanes.laneFor(pipe, stream);
                if (!lanes.writesOn(pipe, stream, lane)) continue;
                if (!lane.hasWriter() || !usable(pipe, lane) || lane.tx.closeSent || lane.tx.writing()
                        || lane.tx.notWritable() || lane.log.room() == 0) continue;
                if (multipath != null && !multipath.routeStream(pipe, lane, stream)) continue;
                if (Shaping.held(pipe, lane, port.now())) continue;
                lane.grantRecord();
                return;
            }
        }
    }

    private final StreamScheduler.Iter routeIter = new StreamScheduler.Iter();

    /** A lack of data credit can itself create control work. */
    private void noteCreditBlock(Stream stream) {
        holdCredit(stream);
        if (!stream.idSet) {
            int type = Stream.typeIndex(stream.bidi);
            if (!port.established() || port.state().compareTo(SessionState.CLOSING) >= 0) return;
            if (!streams.idAvailable(type)) {
                streams.markStreamsBlocked(type);
            } else if (port.features().preamble() && streams.preambleAllowed(stream, send)) {
                streams.allocId(stream);
                blockedOn(stream, false, true);
            }
            return;
        }
        var plan = planChunk(stream, this.plan);
        if (plan.avail > 0 || plan.preBlocked) {
            blockedOn(stream, plan.credit == 0, plan.connCredit == 0 || plan.preBlocked);
        }
    }

    private boolean controlReady(Pipe p, Pipe.OutLane lane, SessionState state) {
        if (p.id == 0 && lane.lane == 0 && !lane.tx.tpSent) {
            return life.closePending() || pipes.shaping() == null || !Shaping.delaying(p, port.now());
        }
        if (life.closePending() && !life.waitingLanes()) return lane.lane == 0;
        if (lane.st.laneFirst()) {
            return FrameClass.CONTROL.maySend(p) && state.compareTo(SessionState.CLOSING) < 0
                    && (pipes.shaping() == null || !Shaping.delaying(p, port.now()));
        }
        if (!lane.st.confirmed() || (state == SessionState.CLOSING && !life.closeWait())) return false;
        if (!port.established()) return port.earlySending() ? dataPendingOn(null, null) : ka.wants();
        AckEngine ack = port.ack();
        if (ack != null && ack.historyHeld(p)) {
            if (lane.lane != 0) return false;
            return (p.mp() == null ? ack.due(port.now()) : mp().wantsPipeControl(p, lane))
                    || (FrameClass.CONTROL.maySend(p) && ack.canMarkActivity(lane) && ka.wants());
        }
        if (pipes.shaping() != null) {
            if (Shaping.delaying(p, port.now())) return false;
            if (pipes.shaping().wants(p, lane.lane)) return true;
        }
        return port.path().wantsControl(p, lane);
    }

    private boolean outputRemains(Pipe p, Pipe.OutLane lane) {
        if (!sched.isEmpty()) return true;
        if (lane.tx.hasParked()) return parkedReady(p, lane);
        if (ctl.pending() || dg.queued() || ka.wants() || life.closePending()) return true;
        Attach a = p.mp();
        return (a != null && (lane.lane == 0 ? !a.ret.copyQ().isEmpty() : !a.ret.selfCopyQ().isEmpty()))
                || (pipes.shaping() != null && pipes.shaping().wants(p, lane.lane))
                // Shared routing skips writers in flight. Control may have become ready while this write was pending.
                || controlReady(p, lane, port.state());
    }

    /**
     * What a write opportunity of p says to its rate estimate: one that ends while data waits for p (its budget spent,
     * a capped frame, the limiter holding the pipe) makes p the bottleneck; one that ends with nothing more for p,
     * empty or not, is an application-limited moment. For a delivery window the moment is the peer's while data for p
     * waits for its credit, and the application's otherwise.
     */
    private void rateMoment(Pipe p) {
        AckEngine.Send ps = p.out().snd;
        if (dataForPipe(p)) {
            ps.re().blocked();
            return;
        }
        ps.re().appLimited(ps.so());
        if (creditHolds(p)) ps.creditMoment(ps.so());
        else ps.appMoment(ps.so());
    }

    /**
     * Counts st while its unsent data awaits stream credit, or before it has an identifier the stream limit: called
     * where new data meets the limit and where a write passes st over.
     */
    void holdCredit(Stream st) {
        if (!st.idSet && ((!port.established() && !port.earlySending()) || streams.idAvailable(Stream.typeIndex(st.bidi)))) return;
        st.snd.holdCredit(port.path() instanceof PathSession ps ? ps.scheduler.creditHold(st) : pipes.creditHold);
    }

    /**
     * Whether the peer's credit holds back data that may go on p: stream credit of a stream bound to p (of any stream
     * that may go on any pipe), or connection credit.
     */
    private boolean creditHolds(Pipe p) {
        return pipes.creditHold.count() != 0 || p.out().creditHold.count() != 0 || conn.holdsUnsent();
    }

    /**
     * Whether the bytes of st on p prove p's share of the session's data: a single pipe's, unless the stream picks its
     * pipe itself, and on a multipath session only a direction bound to p by affinity. Judged once the chunk is placed:
     * placing it may bind the stream to the pipe.
     */
    private boolean unrestrictedStream(Pipe p, Stream st) {
        if (!(port.path() instanceof PathSession ps)) return true;
        CoreConfig.Policy policy = ps.scheduler.policyOf(st);
        if (pipes.all().size() == 1) return policy != CoreConfig.Policy.CUSTOM;
        if (p == null || p.mp() == null || !ps.peerAttached(p) || policy != CoreConfig.Policy.AFFINITY) return false;
        return ps.scheduler.boundPipe(st) == p;
    }

    /** All lanes share the pipe's send order and limiter, including when an idle lane polls. */
    private boolean dataForPipe(Pipe p) {
        if (sched.isEmpty()) return false;
        return p.mp() == null ? dataPendingOn(p, null) : mp().dataForPipe(p);
    }

    private final StreamScheduler.Iter interest = new StreamScheduler.Iter();

    boolean dataPendingOn(Pipe p, Pipe.OutLane ol) {
        return dataPendingOn(p, ol, null);
    }

    /** Sendable stream data on the requested lane (null for any), subject to the supplied path decision. */
    boolean dataPendingOn(Pipe p, Pipe.OutLane ol, PathScheduler.Decision d) {
        if (sched.isEmpty()) return false;
        StreamScheduler.Iter it = interest.reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) {
            if (!canSendNow(st) || (d != null && !mp().scheduler.onPipe(d, st))) continue;
            if (p == null || !p.out().lo.offered()) return true;
            if (lanes.writesOn(p, st, ol)) return true;
        }
        return false;
    }

    /**
     * Whether stream data or a FIN sent before and lost waits to go out again (multipath: reinjected
     * from a failed pipe). A close waits for it, and for the control queue (lost control frames are
     * queued there again), as for the acknowledgement of what was sent.
     */
    boolean reinjectPending() {
        for (Stream st : streams.live()) {
            if (!st.hasSend) continue;
            StreamSend.SendPart sp = st.snd;
            PathStreamState m = sp.mps();
            if (m == null || sp.state() == Stream.SEND_DATA_RECVD || sp.state() == Stream.SEND_RESET_RECVD) continue;
            if (m.ret.finResend() && !sp.reset() && sp.finSent()) return true;
            long end = sp.reset() ? Math.min(sp.queueEnd(), sp.resetRel()) : sp.queueEnd();
            if (m.ret.history.nextResend(sp.queueBase()) < end || m.ret.leaving() != null) return true;
        }
        return false;
    }

    /** Whether control frames are due. */
    boolean controlPending() { return controlPending(true); }

    boolean controlPending(boolean historyRoom) {
        if (historyRoom && ctl.pending()) return true;
        if (ka.wants()) return true;
        if (port.state().compareTo(SessionState.CLOSING) < 0 && port.datagramAckDue()) return true;
        AckEngine ack = port.ack();
        if (ack != null && port.path().acksInControl() && ack.due(port.now())) return true;
        return false;
    }

    /** Whether a queued datagram goes in, or is dropped by, the next record of lane 0 of p. */
    boolean datagramsPending(Pipe p, Pipe.OutLane ol) {
        // Datagrams are application data: a closing session sends none.
        return ol.lane == 0 && port.state().compareTo(SessionState.CLOSING) < 0 && dg.sendable(p, recMax(ol));
    }

    /** Writes the queued datagrams that p's records hold. */
    void writeDatagrams(RecordWriter w, Pipe p) {
        if (port.state().compareTo(SessionState.CLOSING) < 0) {
            if (sched.isEmpty()) dg.write(w, p);
            else dg.write(w, p, 7);
        }
    }

    /** Whether the stream could put a frame out now; the same plan as sendChunk, so interest never spins (W8). */
    boolean canSendNow(Stream st) {
        if (!st.idSet) {
            if (port.state().compareTo(SessionState.CLOSING) >= 0) return false; // never opened: nothing to send again
            int t = Stream.typeIndex(st.bidi);
            if ((!port.established() && !port.earlySending()) || !streams.idAvailable(t)) return false;
            long pre = port.features().preamble() ? st.preSize() : 0;
            return pre == 0 || conn.room() >= pre;
        }
        ChunkPlan pl = planChunk(st, plan);
        return pl.n > 0 || pl.fin || pl.open;
    }

    // ---- batches ----

    /** The lane's frames after the leading parameters: lane-first setup, CONNECTION_CLOSE, or regular content. */
    private void writeContent(RecordWriter w, Pipe p, Pipe.OutLane ol, long lane, SessionState state,
                              boolean established, Shaping.PipeShape ps, long now) {
        if (ol.st.laneFirst()) {
            if (state.compareTo(SessionState.CLOSING) < 0) lanes.writeFirst(w, p, ol);
            return;
        }
        if (lane > 0 && !ol.st.confirmed()) return; // nothing until confirmed
        if (life.closePending() && !ol.tx.closeSent && lane == 0) {
            w.neverHold(); // a planned delay never holds CONNECTION_CLOSE, nor the transport work ahead of it
            if (!life.waitingLanes()) {
                if (life.writeClose(w)) ol.tx.closeSent = true;
                return;
            }
        }
        // Nothing after CONNECTION_CLOSE; while it waits for coverage, acknowledgements, control and
        // reinjected data still go out (planChunk takes no new stream data once closing).
        if (ol.tx.closeSent || (state == SessionState.CLOSING && !life.closeWait())) return;
        if (!established) {
            if (port.earlySending()) writeData(w, null, null, null);
            else ka.write(w, now, port.srtt());
            return;
        }
        AckEngine ack = port.ack();
        if (ack != null && ack.historyHeld(p)) {
            // Once held, only lane zero advances. Its send-order tuples coalesce,
            // leaving an ACK path even if a thin lane filled the regular index.
            if (lane == 0) {
                if (p.mp() == null) ack.write(w, now, false);
                else {
                    w.retainFor(p, ol.log.room());
                    mp().pipeFrames(w, p);
                }
                if (FrameClass.CONTROL.maySend(p) && ack.canMarkActivity(ol)) ka.write(w, now, port.srtt());
            }
            return;
        }
        port.path().write(w, p, ol);
        if (ps != null) pipes.shaping().inject(w);
    }

    boolean poll(long pipeId, long lane, Batch b, int max, int recordWorkspace, long t, java.util.function.LongSupplier unsent) {
        Pipe p = pipes.get(pipeId);
        SessionState state = port.state();
        if (p == null || p.out() == null || p.out().failed() || state == SessionState.CLOSED || port.earlyWritesBlocked()) return false;
        Pipe.OutLane ol = p.out().lane(lane);
        if (ol == null || ol.st.shut() || ol.tx.writing() || ol.tx.notWritable()) return false;
        if (!b.beginEncoding(pipeId, lane)) return false;
        boolean pingContender = PathHealth.pingCanCompete(p, t);
        try {
            if (ol.tx.hasParked() && life.closePending() && !ol.tx.closeSent && !life.waitingLanes()) ol.tx.discardParked();
            if (ol.tx.hasParked()) {
                if (parkedReady(p, ol)) {
                    pipes.shaping().finishParkedWait(p, ol, t);
                    ol.tx.clearParkedWake();
                    var part = ol.tx.parked.removeFirst();
                    part.recheckCover(ol.st.info().framing(), p);
                    b.takePrepared(part);
                    dispatch(b, p, ol, b.preparedHandoff(), ol.tx.parkedObserver, t, unsent);
                    return true;
                }
            } else if (encode(b, max, recordWorkspace, t, unsent, p, ol, state)) return true;
        } catch (RuntimeException | Error failure) {
            b.discard();
            throw failure;
        } finally {
            writer.detach();
            if (pingContender && p.mp().health.needPing() && !PathHealth.pingCanCompete(p, t)) {
                mp().health.wakeOtherPingWaiters(p, t);
            }
        }
        b.discard();
        if (p.mp() != null) ol.log.trim(ol, ol.lane == 0 ? p.out().snd.historySize() : 0);
        return false;
    }

    private boolean encode(Batch b, int max, int recordWorkspace, long t, java.util.function.LongSupplier unsent,
                           Pipe p, Pipe.OutLane ol, SessionState state) {
        long pipeId = p.id;
        long lane = ol.lane;
        // The activation hold decides what the pipe may write (HoldState.mayWrite): Presenting writes the bootstrap
        // parameters and, once closing, the CONNECTION_CLOSE behind them; Activating and Failed write nothing. The
        // content a pipe may write follows the parameters in the same batch.
        HoldState hold = p.holdState();
        boolean paramsDue = pipeId == 0 && lane == 0 && !ol.tx.tpSent;
        boolean content = hold.mayWrite(HoldState.Kind.OTHER) || (life.closeNow() && hold.mayWrite(HoldState.Kind.CLOSE));
        if (!content && !(paramsDue && hold.mayWrite(HoldState.Kind.PARAMETERS))) return false;
        RecordWriter w = writer;
        max = b.fund(conn, max, recordWorkspace, pipes.shaping() != null);
        if (p.mp() != null && b.expanded()) ol.log.prepare(conn, b.codecEntries());
        w.init(b, ol.st.info().framing(), recMax(ol), max, p);
        w.chargeRecordWorkspace(recordWorkspace);
        AckEngine ack = port.ack();
        if (ack != null) w.trackDelivery();
        boolean established = port.established();
        long now = port.now();
        if (established && state.compareTo(SessionState.CLOSING) < 0 && FrameClass.maySend(p, FrameKind.PIPE_QUALITY, -1)) {
            // The first record of a new attachment (and the transport parameters of pipe 0) is excluded.
            boolean first = ol.tx.pos() == 0 || (p.mp() != null && p.mp().link.firstRecord());
            w.peerQuality(port.peerQuality(), now, first, pipes.shaping());
        }
        if (established && port.pacer() != null) {
            long room = port.pacer().turnRoom(p, now);
            w.limitData(room > 0 && !lanes.dataTurn(p, ol) ? 0 : room);
        }
        Shaping.PipeShape ps = null;
        if (b.canStage() && pipes.shaping() != null && (ps = pipes.shaping().of(p)) != null) {
            w.shape(ps);
            w.earlyStreams(port.earlySending());
        }
        if (pipeId == 0 && lane == 0 && !ol.tx.tpSent) {
            // A planned delay never holds CONNECTION_CLOSE, nor the parameters that lead it.
            if (life.closePending() && !ol.tx.closeSent) w.neverHold();
            writeParams(w, ol);
        }
        if (content) writeContent(w, p, ol, lane, state, established, ps, now);
        w.end();
        if (w.dataSpent() > 0) lanes.tookTurn(p, ol);
        if (b.canStage() && pipes.shaping() != null) {
            pipes.shaping().commit(w);
        }
        if (b.n() == 0) {
            if (ack != null && !ol.tx.notWritable()) rateMoment(p);
            return false;
        }
        if (w.dataSpent() != 0) ol.shapeDelay.reset();
        var observer = established && ol.st.confirmed() && ps != null && ps.wantsOutbound() ? ps : null;
        if (w.closed() && !w.laneOnly()) b.shutdownAfter();
        b.releaseStagedCharges();
        // The batch is the lane's from here, parked parts too: its directions bind now.
        bindCarried(w, p, ol);
        if (b.extraWrites() != 0) {
            ol.tx.parked = new java.util.ArrayDeque<>();
            ol.tx.parkedObserver = observer;
            ol.tx.parkedRetention = p.mp() == null ? null : mp().retention;
            b.partition(ol.tx.parked);
        }
        dispatch(b, p, ol, w.firstWrite(), observer, t, unsent);
        w.committed();
        return true;
    }

    private boolean parkedReady(Pipe p, Pipe.OutLane ol) {
        return life.closePending() || port.now() >= pipes.shaping().parkedDeadline(p, ol);
    }

    private void dispatch(Batch b, Pipe p, Pipe.OutLane ol, WriteHandoff sent, Shaping.PipeShape observer, long t,
                          java.util.function.LongSupplier unsent) {
        if (unsent != null) ol.tx.unsent = Math.max(-1, unsent.getAsLong());
        b.committed(ol, ol.st.info().framing(), observer, p);
        sent.dispatched(t);
        afterWrite(sent, b, p, ol);
        if (port.ack() != null) rateMoment(p);
        if (b.shutdown()) port.closeSent();
        ol.tx.active = b;
        ol.tx.inCall = b.bytes();
        if (!ol.tx.notWritable()) ol.tx.stallAt = t;
        if (outputRemains(p, ol)) pipes.wakeWriters();
    }

    private long maxBidiSent = -1, maxUniSent = -1;
    private long dataBlockedSent = -1, bidiBlockedSent = -1, uniBlockedSent = -1;

    /** Own bytes were proved on p's outbound attachment: no padding, injections or copies. 0-RTT bytes earn nothing. */
    void earn(Pipe p, long n) {
        if (n != 0 && !port.earlySending()) port.earn(p, n);
    }

    void settleEarlyData(boolean accepted) {
        if (!accepted) {
            var pipe = pipes.get(0);
            var outgoing = pipe.out();
            var tx = java.util.Objects.requireNonNull(outgoing.lane(0), "early data uses lane 0").tx;
            stats.sent(-tx.pos, -outgoing.records());
            outgoing.recordsWritten(-outgoing.records());
            tx.pos = 0;
            tx.elicitPos = 0;
            tx.tpSent = false;
        }
    }

    /** Accounts positions and statistics of a produced batch. */
    void afterBatch(RecordWriter w, Pipe p, Pipe.OutLane ol) {
        bindCarried(w, p, ol);
        afterWrite(w.firstWrite(), w.b(), p, ol);
    }

    /** Binds the directions whose STREAM frames the batch of w carries to ol, up to its end. */
    private static void bindCarried(RecordWriter w, Pipe p, Pipe.OutLane ol) {
        if (w.touched.isEmpty()) return;
        long end = ol.tx.pos;
        for (int i = 0; i < w.b().messageCount(); i++) end += Batch.positionBytes(w.b().recordSize(i));
        Lanes.bindBatch(p, ol, w.touched, end);
    }

    private void afterWrite(WriteHandoff w, Batch b, Pipe p, Pipe.OutLane ol) {
        long start = ol.tx.pos;
        ol.tx.pos += w.position();
        if (w.elicitEnd() != 0) ol.tx.elicitPos = start + w.elicitEnd();
        stats.sent(w.position(), w.records());
        p.out().recordsWritten(w.records());
        long now = port.now();
        if (w.pingRequests() != 0) ka.markPing(now);
        if (w.traffic()) p.traffic(now);
        AckEngine ack = port.ack();
        if (ack != null) {
            ol.log.activate(conn);
            if (ol.lane != 0) Seq.first(p.out().lanes).log.activate(conn);
            ack.onSent(p, ol, start, w, now);
        }
        if (p.mp() != null) mp().afterBatch(w, b, p, ol, start);
        if (ack != null) {
            var primary = Seq.first(p.out().lanes);
            primary.log.extend(conn, primary, p.out().snd.historySize());
            if (ol != primary) ol.log.extend(conn, ol, 0);
        }
        if (!port.features().acked() && w.nonPing()) ka.activity(now);
        if (ack != null) port.pacer().onSent(p, w.position(), w.paced(), now);
    }

    /** The carrier of an outbound lane shut its write side. */
    void outputShut(long pipeId, long lane) {
        Pipe p = pipes.get(pipeId);
        Pipe.OutLane ol = p == null || p.out() == null ? null : p.out().lane(lane);
        if (ol != null) ol.tx.shutDone = true;
    }

    /** A batch was written or failed: releases its references and the lane's writing state. */
    boolean written(Batch b, int confirmed, boolean ok, long t) {
        b.complete(this, pipes.shaping(), confirmed);
        boolean lost = !ok && b.owner() != null && b.owner().tx.reliableWritePending();
        b.release();
        Pipe p = pipes.get(b.pipe());
        if (p != null && p.out() != null) {
            Pipe.OutLane ol = p.out().lane(b.lane());
            if (ol != null && ol == b.owner()) {
                ol.tx.active = null;
                // Nothing follows CONNECTION_CLOSE on a lane and a lane has one batch in a write
                // at a time: once it was built, this write carried it.
                ol.tx.closeDone = ol.tx.closeSent && !ol.tx.hasParked() && ok;
                if (!ok) ol.tx.discardParked();
                else if (ol.tx.hasParked()) {
                    ol.tx.parkedSince = t;
                    ol.tx.parkedWake = !parkedReady(p, ol);
                }
                else ol.tx.parkedObserver = null;
                if (confirmed > 0) p.out().took(t);
                ol.tx.inCall = 0;
                if (ol.tx.notWritable()) ol.tx.stallAt = t;
                if (ok && p.mp() != null) mp().tryRecover(p);
                if (ok && outputRemains(p, ol)) pipes.wakeWriters();
            }
        }
        return lost;
    }

    /** Records the carrier's unsent count of a lane, -1 when it reports none. */
    void setUnsent(long pipeId, long lane, long unsent) {
        Pipe p = pipes.get(pipeId);
        if (p == null || p.out() == null) return;
        Pipe.OutLane ol = p.out().lane(lane);
        if (ol != null) ol.tx.unsent = unsent < 0 ? -1 : unsent;
        if (ol != null && unsent >= 0 && port.pacer() != null) port.pacer().backlogReported(p, port.now());
    }

    /** Records whether a carrier half accepts bytes now. */
    void setWriteReadiness(long pipeId, long lane, WriteReadiness readiness, long t) {
        Pipe p = pipes.get(pipeId);
        if (p == null || p.out() == null) return;
        Pipe.OutLane ol = p.out().lane(lane);
        if (ol == null || ol.tx.readiness == readiness) return;
        boolean writable = readiness == WriteReadiness.READY;
        if (!writable && ol.tx.notWritable()) {
            ol.tx.readiness = readiness;
            return;
        }
        Shaping.PipeShape shape = p.shape();
        if (shape != null) shape.writableChanged(ol, port.now());
        if (ol.tx.hasParked() && !ol.tx.writing()) {
            if (!writable) pipes.shaping().accountParkedWait(p, ol, t);
            ol.tx.parkedSince = t;
        }
        ol.tx.readiness = readiness;
        if (!writable && !ol.tx.writing()) ol.tx.stallAt = t;
        if (port.ack() != null) {
            RateEstimator e = p.out().snd.re();
            e.blockedNow(!writable);
            if (!writable && dataForPipe(p)) e.blocked();
        }
        if (!writable && lane == 0 && p.mp() != null && p.mp().health.needPing()) {
            mp().health.wakeOtherPingWaiters(p, t);
        }
        if (writable) {
            p.out().took(t);
            if (p.mp() != null) mp().tryRecover(p);
            pipes.wake(p);
        } else if (p.mp() != null && pipes.count() > 1 && !sched.isEmpty()) {
            pipes.wakeWriters();
        }
    }

    /**
     * The carrier already bears the parameters: they hold the first positions of the bootstrap pipe from now on,
     * before anything is written, as the peer may acknowledge them at once.
     */
    void bootstrapOffered(Pipe p, OfferReceipt offer) {
        Pipe.OutLane ol = java.util.Objects.requireNonNull(p.out().lane(0), "offered parameters use lane 0");
        ol.tx.tpSent = true;
        ol.tx.pos += offer.positions();
        ol.tx.elicitPos = ol.tx.pos;
        stats.sent(offer.positions(), offer.records());
        p.out().recordsWritten(offer.records());
        if (!ol.st.info().minRtt() && !cfg.test().enabled()) ka.requestFirst();
    }

    /** Writes the first record of the bootstrap pipe. */
    private void writeParams(RecordWriter w, Pipe.OutLane ol) {
        byte[] block = cfg.local().toBytes();
        // Held by a planned delay of the first record: they still lead the pipe once it ends.
        if (!w.bootstrapParameters(block)) return;
        ol.tx.tpSent = true;
        if (!ol.st.info().minRtt() && !cfg.test().enabled()) ka.requestFirst();
    }

    /** The single pipe's records: control ahead of data on lane 0, data only on the other lanes. */
    void writeSingle(RecordWriter w, Pipe p, Pipe.OutLane ol) {
        boolean lane0 = ol.lane == 0;
        if (lane0) writeControl(w, p);
        writeData(w, p, ol, null);
        if (lane0 && ctl.pendingAfterData()) writeControl(w, p);
    }

    // ---- control ----

    /** Writes the coalesced control state ahead of data. */
    void writeControl(RecordWriter w, Pipe p) {
        AckEngine ack = port.ack();
        PathLayer path = port.path();
        long now = port.now();
        if (ack != null && path.acksInControl()) ack.write(w, now, ctl.creditPending());
        ka.writeResponse(w);
        if (port.state().compareTo(SessionState.CLOSING) < 0) port.writeDatagramAcks(w);
        if (!w.historyRoom()) {
            ka.write(w, now, port.srtt());
            writeDatagrams(w, p);
            return;
        }
        if (ctl.maxData()) {
            tuner.connUpdate();
            long v = conn.maxDataValue();
            if (conn.maxDataWanted(v, ctl.maxDataForced())) {
                if (!w.trackedFrame(1 + VarInt.length(v), v <= conn.advertised(),
                        bb -> FrameEncoder.maxData(bb, v), FrameDesc.value(FrameDesc.Kind.MAX_DATA, 0, v))) return;
                ctl.forceMaxDataDone();
                path.maxDataSent(conn.peerBlocked() || conn.received() >= conn.advertised());
                conn.maxDataSent(v, w);
            }
            ctl.maxDataDone();
        }
        for (int t = 0; t < 2; t++) {
            if (ctl.maxStreams(t)) {
                long v = streams.remoteLimit(t);
                boolean bidi = t == 0;
                if (!w.trackedFrame(1 + VarInt.length(v), v == (bidi ? maxBidiSent : maxUniSent),
                        bb -> FrameEncoder.maxStreams(bb, bidi, v),
                        new FrameDesc(FrameDesc.Kind.MAX_STREAMS, bidi, false, 0, 0, 0, v))) return;
                if (bidi) maxBidiSent = v; else maxUniSent = v;
                ctl.maxStreamsDone(t);
            }
        }
        for (Stream st = ctl.first(); st != null; ) {
            Stream next = ControlQueue.next(st);
            if (!writeStreamCtl(w, st, path, now)) return;
            st = next;
        }
        if (ctl.dataBlocked() && conn.blockedAtLimit()) {
            long v = conn.sendMax();
            if (!w.trackedFrame(1 + VarInt.length(v), v == dataBlockedSent,
                    bb -> FrameEncoder.dataBlocked(bb, v), FrameDesc.value(FrameDesc.Kind.DATA_BLOCKED, 0, v))) return;
            dataBlockedSent = v;
        }
        ctl.dataBlockedDone();
        for (int t = 0; t < 2; t++) {
            if (ctl.streamsBlocked(t) && streams.streamsBlockedAtLimit(t)) {
                long v = streams.localLimit(t);
                boolean bidi = t == 0;
                if (!w.trackedFrame(1 + VarInt.length(v), v == (bidi ? bidiBlockedSent : uniBlockedSent),
                        bb -> FrameEncoder.streamsBlocked(bb, bidi, v),
                        new FrameDesc(FrameDesc.Kind.STREAMS_BLOCKED, bidi, false, 0, 0, 0, v))) return;
                if (bidi) bidiBlockedSent = v; else uniBlockedSent = v;
            }
            ctl.streamsBlockedDone(t);
        }
        if (ctl.goAway()) {
            if (!life.writeGoAway(w)) return;
            ctl.goAwayDone();
        }
        ka.write(w, now, port.srtt());
        writeDatagrams(w, p);
    }

    /** Writes the pending control frames of one stream; false when the batch is full. */
    private boolean writeStreamCtl(RecordWriter w, Stream st, PathLayer path, long now) {
        if (ControlQueue.held(st)) {
            // No identifier to name: the bits stay until allocation queues it again.
            ctl.settle(st);
            return true;
        }
        if (ControlQueue.has(st, ControlQueue.MAX_STREAM_DATA)) {
            if (!recv.writeMaxStreamData(w, st, path, now)) return false;
            ControlQueue.done(st, ControlQueue.MAX_STREAM_DATA);
        }
        if (ControlQueue.has(st, ControlQueue.STOP)) {
            if (!recv.writeStop(w, st)) return false;
            ControlQueue.done(st, ControlQueue.STOP);
        }
        if (ControlQueue.has(st, ControlQueue.RESET) && !send.writeReset(w, st, path.retainsSent())) return false;
        if (ControlQueue.has(st, ControlQueue.PRIORITY)) {
            if (!send.writePriority(w, st)) return false;
            ControlQueue.done(st, ControlQueue.PRIORITY);
        }
        if (ControlQueue.has(st, ControlQueue.BLOCKED) && !send.writeBlocked(w, st)) return false;
        ControlQueue.done(st, ControlQueue.BLOCKED);
        ctl.settle(st);
        return true;
    }

    // ---- stream data ----

    /** What a stream could send now, before record room. */
    static final class ChunkPlan {
        private long off;
        private long n;
        private long avail;
        private long credit;
        private long connCredit;
        private boolean fin;
        private boolean open;
        private boolean preBlocked;
        private boolean resend;
        /** The resent bytes are copies of a direction that leaves a slow pipe. */
        private boolean leaving;
    }

    /** The next frame of a stream that has an identifier. */
    private ChunkPlan planChunk(Stream st, ChunkPlan p) {
        StreamSend.SendPart sp = st.snd;
        p.n = 0;
        p.avail = 0;
        p.fin = p.open = p.preBlocked = p.resend = p.leaving = false;
        PathStreamState m = sp.mps();
        if (m != null && m.ret.lossPending() && planResend(st, p)) return p;
        if (m != null && m.ret.leaving() != null && planLeaving(st, p)) return p;
        // A closing session sends again what it sent before, never new data: the application's writes ended at the close.
        if (port.state().compareTo(SessionState.CLOSING) >= 0) return p;
        p.off = Math.max(sp.sent(), sp.queueBase());
        long end = sp.sendEnd();
        if (end > p.off) p.avail = end - p.off;
        p.credit = sp.maxData() - Math.min(sp.maxData(), p.off);
        p.connCredit = conn.room();
        p.n = Math.min(p.avail, Math.min(p.credit, p.connCredit));
        if (p.n > MAX_STREAM_FRAME) p.n = MAX_STREAM_FRAME;
        if (p.off >= sp.sent()) {
            p.n = Math.min(p.n, port.path().retainRoom());
            if (m != null) p.n = m.ret.history.allowed(p.off, p.n);
        }
        if (p.off == 0 && sp.preLen() > 0 && p.n < sp.preLen()) {
            p.n = 0;
            p.preBlocked = true;
            return p;
        }
        if (p.off + p.n == sp.queueEnd() && sp.finWritten() && !sp.finSent() && !sp.reset()) p.fin = true;
        if (p.off == 0 && dg.waitsFor(st)) {
            // The opening frame alone: the stream's queued datagrams follow it, ahead of the data written after them.
            p.n = Math.min(p.n, sp.preLen());
            p.fin = false;
        }
        p.open = p.n == 0 && !p.fin && !st.opened && (st.pinned || st.openWant);
        return p;
    }

    /** Plans a frame of reinjected stream data; false when nothing is left to resend. */
    private static boolean planResend(Stream st, ChunkPlan p) {
        StreamSend.SendPart sp = st.snd;
        PathStreamState m = sp.mps();
        p.resend = true;
        long lo = m.ret.history.nextResend(sp.queueBase());
        long end = sp.reset() ? Math.min(sp.queueEnd(), sp.resetRel()) : sp.queueEnd();
        if (lo < end) {
            // Only inspect the part of a continuous loss that fits in this frame.
            p.off = lo;
            p.n = m.ret.history.resendEnd(lo, Math.min(end, lo + MAX_STREAM_FRAME)) - lo;
            if (lo == 0 && sp.preLen() > p.n) p.n = Math.min(sp.preLen(), sp.queueEnd());
            p.fin = m.ret.finOwed(sp, p.off + p.n);
            return true;
        }
        if (m.ret.finResend() && !sp.reset() && sp.finSent()) {
            p.off = sp.queueEnd();
            p.fin = true;
            return true;
        }
        m.ret.finResendDone();
        p.resend = false;
        return false;
    }

    /** Plans a frame of the copies of a direction that leaves slow pipes; false when none is left. */
    private boolean planLeaving(Stream st, ChunkPlan p) {
        StreamSend.SendPart sp = st.snd;
        Retention.StreamSlot slot = sp.mps().ret;
        Retention.Leaving run = slot.leaving();
        long lo = sp.reset() ? run.end() : slot.history.nextUnacknowledged(run.at(), run.end());
        if (lo == run.end()) {
            mp().retention.endLeaving(st);
            return false;
        }
        p.off = lo;
        p.n = slot.history.unacknowledgedEnd(lo, Math.min(run.end(), lo + MAX_STREAM_FRAME)) - lo;
        if (lo == 0 && sp.preLen() > p.n) p.n = sp.preLen();
        p.fin = slot.finOwed(sp, p.off + p.n);
        p.resend = p.leaving = true;
        return true;
    }

    /** Writes stream data in priority order; with lanes, only the directions bound to ol. */
    void writeData(RecordWriter w, Pipe p, Pipe.OutLane ol, Stream reserved) {
        Pipe lp = p != null && p.out().lo.offered() ? p : null;
        if (lp == null) {
            writeScheduled(w, p, ol, null, reserved);
            return;
        }
        // Placement counts the directions this batch carries as bound to its lane while it is assembled.
        Pipe.OutDir out = lp.out();
        out.beginAssembly(w.touched, ol);
        try {
            writeScheduled(w, p, ol, lp, reserved);
        } finally {
            out.endAssembly();
        }
    }

    private void writeScheduled(RecordWriter w, Pipe p, Pipe.OutLane ol, Pipe lp, Stream reserved) {
        PathScheduler.Decision d = p != null && p.mp() != null ? mp().scheduler.decision() : null;
        while (!sched.isEmpty() && w.historyRoom() && w.roomWithoutPlan() > 0) {
            boolean progressed = false;
            StreamScheduler.Iter it = schedIter.reset(sched);
            for (Stream st = it.next(); st != null; st = it.next()) {
                if ((d != null || lp != null) && !canSendNow(st)) {
                    holdCredit(st);
                    continue;
                }
                if (d != null && st != reserved && !mp().scheduler.onPipe(d, st)) continue;
                if (st == reserved) reserved = null;
                if (lp != null) {
                    if (lanes.wantsDataLane(lp, st)) lanes.want(lp);
                    // Placed elsewhere; held back on lane 0 for a data lane; or, unbound with every data lane
                    // taken (this one included), waiting for the lane that can still come rather than share.
                    if (!lanes.writesOn(lp, st, ol)) continue;
                }
                int r = sendChunk(w, st, d);
                if (r == CHUNK_FULL) return;
                if (r == CHUNK_SENT) {
                    // Datagrams held for the opening frame go right behind it, on lane 0 where datagrams go.
                    if (p != null && ol.lane == 0 && dg.queued()) dg.write(w, p, st.urgency);
                    // It binds to ol once the batch goes out on it (bindCarried).
                    if (lp != null && (w.touched.isEmpty() || Seq.last(w.touched) != st)) {
                        w.touch(st);
                        lp.out().assembled(st);
                    }
                    progressed = true;
                    break;
                }
            }
            if (!progressed) return;
        }
    }

    /** Puts the next frame of st into the record; d is the multipath decision, or null. */
    private int sendChunk(RecordWriter w, Stream st, PathScheduler.Decision d) {
        StreamSend.SendPart sp = st.snd;
        if (!st.idSet) {
            if (!canSendNow(st)) {
                noteCreditBlock(st);
                return CHUNK_SKIP;
            }
            if (!streams.preambleAllowed(st, send)) return CHUNK_SKIP;
            streams.allocId(st);
        }
        ChunkPlan pl = planChunk(st, plan);
        if (pl.preBlocked) {
            if (pl.avail >= sp.preLen() || sp.finWritten()) blockedOn(st, pl.credit < sp.preLen(), pl.connCredit < sp.preLen());
            holdCredit(st);
            return CHUNK_SKIP;
        }
        if (pl.n == 0 && !pl.fin && !pl.open) {
            if (pl.avail > 0) blockedOn(st, pl.credit == 0, pl.connCredit == 0);
            if (!st.sendable() || (pl.credit == 0 && pl.avail > 0)) {
                sched.remove(st);
                holdCredit(st);
            }
            return CHUNK_SKIP;
        }
        if (w.dataRoom() == 0 && (pl.n > 0 || pl.fin)) return CHUNK_FULL;
        long off = pl.off, n = pl.n;
        boolean fin = pl.fin;
        boolean resend = pl.resend, leaving = pl.leaving;
        long turnRoom = d != null && !resend ? mp().scheduler.chunkRoom(st) : Long.MAX_VALUE;
        if (n > turnRoom) {
            // One scheduling decision per chunk; a round-robin turn takes at most what is left of its chunk.
            n = turnRoom;
            fin = false;
            if (off == 0 && sp.preLen() > n) n = sp.preLen();
        }
        int head = FrameEncoder.streamHeaderLength(st.id, off, (int) n, true);
        int room = w.streamRoom(head);
        if (room <= 0) return CHUNK_FULL;
        if (n > room) {
            if (off == 0 && sp.preLen() > 0 && room < sp.preLen()) {
                // The preamble goes whole: an open gate lets it through in debt.
                if (w.roomWithoutPlan() - head < sp.preLen()) return CHUNK_FULL;
                room = (int) sp.preLen();
            }
            n = room;
            fin = false;
        }
        boolean trackNew = !resend && n != 0 && port.path().retainsSent();
        if (trackNew) {
            long paid = sp.reserveHistory(off, n);
            if (paid < n) {
                if (paid == 0 || (off == 0 && paid < sp.preLen())) {
                    sp.finishHistory(sp.sent());
                    return CHUNK_SKIP;
                }
                n = paid;
                fin = false;
            }
        }
        long want = n;
        boolean wantFin = fin;
        SendQueue.Peek fragment = null;
        if (n > 0) {
            // The chunk plan only offers queued bytes, so off lies within the queue.
            fragment = java.util.Objects.requireNonNull(sp.q().peek(off, (int) n), "chunk outside the send queue");
            if (fragment.data().remaining() < n) {
                n = fragment.data().remaining();
                fin = false;
            }
        }
        if (!w.stream(st, off, fragment, fin, !resend)) {
            if (trackNew) sp.finishHistory(sp.sent());
            return CHUNK_FULL;
        }
        while (n < want) {
            SendQueue.Peek more = sp.q().peek(off + n, (int) (want - n));
            if (more == null || !more.data().hasRemaining()) break;
            boolean f2 = wantFin && n + more.data().remaining() == want;
            if (!w.stream(st, off + n, more, f2, !resend)) break;
            n += more.data().remaining();
            fin = f2;
        }
        if (trackNew) sp.finishHistory(Math.max(sp.sent(), off + n));
        if (port.earlySending()) port.earlyStreamSent();
        w.logFrame(trackNew ? FrameDesc.originalStream(st.id, off, n, fin)
                : leaving ? FrameDesc.prefixRepair(st.id, off, n, fin, null) : FrameDesc.stream(st.id, off, n, fin));
        st.payloadSent(off, n);
        w.spendData(n);
        if (resend) {
            PathStreamState m = sp.mps();
            if (off == 0 && d != null) m.openedOn(d.p()); // a reinjected copy of the opening frame
            if (leaving) {
                Pipe target = java.util.Objects.requireNonNull(d, "a leaving copy without a decision").p();
                mp().retention.leavingSent(target, st, off + n, n);
            } else {
                if (d != null) mp().resume.resent(d.p(), n);
                mp().retention.resent(st, off, n);
            }
            m.ret.resent(off, n, fin);
            if (!st.sendable()) sched.remove(st);
            return CHUNK_SENT;
        }
        if (d != null && !st.opened) sp.mp().openedOn(d.p());
        send.writing(st);
        if (dg.queued()) pipes.wakeWriters();
        if (d != null) mp().scheduler.chunkSent(d, w, st, off, n, fin);
        if (n > 0 && !unrestrictedStream(d == null ? null : d.p(), st)) w.constrainDelivery();
        PathLayer path = port.path();
        long grown = send.dataWritten(st, off + n, fin);
        Refill episode = sp.refill;
        if (grown > 0 && episode != null) {
            w.atDispatch(at -> {
                if (episode == sp.refill) episode.handed(grown);
            });
        }
        if (grown > 0) {
            conn.consumed(grown);
            path.retain(grown);
        }
        send.checkCapacity(st);
        // The chunk used the last of the peer's stream credit while data waits: the direction is
        // blocked now, whichever pipe the scheduler offers it next (a binding that moves offers none).
        if (sp.sent() >= sp.maxData() && sp.sendEnd() > sp.sent()) {
            blockedOn(st, true, conn.room() == 0);
            holdCredit(st);
        }
        if (path.retainsSent()) {
            sp.mp();
        } else if (!port.earlySending()) {
            send.release(st, sp.sent());
            if (fin) send.sendTerminal(st, Stream.SEND_DATA_RECVD);
        }
        sched.served(st, n);
        if (!st.sendable()) sched.remove(st);
        if (d != null) mp().scheduler.renewDecision(d);
        return CHUNK_SENT;
    }

    /** Queues STREAM_DATA_BLOCKED / DATA_BLOCKED once per limit. */
    private void blockedOn(Stream st, boolean stream, boolean connBlocked) {
        boolean streamStopped = stream && send.markBlocked(st);
        boolean connectionStopped = connBlocked && conn.markBlocked();
        if (streamStopped) ctl.stream(st, ControlQueue.BLOCKED);
        if (connectionStopped) ctl.wantDataBlocked();
        if ((streamStopped || connectionStopped) && port.path() instanceof PathSession paths) paths.retention.checkLeaving();
    }

    /** The writer's state of one outbound lane. */
    static final class LaneTx {
        private java.util.ArrayDeque<Batch> parked;
        private Shaping.PipeShape parkedObserver;
        private Retention parkedRetention;

        boolean hasParkedCover(Predicate<CoverIntent> selected) {
            if (parked != null) for (var part : parked) if (part.hasCover(selected)) return true;
            return false;
        }

        void withdrawParkedCover(Framing format, Predicate<CoverIntent> selected,
                                 RuntimeReason reason) {
            if (parked != null) for (var part : parked) part.withdrawCover(format, selected, reason);
        }

        private long parkedSince;
        private boolean parkedWake;

        boolean parkedWakePending() { return parkedWake; }
        void clearParkedWake() { parkedWake = false; }

        boolean hasParked() { return parked != null && !parked.isEmpty(); }
        long parkedSince() { return parkedSince; }
        long parkedReadyAt() { return parked.getFirst().readyAt(); }
        void discardParked() {
            if (parked != null) while (!parked.isEmpty()) {
                var part = parked.removeFirst();
                if (parkedRetention != null) part.preparedHandoff().descs.forEach(parkedRetention::lost);
                part.discard();
            }
            parkedRetention = null;
            parked = null;
            parkedObserver = null;
        }

        private long pos;
        /**
         * The lane position at the end of the last ack-eliciting record: what a close waits to see
         * acknowledged, since the peer acknowledges no record that elicits nothing (a PIPE_ACK alone).
         */
        private long elicitPos;
        private boolean tpSent;
        private boolean closeSent;
        /** The batch that carried CONNECTION_CLOSE was written ({@link Session#closeHandedOff}). */
        private boolean closeDone;
        /** The carrier's write side is shut (FIN, close_notify or a stream FIN handed to it). */
        private boolean shutDone;
        private Batch active;
        private WriteReadiness readiness = WriteReadiness.READY;
        private long stallAt;
        /** The bytes of the batch whose write call is in progress (part of Q_p). */
        private long inCall;
        /** The carrier's unsent count as the driver last queried it, -1 when it reports none. */
        private long unsent = -1;

        LaneTx() {
        }

        long inCall() {
            return inCall;
        }

        long unsent() {
            return unsent;
        }

        /** Q_p's part of this lane: the write call in progress plus the carrier's unsent bytes. */
        long queued() {
            return Time.add(inCall, Math.max(0, unsent));
        }

        long pos() {
            return pos;
        }

        long elicitPos() {
            return elicitPos;
        }

        boolean tpSent() {
            return tpSent;
        }

        boolean closeSent() {
            return closeSent;
        }

        boolean closeDone() {
            return closeDone;
        }

        boolean shutDone() {
            return shutDone;
        }

        boolean writing() {
            return active != null;
        }

        boolean reliableWritePending() {
            if (active != null && active.reliableWritePending()) return true;
            if (parked != null) for (Batch part : parked) if (part.reliableWritePending()) return true;
            return false;
        }

        boolean open() { return !writing() && !notWritable(); }

        boolean notWritable() {
            return readiness != WriteReadiness.READY;
        }

        boolean refused() {
            return readiness == WriteReadiness.REFUSED;
        }

        long stallAt() {
            return stallAt;
        }
    }
}
