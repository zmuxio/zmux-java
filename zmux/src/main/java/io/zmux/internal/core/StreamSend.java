package io.zmux.internal.core;

import io.zmux.internal.buffer.CarrierCharge;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.util.Bufs;

import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import java.util.ArrayList;

/**
 * The sending parts of a session's streams: application writes into the send buffer, the
 * water-filling share of the session's send buffer, FIN, resets and the peer's
 * STOP_SENDING and MAX_STREAM_DATA, send-capacity waiters, and the terminal states.
 * Effects on the session go through {@link Port}.
 */
public final class StreamSend {
    /** What the sending parts ask of the session. */
    interface Port {
        long now();

        /** The session's terminal error, or null. */
        SessionError error();

        /** Both parameter blocks are exchanged: the local one written, the peer's processed. */
        boolean established();
        /** The peer's parameters were processed. */
        boolean peerKnown();
        boolean earlySending();

        /** The peer's parameters once established. */
        TransportParams peer();

        Features features();

        /** The session's effective send buffer (the path layer's share). */
        long sendBuffer();

        /** Sent bytes the path layer retained are released. */
        void unretain(long n);

        /** Stream data or a control frame wants to be written. */
        void wantWrite();

        /** Counts st where its new data met the limit of its credit. */
        void holdCredit(Stream st);

        void memoryCommand(Runnable command);

        void endStreamCover(long id);
    }

    private final SessionStats stats;
    private final Outbox outbox;
    private final ConnFlow conn;
    private final StreamScheduler sched;
    private final ControlQueue ctl;
    private final StreamTable table;
    private final Port port;
    /** Streams with send-capacity waiters. */
    private ArrayList<Stream> capWaiters;
    private java.util.LinkedHashSet<Stream> roomObservers;
    /** Plain writers waiting for room; they take no ordered turn. */
    private java.util.LinkedHashSet<Stream> roomWriters;

    private void watchWriter(Stream st, boolean watch) {
        if (watch) {
            if (roomWriters == null) roomWriters = new java.util.LinkedHashSet<>();
            roomWriters.add(st);
        } else if (roomWriters != null) {
            roomWriters.remove(st);
            if (roomWriters.isEmpty()) roomWriters = null;
        }
    }

    public void watchRoom(Stream st, boolean watch) {
        if (watch) {
            if (roomObservers == null) roomObservers = new java.util.LinkedHashSet<>();
            roomObservers.add(st);
        } else if (roomObservers != null) {
            roomObservers.remove(st);
            if (roomObservers.isEmpty()) roomObservers = null;
        }
    }

    private void wakeRoom(SendPart alreadyWaking) {
        SendPart next = (SendPart) conn.readyDirection(port.sendBuffer(), alreadyWaking);
        if (next != null) {
            var flow = next.stream.packet();
            outbox.wake(flow != null && flow.waitingRoom() ? flow : next.wsig);
        }
        if (roomObservers != null) {
            for (Stream st : roomObservers) if (logicalRoom(st) > 0) outbox.wake(st.snd.wsig);
        }
        if (roomWriters != null) {
            for (var it = roomWriters.iterator(); it.hasNext(); ) {
                Stream st = it.next();
                // A writer stays registered until its write ends or is cancelled: woken
                // with room that another stream takes first, it must hear the next change.
                if (st.snd.wsig == null || !st.snd.wwait) {
                    it.remove();
                    continue;
                }
                if (logicalRoom(st) > 0) outbox.wake(st.snd.wsig);
            }
            if (roomWriters.isEmpty()) roomWriters = null;
        }
    }

    StreamSend(SessionStats stats, Outbox outbox, ConnFlow conn, StreamScheduler sched, ControlQueue ctl, StreamTable table,
               Port port) {
        this.stats = stats;
        this.outbox = outbox;
        this.conn = conn;
        this.sched = sched;
        this.ctl = ctl;
        this.table = table;
        this.port = port;
    }

    /** The bytes the part could transmit now: the smaller remaining credit minus what it holds unsent. */
    public long sendCapacity(Stream st) {
        StreamSend.SendPart sp = st.snd;
        if (!st.hasSend || st.snd.cancelled || sp.errState != null || sp.finWritten || sp.reset || sp.stopped || port.error() != null) return 0;
        long unsent = st.unsent();
        long credit = sp.maxData - Math.min(sp.maxData, sp.sent);
        if (!st.idSet && !port.established() && !port.earlySending()) {
            credit = 0;
        } else if (!st.idSet) {
            TransportParams peer = port.peer();
            long w = st.bidi ? peer.maxStreamDataBidiRemote : peer.maxStreamDataUni;
            long pre = port.features().preamble() ? st.preSize() : 0;
            credit = w - Math.min(w, pre);
        }
        long connCredit = conn.room();
        long c = Math.min(credit, connCredit);
        return c <= unsent ? 0 : c - unsent;
    }

    public boolean holdsUnsent(Stream st) {
        return st.unsent() > 0;
    }

    /** The error a write gets now, or null when it may proceed. */
    public CoreException writeError(Stream st) {
        StreamSend.SendPart sp = st.snd;
        if (!st.hasSend) return CoreException.of(CoreException.Reason.INVALID);
        if (sp.errState != null) return CoreException.stream(sp.errState);
        SessionError err = port.error();
        if (err != null) return CoreException.session(err);
        if (sp.finWritten) return CoreException.stream(StreamError.of(StreamError.Kind.CLOSED_LOCALLY, st.id));
        return null;
    }

    /**
     * Takes as much of p as the send buffer admits and returns the count; 0 means wait.
     * With fin, FIN follows p once all of it was taken.
     */
    public int write(Stream st, java.nio.ByteBuffer data, boolean fin) throws CoreException {
        return writeChunk(st, data, null, fin);
    }

    /** Queues data, taking an owned reference when the caller supplies a read buffer. */
    public int writeChunk(Stream st, java.nio.ByteBuffer data, ReadBuf buf, boolean fin) throws CoreException {
        CoreException e = writeError(st);
        if (e != null) throw e;
        StreamSend.SendPart sp = st.snd;
        int want = data.remaining();
        sp.shortage = null;
        long now = port.now();
        int n = want == 0 || (st.packet() != null && st.packet().staging()) ? 0
                : reservePrefix(st, want, 1, sp.q().tailRoom(), buf);
        if (n > 0) {
            if (st.unsent() == 0) sp.waitAt = now;
            if (sp.backing().sliceGranted()) {
                sp.q().writeRef(Bufs.slice(data, data.position(), n), buf, true, null);
                data.position(data.position() + n);
            } else {
                if (sp.backing().freshGranted()) sp.q().sealTail();
                sp.q().writeGranted(data, n);
            }
            stats.appWritten(n);
            sp.appWritten += n;
            if (sp.refill != null) sp.refill.accepted(n);
        }
        if (n > 0) settle(st, n, 0, true);
        if (n < want) {
            if (sendRoom(st) == 0) limited(st);
            else {
                sp.shortage = sp.backing().minimum(buf, 1, 0, 0);
                if (n == 0 && sp.backing().impossible(sp.shortage))
                    throw CoreException.of(CoreException.Reason.MEMORY_BUDGET);
            }
        }
        if (fin && n == want) {
            sp.finWritten = true;
            table.maybeDiscard(st);
        }
        if (n == want) {
            sp.wwait = false;
            sp.writeDone = now;
        }
        conn.refresh(st);
        wakeRoom(null);
        if (n > 0 || sp.finWritten) becomeSend(st);
        return n;
    }

    // ---- the send lane: bytes the application appends ahead of the core ----

    public SendBacking backing(Stream st) { return st.snd.backing(); }

    /** The turn binds a grant to this direction and input until settlement.
     * Only the loop reads the queue. Producers price against its published
     * class, so unrelated writes cannot both spend the last session room. */
    public int reservePrefix(Stream st, int max, int min, int tail, ReadBuf input) {
        return conn.reserve(st.snd, port.sendBuffer(), st.snd.backing(), max, min, tail, input);
    }

    /** Published ring data is accepted payload. Only the loop may make it schedulable. */
    public void settle(Stream st, int accepted, int refund, boolean direct) {
        var account = refund == 0 ? null : conn.receiveAccount();
        if (account != null) account.beginSettlement();
        try {
            conn.settle(st.snd, accepted, refund, direct ? st.unsent() : -1);
            if (refund > 0) st.snd.backing().refundBlocks();
        } finally {
            if (account != null) account.endSettlement(null);
        }
    }

    public void endAdmission(Stream st) {
        conn.refresh(st.snd, st.unsent(), st.snd.queueEnd(), false, 0, true);
    }

    public long leased(Stream st) { return conn.laneBytes(st.snd); }

    public long writable(Stream st, int tail) {
        return conn.quote(st.snd, port.sendBuffer(), st.snd.backing(), tail);
    }

    public long logicalRoom(Stream st) {
        return conn.quote(st.snd, port.sendBuffer(), null, 0);
    }

    /**
     * Appends leased bytes without copying; rb keeps them alive (the queue takes its own
     * reference). When the part can no longer take data the bytes are dropped (they leave
     * the lease all the same) and the part's error is thrown.
     */
    public void writeLeased(Stream st, java.nio.ByteBuffer data, ReadBuf rb, boolean paidView,
                            CarrierCharge.Slice charge) throws CoreException {
        StreamSend.SendPart sp = st.snd;
        int n = data.remaining();

        CoreException e = writeError(st);
        if (e != null || sp.cancelled) {
            if (paidView) sp.backing().releaseSlice();
            conn.drained(st, n);
            wakeRoom(null);
            if (e != null) throw e;
            return;
        }
        long now = port.now();
        if (n > 0) {
            if (st.unsent() == 0) sp.waitAt = now;
            sp.q().writeRef(data, rb, paidView, charge);
            stats.appWritten(n);
            sp.appWritten += n;
            if (sp.refill != null) sp.refill.accepted(n);
        }
        sp.writeDone = now;
        // A lease moving into the queue leaves this direction's occupancy unchanged.
        conn.drained(st, n);
        if (n > 0) becomeSend(st);
    }

    /** The FIFO already owns the backing and descriptor. Only logical room is incremental. */
    int reserveCapsule(PacketSend.Flow flow, int max, int min) {
        int n = conn.reserve(flow.st.snd, port.sendBuffer(), null, max, min, 0, null);
        if (n == 0) waitCapsule(flow, max, min);
        else flow.waitingRoom(false);
        return n;
    }

    void waitCapsule(PacketSend.Flow flow, int remaining, int min) {
        if (!flow.waitingRoom()) flow.st.snd.wwaitAt = port.now();
        flow.waitingRoom(true);
        conn.waitForRoom(flow.st.snd, remaining, min);
        if (logicalRoom(flow.st) >= min) outbox.wake(flow);
    }

    void cancelCapsuleWait(PacketSend.Flow flow) {
        if (!flow.waitingRoom()) return;
        flow.waitingRoom(false);
        conn.waitForRoom(flow.st.snd, 0, 1);
        wakeRoom(null);
    }

    /** The entry descriptor stays with the root through the final staged view. */
    void stageCapsule(Stream st, ReadBuf root, int offset, int n) {
        StreamSend.SendPart sp = st.snd;

        if (st.unsent() == 0) sp.waitAt = port.now();
        sp.q().writeRef(Bufs.slice(root.data(), offset, n), root, false, null);
        conn.settle(sp, n, 0, st.unsent());
        wakeRoom(null);
        stats.appWritten(n);
        sp.appWritten += n;
        conn.refresh(st);
        becomeSend(st);
    }

    private void becomeSend(Stream st) {
        if (st.snd.state == Stream.SEND_READY && st.idSet) st.snd.state = Stream.SEND_SEND;
        sched.ensure(st);
        port.holdCredit(st);
        port.wantWrite();
    }

    /**
     * The send buffer by water-filling: small directions come off first, every other may
     * hold max(64 KiB, (send_buffer - small bytes) / n); each may always hold 64 KiB.
     */
    public long sendRoom(Stream st) {
        if (st.packet() != null && st.packet().staging()) return 0;
        return logicalRoom(st);
    }

    /** The bound a requested send buffer takes: never below 16 KiB. */
    public static long bufferLimit(long n) { return Math.max(n, 16 << 10); }

    /** Bounds the part's unsent bytes. */
    public void setSendBuffer(Stream st, long n) {
        st.snd.limit(bufferLimit(n));
        changed(st);
    }

    /** Watches sending state without declaring an application write blocked on buffer space. */
    public void waitWriteState(Stream st, Waiter sig) { st.snd.wsig = sig; }

    public boolean resetAtInUse() { return port.peerKnown() && port.peer().has(TransportParams.RESET_AT); }

    /** Before a stream has an identifier its writer goes by the credit it will open with. */
    public void expectCredit(Stream st) {
        if (!st.idSet) st.snd.credit(table.openingCredit(st));
    }

    /** A queue-limited try supplies an observation but no pending length. */
    public void limited(Stream st) {
        var sp = st.snd;
        long now = port.now();
        if (sp.refill == null || (!sp.wwait && Time.sub(now, sp.writeDone) > Time.MILLISECOND))
            sp.refill = new Refill(now);
        sp.refill.limited(now);
    }

    /** Registers sig for write progress of st. */
    public void waitWrite(Stream st, Waiter sig, int remaining) {
        st.snd.wsig = sig;
        SendBacking.Need need = st.snd.shortage;
        st.snd.shortage = null;
        if (remaining > 0 && need != null && sendRoom(st) > 0) {
            st.snd.backingWait = true;
            st.snd.refill = null;
            expectCredit(st);
            st.snd.backing().waitForBacking(need,
                    () -> port.memoryCommand(() -> { if (st.snd.wsig == sig) changed(st); }));
            remaining = 0;
        } else if (remaining > 0) {
            limited(st);
        } else st.snd.refill = null;
        conn.expectRoom(st.snd, remaining);
        watchWriter(st, remaining > 0 && !st.snd.backingWait);
        StreamSend.SendPart sp = st.snd;
        if (remaining == 0) {
            sp.wwait = false;
            return;
        }
        if (!sp.wwait) {
            long now = port.now();
            if (!sp.wwaitSet || Time.sub(now, sp.writeDone) > Time.MILLISECOND) sp.wwaitAt = now;

            sp.wwait = true;
            sp.wwaitSet = true;
            conn.refresh(st);
        }
    }

    /** Removes only this operation's sending wake-up slot and waiting hint. */
    public void cancelWriteWait(Stream st, Waiter sig) {
        if (st.snd.wsig != sig) return;
        st.snd.wsig = null;
        if (!st.snd.wwait && !st.snd.backingWait) return;
        if (st.snd.backingWait) {
            st.snd.backingWait = false;
            st.snd.backing().cancelWait(null);
        }
        if (st.snd.outstanding() > 0) st.snd.refill = null;
        conn.expectRoom(st.snd, 0);
        watchWriter(st, false);

        boolean wasWaiting = st.snd.wwait;
        st.snd.wwait = false;
        conn.refresh(st);
        if (wasWaiting) wakeRoom(null);
    }

    /** Queues FIN after the buffered data. */
    public void finish(Stream st) throws CoreException {
        if (st.hasSend && st.snd.finWritten && st.snd.errState == null) return;
        CoreException e = writeError(st);
        if (e != null) throw e;
        st.snd.finWritten = true;
        table.maybeDiscard(st);
        changed(st);
        becomeSend(st);
    }

    /** Marks the data written so far as delivered even if the stream is reset later. */
    public void setReliableBoundary(Stream st) {
        protectWrittenPrefix(st, 0);
    }

    /** Protects the application bytes before a trailing uncommitted region. */
    public void protectWrittenPrefix(Stream st, long trailing) {
        SendPart part = st.snd;
        part.boundary = Math.max(part.boundary, Math.max(0, part.appWritten - trailing));
        part.hasBound = true;
    }

    /** Resets the sending part with code. */
    public void reset(Stream st, long code) {
        StreamSend.SendPart sp = st.snd;
        if (!st.hasSend || sp.reset || (sp.errState != null && sp.errState.kind() != StreamError.Kind.STOPPED)
                || sp.state == Stream.SEND_DATA_RECVD || sp.state == Stream.SEND_RESET_RECVD) {
            table.maybeDiscard(st);
            return;
        }
        if (sp.errState == null) sp.errState = new StreamError(StreamError.Kind.CLOSED_LOCALLY, st.id, code, 0, false);
        if (!st.idSet) {
            if (!sp.hasBound || sp.boundary == 0 || !port.established()) {
                cancelUnopened(st);
                return;
            }
            if (!table.preambleAllowed(st, this)) return;
            table.allocId(st);
        }
        startReset(st, code, false);
    }

    /** Resets the part with ZMUX_REJECTED. */
    void reject(Stream st) {
        st.snd.errState = StreamError.of(StreamError.Kind.REJECTED, st.id);
        startReset(st, TransportError.REJECTED, false);
    }

    /** Queues RESET_STREAM or RESET_STREAM_AT; stopReply: the reset answers STOP_SENDING. */
    private void startReset(Stream st, long code, boolean stopReply) {
        StreamSend.SendPart sp = st.snd;
        if (sp.reset) {
            if (stopReply && sp.resetRel > sp.sent) {

                conn.preamble(-sp.unsentPreamble());
                sp.resetRel = sp.sent;
                conn.refresh(st);
                sp.trimResends();
                if (sp.q != null) sp.q.keepReceipts(sp.resetRel);
                sp.resetSent = false;
                ctl.stream(st, ControlQueue.RESET);
            }
            return;
        }

        long preamble = sp.unsentPreamble();
        sp.reset = true;
        sp.resetCode = code;
        if (stopReply) {
            sp.resetRel = 0;
        } else if (sp.hasBound) {
            sp.resetRel = sp.preLen + sp.boundary;
            sp.resetAt = true;
        } else if (port.features().preamble() && st.local) {
            sp.resetRel = sp.preLen;
            sp.resetAt = true;
        }
        if (sp.resetAt && !port.peer().has(TransportParams.RESET_AT)) {
            sp.resetAt = false;
            sp.resetRel = 0;
        }
        sp.resetRel = Math.min(sp.resetRel, sp.queueEnd());
        conn.preamble(sp.unsentPreamble() - preamble);
        conn.refresh(st);
        sp.trimResends();
        if (sp.q != null) sp.q.keepReceipts(sp.resetRel);
        if (sp.resetRel == 0) sp.resetAt = false;
        if (st.idSet) port.endStreamCover(st.id);
        sp.finWritten = false;
        table.maybeDiscard(st);
        ctl.stream(st, ControlQueue.RESET);
        sched.ensure(st);
        changed(st);
        port.wantWrite();
    }

    /** Forgets a stream that never emitted a frame. */
    void cancelUnopened(Stream st) {
        if (st.snd.cancelled) return;
        st.snd.cancelled = true;
        // No peer can ever open the reverse half of an identifier that was not emitted.
        if (st.hasRecv) StreamRecv.neverOpened(st);
        table.wakeObservers(st);
        changed(st);
        ctl.remove(st);
        table.unopenedGone(st);

        st.snd.wwait = false;
        conn.preamble(-st.snd.unsentPreamble());
        st.snd.dropQueue();
        conn.refresh(st);
        sched.remove(st);
        table.unreserve(st);
    }

    /** A received STOP_SENDING. */
    void onStopSending(Stream st, long code) {
        StreamSend.SendPart sp = st.snd;
        if (sp.state == Stream.SEND_DATA_RECVD || sp.state == Stream.SEND_RESET_RECVD) return;
        if (!sp.stopped) {
            sp.stopped = true;
            sp.stopCode = code;
            if (sp.errState == null || (sp.errState.kind() == StreamError.Kind.CLOSED_LOCALLY && !sp.reset)) {
                sp.errState = new StreamError(StreamError.Kind.STOPPED, st.id, code, 0, true);
            }
        }
        startReset(st, sp.reset ? sp.resetCode : code, true);
        changed(st);
    }

    /** Applies MAX_STREAM_DATA; returns whether it raised the limit. */
    boolean onSendCredit(Stream st, long v) {
        if (v <= st.snd.maxData) return false;
        if (st.unsent() > 0 && Math.max(st.snd.sent, st.snd.queueBase()) >= st.snd.maxData) st.snd.creditAt = port.now();
        st.snd.raise(v);
        changed(st);
        sched.ensure(st);
        port.wantWrite();
        return true;
    }

    void settleEarlyData(Stream st, boolean accepted) {
        var sp = st.snd;
        if (accepted) {
            release(st, sp.sent);
            if (sp.finSent && !sp.reset) sendTerminal(st, Stream.SEND_DATA_RECVD);
            return;
        }

        st.payloadRewound(sp.sent);
        conn.sentPreamble(-Math.min(sp.sent, sp.preLen));
        sp.sent = 0;
        sp.maxData = 0;
        sp.credit(0);
        sp.dropCreditHold(); // it goes back to the scheduler
        if (sp.finSent) {
            sp.finSent = false;
            if (!sp.reset) sp.state = Stream.SEND_SEND;
        }
        table.reopenAfterEarlyData(st);
        if (sp.reset) ctl.stream(st, ControlQueue.RESET);
        conn.refresh(st);
        sched.ensure(st);
    }

    /** Releases the queue below upTo once nothing must be kept there, and wakes the writer. */
    void release(Stream st, long upTo) {
        StreamSend.SendPart sp = st.snd;

        if (sp.q != null) {
            sp.q.release(upTo);
            // A flushed opening can sit idle indefinitely before the
            // first application write. The preamble already records its end.
            if (upTo == sp.preLen && sp.q.end() == upTo) sp.q = null;
        }
        conn.refresh(st);
        changed(st);
    }

    /** Records a terminal sending state and releases buffers. */
    void sendTerminal(Stream st, int sendState) {
        StreamSend.SendPart sp = st.snd;
        sp.state = sendState;
        if (sp.mps != null) {
            var history = sp.mps.ret.history;
            port.unretain(sp.sent - history.acknowledged());
            conn.acknowledged(Math.min(sp.sent, sp.preLen) - history.acknowledged() + history.applicationAcked());
        }
        conn.preamble(-sp.unsentPreamble());

        sp.wwait = false;
        conn.waitForRoom(sp, 0, 1);
        sp.refill = null;
        sp.dropQueue();
        conn.refresh(st);
        sched.remove(st);
        changed(st);
        table.maybeDiscard(st);
    }

    // ---- send-capacity waiters ----

    /**
     * Registers sig until the part's capacity is at least min, or above 0 while it holds
     * nothing unsent, or the part can no longer send; true when that holds now.
     */
    public boolean waitSendCapacity(Stream st, long min, Waiter sig) {
        if (capReady(st, min)) return true;
        var waits = ext(st).capWaits;
        waits.removeIf(w -> w.sig() == sig);
        if (capWaiters == null) capWaiters = new ArrayList<>();
        if (waits.isEmpty()) capWaiters.add(st);
        waits.add(new Stream.CapacityWait(sig, Math.max(min, 1)));
        return false;
    }

    /** Withdraws sig's capacity wait; other waiters of the stream stay registered. */
    public void cancelCapacityWait(Stream st, Waiter sig) {
        if (st.snd.ext == null) return;
        var waits = st.snd.ext.capWaits;
        if (waits.removeIf(w -> w.sig() == sig) && waits.isEmpty()) capWaiters.remove(st);
    }

    private boolean capReady(Stream st, long min) {
        StreamSend.SendPart sp = st.snd;
        if (!st.hasSend || st.snd.cancelled || sp.errState != null || sp.finWritten || sp.reset || sp.stopped || port.error() != null
                || st.discarded) {
            return true;
        }
        long c = sendCapacity(st);
        return c >= Math.max(min, 1) || (c > 0 && st.unsent() == 0);
    }

    /** Wakes and removes the stream's satisfied waiters; true when none remain. */
    private boolean wakeSatisfied(Stream st) {
        var waits = st.snd.ext.capWaits;
        waits.removeIf(w -> {
            if (!capReady(st, w.min())) return false;
            outbox.wake(w.sig());
            return true;
        });
        return waits.isEmpty();
    }

    void checkCapacity(Stream st) {
        if (st.snd.ext != null && !st.snd.ext.capWaits.isEmpty() && wakeSatisfied(st)) capWaiters.remove(st);
    }

    /** Re-evaluates every capacity waiter (session credit or state changed). */
    void wakeCapacity() {
        if (capWaiters != null) capWaiters.removeIf(this::wakeSatisfied);
    }

    // ---- writing (the Transmitter frames, this component accounts) ----

    /** A STREAM frame of st is being written: it is opened and in SEND. */
    void writing(Stream st) {
        table.markOpened(st);
        if (st.snd.state == Stream.SEND_READY) st.snd.state = Stream.SEND_SEND;
    }

    /** Data of st up to end was written (fin: with FIN); returns the newly sent bytes beyond the old high mark. */
    long dataWritten(Stream st, long end, boolean fin) {
        StreamSend.SendPart sp = st.snd;
        long grown = 0;
        if (end > sp.sent) {

            grown = end - sp.sent;
            if (sp.sent < sp.preLen) conn.sentPreamble(Math.min(end, sp.preLen) - sp.sent);
            sp.sent = end;
            conn.refresh(st);
        }
        if (fin) {
            sp.finSent = true;
            sp.state = Stream.SEND_DATA_SENT;
        }
        wakeRoom(st.snd);
        wakeAll(outbox, st); // A waiting flush, also where the bytes are retained.
        PacketSend.Flow packets = st.packet();
        if (packets != null) packets.progress();
        return grown;
    }

    /**
     * Whether st's opening frame and its data up to target were sent, registering sig otherwise.
     * Once they were sent the flush is done, even if the stream failed since (a STOP_SENDING or a
     * reset after the data left): the next operation reports that. Before, a failed stream reports
     * its failure and a locally reset one is done. While the first flight is held they are queued
     * in it and leave with it: done.
     */
    public boolean flushDone(Stream st, long target, Waiter sig) throws CoreException {
        StreamSend.SendPart sp = st.snd;
        if (st.opened && sp.sent >= target) return true;
        if (sp.errState != null) throw CoreException.stream(sp.errState);
        if (sp.reset) return true;
        if (port.error() != null) throw CoreException.session(port.error());
        if (st.opened && sp.sent >= Math.min(target, sp.queueEnd())) return true;
        var waits = ext(st).flushWaits;
        if (!waits.contains(sig)) waits.add(sig);
        return false;
    }

    /** Withdraws sig's flush wait; the writer's slot and other flushes stay. */
    public void cancelFlushWait(Stream st, Waiter sig) {
        if (st.snd.ext != null) st.snd.ext.flushWaits.remove(sig);
    }

    /**
     * Wakes every waiter of st's sending part: its writer (the one slot, which only the writer
     * of the part sets) and the flushes waiting for its data to leave, which wait again if they
     * still have to.
     */
    static void wakeAll(Outbox outbox, Stream st) {
        outbox.wake(st.snd.wsig);
        Ext x = st.snd.ext;
        if (x == null || x.flushWaits.isEmpty()) return;
        for (Waiter w : x.flushWaits) outbox.wake(w);
        x.flushWaits.clear();
    }

    /** The one entry for a change of st's sending state: its waiters wake, and its capacity waiters are checked. */
    void changed(Stream st) {
        wakeRoom(st.snd);
        wakeAll(outbox, st);
        checkCapacity(st);
        PacketSend.Flow packets = st.packet();
        if (packets != null) packets.progress();
    }

    /** Marks st blocked at its current credit; false when already marked there. */
    boolean markBlocked(Stream st) {
        StreamSend.SendPart sp = st.snd;
        if (sp.blocked == sp.maxData + 1) return false;
        sp.blocked = sp.maxData + 1;
        return true;
    }

    /** Writes RESET_STREAM(_AT) once the data below the Reliable Size went out; false when the batch is full. */
    boolean writeReset(RecordWriter w, Stream st, boolean retainsSent) {
        StreamSend.SendPart sp = st.snd;
        if (sp.sent < sp.resetRel) return true;
        long id = st.id;
        long fin = sp.sent; // at least resetRel here
        long code = sp.resetCode, rel = sp.resetRel;
        boolean at = sp.resetAt;
        int n = 1 + io.zmux.internal.wire.VarInt.length(id) + io.zmux.internal.wire.VarInt.length(code)
                + io.zmux.internal.wire.VarInt.length(fin) + (at ? io.zmux.internal.wire.VarInt.length(rel) : 0);
        if (!w.trackedFrame(n, sp.resetSent, bb -> {
            if (at) io.zmux.internal.wire.FrameEncoder.resetStreamAt(bb, id, code, fin, rel);
            else io.zmux.internal.wire.FrameEncoder.resetStream(bb, id, code, fin);
        }, FrameDesc.id(FrameDesc.Kind.RESET, id))) return false;
        sp.resetSent = true;
        ControlQueue.done(st, ControlQueue.RESET);
        conn.consumed(fin - sp.sent);
        sp.sent = fin;
        w.wroteActivity();
        w.wroteTraffic();
        if (!retainsSent) sendTerminal(st, Stream.SEND_RESET_RECVD);
        return true;
    }

    /** Writes PRIORITY_UPDATE for st; false when the batch is full. */
    boolean writePriority(RecordWriter w, Stream st) {
        long id = st.id;
        Ext x = ext(st);
        long seq = x.reqSeq;
        int u = x.reqUrgency;
        boolean inc = x.reqIncremental;
        int n = 4 + io.zmux.internal.wire.VarInt.length(id) + io.zmux.internal.wire.VarInt.length(seq) + 1;
        if (!w.trackedFrame(n, x.reqSent == seq, bb -> io.zmux.internal.wire.FrameEncoder.priorityUpdate(bb, id, seq, u, inc),
                new FrameDesc(FrameDesc.Kind.PRIORITY, false, false, id, 0, 0, seq))) return false;
        x.reqSent = seq;
        return true;
    }

    /** Writes STREAM_DATA_BLOCKED while st is still blocked at the marked credit; false when the batch is full. */
    boolean writeBlocked(RecordWriter w, Stream st) {
        StreamSend.SendPart sp = st.snd;
        if (sp.blocked != sp.maxData + 1) return true;
        long id = st.id, v = sp.maxData;
        if (!w.trackedFrame(1 + io.zmux.internal.wire.VarInt.length(id) + io.zmux.internal.wire.VarInt.length(v),
                sp.blockedWritten == v + 1, bb -> io.zmux.internal.wire.FrameEncoder.streamDataBlocked(bb, id, v),
                FrameDesc.value(FrameDesc.Kind.STREAM_DATA_BLOCKED, id, v))) return false;
        sp.blockedWritten = v + 1;
        return true;
    }

    /** Raises st's send credit to v (initial parameters); true when it grew. */
    static boolean raiseCredit(Stream st, long v) {
        if (v <= st.snd.maxData) return false;
        st.snd.raise(v);
        return true;
    }

    /** Sets the error the sending part reports; with keep an earlier error stays. */
    static void error(Stream st, StreamError e, boolean keep) {
        if (!keep || st.snd.errState == null) st.snd.errState = e;
    }

    /** Puts the encoded preamble ahead of st's data. */
    static void prependPreamble(Stream st, byte[] b) {
        SendPart sp = st.snd;
        sp.q().prepend(b);
        sp.preLen = b.length;
    }

    /**
     * Copies at most limit bytes of unsent or unacknowledged stream data as STREAM frames without FIN
     *. New bytes count as sent here, against session credit and the retransmit
     * budget, as the acceptor counts them; since the batch counts in no position, all it carries goes again
     * as reinjected information and the receiver deduplicates. A new stream's ID is allocated here and not
     * cancelled afterwards.
     */
    FirstBatch firstBatch(int limit, java.util.function.Predicate<Stream> sendable, PathLayer path) {
        return firstBatch(limit, sendable, path, null);
    }

    FirstBatch firstBatch(int limit, java.util.function.Predicate<Stream> sendable, PathLayer path, Batch receipt) {
        var live = table.earlyBatchStreams();
        for (Stream st : live) {
            if (st.hasSend && !st.idSet && !st.snd.cancelled && st.snd.queueEnd() > 0 && sendable.test(st)) {
                try { table.pinId(st); } catch (CoreException full) { /* No credit: the stream stays out of the batch. */ }
            }
        }
        java.nio.ByteBuffer out = java.nio.ByteBuffer.allocate(limit);
        var firstStreams = new java.util.ArrayList<Long>();
        int fragments = Batch.MAX_CODEC_ENTRIES;
        for (Stream st : live) {
            if (fragments == 0) break;
            if (!st.hasSend || st.snd.reset || !st.idSet) continue;
            SendPart sp = st.snd;
            long off = sp.queueBase();
            long end = Math.min(sp.queueEnd(), sp.maxData);
            if (off < end && out.position() < limit) {
                // The limit is on the encoded frames; a length that the room leaves shorter has a header no longer.
                int space = limit - out.position();
                long want = Math.min(end - off, space);
                long old = off < sp.sent ? Math.min(sp.sent - off, want) : 0;
                want = Math.min(want, old + Math.min(conn.room(), path.retainRoom()));
                long whole = want;
                while (want > 0 && FrameEncoder.streamHeaderLength(st.id, off, (int) want, true) + want > space) {
                    want = Math.min(want - 1, space - FrameEncoder.streamHeaderLength(st.id, off, (int) want, true));
                }
                // The cut used the longer header; what is left may take a shorter one.
                while (want > 0 && want < whole && FrameEncoder.streamHeaderLength(st.id, off, (int) want + 1, true) + want + 1 <= space) want++;
                int have = 0, available = fragments;
                while (have < want && available-- > 0) {
                    SendQueue.Peek c = sp.q().peek(off + have, (int) want - have);
                    if (c == null || !c.data().hasRemaining()) break;
                    have += c.data().remaining();
                }
                if (have > 0 && (off > 0 || have >= sp.preLen) && path.retainsSent()) {
                    have = (int) sp.reserveHistory(off, have);
                    sp.finishHistory(Math.max(sp.sent, off + have));
                }
                // The frame at offset 0 carries the whole preamble.
                if (have > 0 && (off > 0 || have >= sp.preLen)) {
                    FrameEncoder.streamHeader(out, st.id, off, have, false, true);
                    for (int n = 0; n < have; ) {
                        // The loop above found these have bytes queued, and nothing runs between: the peek finds them again.
                        var c = java.util.Objects.requireNonNull(sp.q().peek(off + n, have - n), "the counted bytes are queued");
                        n += c.data().remaining();
                        out.put(c.data());
                        fragments--;
                        if (receipt != null) c.attachReceipt(receipt);
                    }
                    if (off == 0) firstStreams.add(st.id);
                    writing(st);
                    long grown = dataWritten(st, off + have, false);
                    conn.consumed(grown);
                    path.retain(grown);
                    checkCapacity(st);
                    path.batchCarried(st, off, have);
                }
            }
        }
        return out.position() == 0 ? null : new FirstBatch(java.util.Arrays.copyOf(out.array(), out.position()), java.util.List.copyOf(firstStreams));
    }

    record FirstBatch(byte[] frames, java.util.List<Long> firstStreams) {}

    static final class SendPart extends io.zmux.internal.memory.MemoryBudget.SendLedger.Direction {
        // Session loop only, including the final snapshot before publication.
        private long bytesSent;
        void countPayload(long delta) { bytesSent += delta; }
        long payloadSent() { return bytesSent; }

        private final Stream stream;

        SendPart(Stream stream) { this.stream = stream; }

        /** Where the direction is counted as awaiting credit, or null. */
        private CreditHold creditHold;
        /** Counted among the session's directions with unsent data. */
        private boolean unsentCounted;

        private boolean holdsUnsent() { return !cancelled && !stream.discarded && stream.unsent() != 0; }

        /**
         * Whether the peer's stream credit keeps unsent data back, or before the stream has an identifier the stream
         * limit, at which only a direction that met it is counted.
         */
        private boolean awaitsCredit() {
            if (!holdsUnsent()) return false;
            if (!stream.idSet) return true;
            long off = Math.max(sent, queueBase());
            return off >= maxData || (off == 0 && preLen > maxData);
        }

        boolean creditHeld() { return creditHold != null; }

        /** Counts the direction on {@code on}, and nowhere else, while it awaits credit. */
        void holdCredit(CreditHold on) {
            if (creditHold == on || !awaitsCredit()) return;
            dropCreditHold();
            creditHold = on;
            on.add(1);
        }

        private void dropCreditHold() {
            if (creditHold == null) return;
            creditHold.add(-1);
            creditHold = null;
        }

        private void raise(long credit) {
            maxData = credit;
            credit(credit);
            backing().credited();
            if (!awaitsCredit()) dropCreditHold();
        }

        /** Brings the counts up to date with the unsent bytes; returns the change of the directions with unsent data. */
        int syncUnsent() {
            if (!awaitsCredit()) dropCreditHold();
            boolean now = holdsUnsent();
            if (now == unsentCounted) return 0;
            unsentCounted = now;
            return now ? 1 : -1;
        }
        private boolean cancelled;
        private Waiter wsig;
        private Ext ext;
        private SendQueue q;
        private SendBacking initialBacking;
        private long sent;
        private long maxData;
        private long blocked, blockedWritten;
        private long preLen;
        private long boundary;
        private long resetCode;
        private long resetRel;
        private long stopCode;
        private StreamError errState;
        private long appWritten;
        private long waitAt;
        private long wwaitAt;
        private long writeDone;
        private long creditAt;
        private int state = Stream.SEND_READY;
        private boolean finWritten;
        private boolean finSent;
        private boolean hasBound;
        private boolean reset;
        private boolean resetAt;
        private boolean resetSent;
        private boolean stopped;
        private boolean backingWait;
        private SendBacking.Need shortage;
        Refill refill;
        int waitingBytes() { return wwait() && !reset && !cancelled ? outstanding() : 0; }
        private boolean wwait;
        private boolean wwaitSet;
        /** The path-side state; null outside multipath. */
        private PathStreamState mps;

        PathStreamState mp() {
            if (mps == null) mps = new PathStreamState(backing().newHistory(), stream);
            return mps;
        }

        long reserveHistory(long off, long length) {
            return mp().ret.history.reserve(off, length);
        }

        void finishHistory(long through) {
            mps.ret.history.finish(through);
        }

        /** The end of the data that may still be sent: the written end, cut at the Reliable Size once reset. */
        long sendEnd() {
            return reset ? Math.min(queueEnd(), resetRel) : queueEnd();
        }

        long unsentPreamble() {
            return Math.max(0, Math.min(preLen, sendEnd()) - Math.max(sent, queueBase()));
        }

        long queueEnd() { return q == null ? preLen : q.end(); }
        long queueBase() { return q == null ? preLen : q.base(); }

        void backing(SendBacking owner) { initialBacking = owner; }

        SendBacking backing() {
            return initialBacking != null ? initialBacking : q().backing();
        }

        /** The first append takes the direction's grant. Empty reads and stats need no queue. */
        SendQueue q() {
            if (q == null) q = new SendQueue(initialBacking, preLen);
            return q;
        }

        private void trimResends() {
            if (mps != null) mps.ret.history.resent(resetRel, sent);
        }

        void dropQueue() {
            refill = null;
            if (mps != null) mps.ret.history.close();
            if (q != null) q.drop();
        }
        long sent() {
            return sent;
        }
        long maxData() {
            return maxData;
        }
        long blocked() {
            return blocked;
        }
        long preLen() {
            return preLen;
        }
        long boundary() {
            return boundary;
        }
        long resetCode() {
            return resetCode;
        }
        long resetRel() {
            return resetRel;
        }
        long stopCode() {
            return stopCode;
        }
        StreamError errState() {
            return errState;
        }
        long appWritten() {
            return appWritten;
        }
        long waitAt() {
            return waitAt;
        }
        long wwaitAt() {
            return wwaitAt;
        }
        long writeDone() {
            return writeDone;
        }
        long creditAt() {
            return creditAt;
        }
        int state() {
            return state;
        }
        boolean finWritten() {
            return finWritten;
        }
        boolean finSent() {
            return finSent;
        }
        boolean hasBound() {
            return hasBound;
        }
        boolean reset() {
            return reset;
        }
        boolean resetAt() {
            return resetAt;
        }
        boolean resetSent() {
            return resetSent;
        }
        boolean stopped() {
            return stopped;
        }
        boolean wwait() {
            var flow = stream.packet();
            return wwait || (flow != null && flow.waitingRoom());
        }
        boolean wwaitSet() {
            return wwaitSet;
        }
        PathStreamState mps() {
            return mps;
        }

        boolean cancelled() {
            return cancelled;
        }

        Waiter wsig() {
            return wsig;
        }

        Ext ext() {
            return ext;
        }
    }
    /** st's priority requests and capacity waiters, created on first use. */
    private static Ext ext(Stream st) {
        if (st.snd.ext == null) st.snd.ext = new Ext();
        return st.snd.ext;
    }

    /** Requests a priority for the peer's sending part with PRIORITY_UPDATE. */
    static void requestPriority(Stream st, int urgency, boolean incremental) {
        Ext x = ext(st);
        x.reqPrio = true;
        x.reqUrgency = urgency;
        x.reqIncremental = incremental;
        x.reqSeq++;
    }

    /** The PRIORITY_UPDATE with seq was acknowledged. */
    static void priorityAcked(Stream st, long seq) {
        Ext x = st.snd.ext;
        if (x != null && x.reqSent == seq) x.reqAcked = seq;
    }

    static boolean currentPriority(Stream st, long seq) {
        return st.snd.ext != null && st.snd.ext.reqSeq == seq;
    }

    /** Whether the latest requested priority is not acknowledged yet. */
    static boolean priorityOwed(Stream st) {
        Ext x = st.snd.ext;
        return x != null && x.reqAcked < x.reqSeq;
    }

    /** The application's write waiter of st. */
    static void waiter(Stream st, Waiter w) {
        st.snd.wsig = w;
    }


    /** A stream's PRIORITY_UPDATE requests and capacity waiters; allocated on first use. */
    static final class Ext {
        private long reqSeq;
        private long reqSent;
        private long reqAcked;
        private boolean reqPrio;
        private int reqUrgency;
        private boolean reqIncremental;
        private final java.util.ArrayList<Stream.CapacityWait> capWaits = new java.util.ArrayList<>(0);
        /** Flushes waiting for the part's data to be sent. */
        private final java.util.ArrayList<Waiter> flushWaits = new java.util.ArrayList<>(0);

        Ext() {
        }

        long reqSeq() {
            return reqSeq;
        }

        long reqSent() {
            return reqSent;
        }

        long reqAcked() {
            return reqAcked;
        }

        boolean reqPrio() {
            return reqPrio;
        }

        int reqUrgency() {
            return reqUrgency;
        }

        boolean reqIncremental() {
            return reqIncremental;
        }

        java.util.ArrayList<Stream.CapacityWait> capWaits() {
            return capWaits;
        }
    }
}
