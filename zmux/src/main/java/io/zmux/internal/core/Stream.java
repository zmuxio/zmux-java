package io.zmux.internal.core;

import io.zmux.internal.wire.Preamble;

/**
 * The core state of one stream, owned by the session's event loop. Handles of the
 * public layer refer to it; nothing here is thread-safe.
 */
public final class Stream {
    // Sending part states (RFC 9000 Section 3.1).
    static final int SEND_READY = 0, SEND_SEND = 1, SEND_DATA_SENT = 2, SEND_DATA_RECVD = 3, SEND_RESET_SENT = 4,
            SEND_RESET_RECVD = 5;
    // Receiving part states (RFC 9000 Section 3.2).
    static final int RECV_RECV = 0, RECV_SIZE_KNOWN = 1, RECV_DATA_RECVD = 2, RECV_DATA_READ = 3,
            RECV_RESET_RECVD = 4, RECV_RESET_READ = 5;

    final StreamSend.SendPart snd = new StreamSend.SendPart(this);
    /** The packet-stream sending state, from the first packet; written on the owner, read anywhere. */
    private volatile PacketSend.Flow packet;

    /** Whether the packet writer already owns this direction. Checked on the loop. */
    public boolean hasPacketFlow() { return packet != null; }

    PacketSend.Flow packet() { return packet; }

    void packet(PacketSend.Flow flow) { packet = flow; }
    private Counters datagramCounters;

    void read(long n) { rcv.readPayload(n); }

    Counters datagramCounters() {
        if (datagramCounters == null) datagramCounters = new Counters();
        return datagramCounters;
    }
    /** Final byte-stream statistics. Datagrams already in flight or queued can still change their counters. */
    private volatile io.zmux.StreamStats released;
    final StreamRecv.RecvPart rcv;

    /** The stream's place in the scheduler and in the control queue. */
    StreamScheduler.Node sch;
    ControlQueue.Entry cq;

    // Reserved by immediate producers until the mailbox transfers ownership to the send queue.
    private int pendingPackets;
    private long pendingPacketBytes;
    private volatile int nativeCount;
    private volatile long nativeBytes;

    void adjustPending(int entries, long bytes) {
        pendingPackets += entries;
        pendingPacketBytes += bytes;
    }
    int pendingPackets() { return pendingPackets; }
    long pendingPacketBytes() { return pendingPacketBytes; }
    int nativeCount() { return nativeCount; }
    long nativeBytes() { return nativeBytes; }
    void publishNative(int count, long bytes) {
        nativeBytes = bytes;
        nativeCount = count;
    }

    private volatile io.zmux.DatagramSendOptions datagramDefaults = io.zmux.DatagramSendOptions.INHERIT;

    private volatile boolean datagramsEnded;

    /** Immediate datagram admission runs off the loop and must not wait for a FIN or reset acknowledgement. */
    boolean datagramsEnded() { return datagramsEnded; }

    void endDatagrams() { datagramsEnded = true; }

    private volatile long receiveLifetime = Time.NEVER;

    public long datagramReceiveLifetime() { return receiveLifetime; }
    public void datagramReceiveLifetime(long nanos) { receiveLifetime = nanos; }

    public io.zmux.DatagramSendOptions datagramDefaults() { return datagramDefaults; }

    public void datagramDefaults(io.zmux.DatagramSendOptions options) {
        datagramDefaults = java.util.Objects.requireNonNull(options);
    }

    final boolean local;
    final boolean bidi;
    final boolean hasSend;
    final boolean hasRecv;

    /** Whether this endpoint can send on the stream. */
    public boolean hasSend() { return hasSend; }

    /** Whether this endpoint can receive on the stream. */
    public boolean hasRecv() { return hasRecv; }

    // Identity, release flags and priority. StreamTable is the sole writer.
    long id;
    volatile boolean idSet;
    boolean offered;
    boolean accepted;
    boolean stackReject;
    boolean discarded;
    /** Counted by the read drain as holding unread data. */
    boolean drainUnread;
    boolean pinned;
    /** Flush before establishment: the opening frame is owed once the stream may open. */
    boolean openWant;
    boolean opened;
    /** The scheduler's copy of the priority, on the loop; see {@link #held}. */
    int urgency = 3;
    boolean incremental = true;
    /** The held priority, urgency * 2 + incremental: any thread writes it, the loop applies it to the two fields above. */
    volatile int held = 3 << 1 | 1;
    /** The receive window last set (any thread writes it); null: never set. The cap is 0 when set automatic. */
    volatile StreamTable.HeldWindow heldWindow;
    StreamTable.PreambleSpec pre;
    long prioSeqApplied;
    boolean prioApplied;

    Stream(boolean bidi, boolean local) {
        this.bidi = bidi;
        this.local = local;
        this.hasSend = local || bidi;
        this.hasRecv = !local || bidi;
        rcv = new StreamRecv.RecvPart(hasRecv);
    }

    /** One registered send-capacity wait. */
    record CapacityWait(Waiter sig, long min) {}

    /** Only streams using the datagram API need these counters. */
    static final class Counters {
        private static final Counters EMPTY = new Counters();
        private long datagramsSent;
        private long datagramsReceived;
        private long datagramsDroppedRecv;
        private long datagramBytesSent;
        private long datagramBytesReceived;


        /** A datagram of payload bytes went to a carrier; a negative count takes a refused one back. */
        void datagramSent(int count, long payload) { datagramsSent += count; datagramBytesSent += payload; }

        void datagramQueued() { datagramsReceived++; }

        void datagramDropped() { datagramsDroppedRecv++; }

        void datagramReturned(long payload) { datagramBytesReceived += payload; }
    }

    /** STREAM frame data [off, off + n) was put into a record: its payload bytes, the preamble excluded. */
    void payloadSent(long off, long n) {
        long from = Math.max(off, snd.preLen());
        if (off + n > from) snd.countPayload(off + n - from);
    }

    void payloadRewound(long bytes) { snd.countPayload(-bytes); }

    /** The stream's statistics now; on its session's loop. */
    public io.zmux.StreamStats stats() {
        long sent = 0, acked = 0, sendBuffered = 0, retained = 0, written = 0;
        java.util.Optional<io.zmux.PipeId> pipe = java.util.Optional.empty();
        if (hasSend) {
            long pre = snd.preLen();
            written = snd.appWritten();
            PathStreamState m = snd.mps();
            acked = m != null ? m.ret.history.applicationAcked() : Math.max(0, snd.sent() - pre);
            sendBuffered = Math.max(0, snd.sendEnd() - Math.max(pre, Math.max(snd.sent(), snd.queueBase())));
            if (m != null && m.sched.bound() >= 0) pipe = java.util.Optional.of(io.zmux.PipeId.of(m.sched.bound()));
            if (m != null && snd.state() != SEND_RESET_RECVD && snd.state() != SEND_DATA_RECVD)
                retained = Math.max(0, snd.sent() - pre - acked);
            sent = snd.payloadSent();
        }
        long received = 0, recvBuffered = 0, window = 0;
        if (hasRecv) {
            StreamRecv.RecvPart r = rcv;
            long pre = r.preSize();
            received = Math.max(0, (r.stopped() ? r.highest() : r.receivedBytes()) - pre);
            recvBuffered = r.queuedBytes() + Math.max(0, r.pushOff() - r.readOff());
            window = r.window();
        }
        Counters counters = datagramCounters == null ? Counters.EMPTY : datagramCounters;
        return new io.zmux.StreamStats(written, sent, acked, received, rcv.payloadRead(), counters.datagramsSent,
                counters.datagramsReceived, counters.datagramsDroppedRecv, counters.datagramBytesSent,
                counters.datagramBytesReceived, sendBuffered, retained, recvBuffered, window, pipe);
    }

    /** The final statistics once the session released the stream, or null; any thread. */
    public io.zmux.StreamStats released() { return released; }

    void released(io.zmux.StreamStats s) { released = s; }

    void refreshDatagramStats() {
        var last = released;
        if (last == null) return;
        var c = datagramCounters;
        released = new io.zmux.StreamStats(last.bytesWritten(), last.bytesSent(), last.bytesAcknowledged(),
                last.bytesReceived(), last.bytesRead(), c.datagramsSent, c.datagramsReceived,
                c.datagramsDroppedRecv, c.datagramBytesSent, c.datagramBytesReceived,
                last.sendBuffered(), last.retained(), last.recvBuffered(), last.recvWindow(), last.pipe());
    }

    /** Encoded size of the local preamble (1: an empty one). */
    int preSize() {
        return pre == null ? 1 : pre.toPreamble(null).encodedSize();
    }

    /** The most a "small" stream direction holds. */
    static final long SMALL_HELD = io.zmux.internal.memory.MemoryBudget.SendLedger.SMALL;

    /** Bytes the part holds and has not sent yet. */
    long unsent() {
        long end = snd.sendEnd();
        long from = Math.max(snd.sent(), snd.queueBase());
        return end > from ? end - from : 0;
    }

    /** Demand estimates include only a real outstanding write, never a short tryWrite. */
    long demand() {
        return unsent() + snd.waitingBytes();
    }

    /** Whether the stream has anything for the data scheduler. */
    boolean sendable() {
        if (!hasSend || snd.cancelled() || discarded) return false;
        int st = snd.state();
        if (st == SEND_DATA_RECVD || st == SEND_RESET_RECVD || st == SEND_RESET_SENT) return false;
        if (unsent() > 0) return true;
        if (snd.mps() != null && (snd.mps().ret.history.resendBytes() != 0 || snd.mps().ret.finResend())) return true;
        if (snd.finWritten() && !snd.finSent() && !snd.reset()) return true;
        return ((pinned || openWant) && !opened) || (!idSet && (snd.finWritten() || snd.queueEnd() > snd.queueBase()));
    }

    public long id() { return id; }
    public boolean idSet() { return idSet; }
    public boolean local() { return local; }
    public boolean bidi() { return bidi; }
    /** The peer's preamble, or null. */
    public boolean bidirectional() { return bidi; }

    public Preamble peerPreamble() { return rcv.peerPre(); }

    static long streamId(long idx, boolean bidi, boolean responder) {
        long id = idx << 2;
        if (!bidi) id |= 2;
        if (responder) id |= 1;
        return id;
    }

    static boolean isBidiId(long id) {
        return (id & 2) == 0;
    }

    static int typeIndex(boolean bidi) {
        return bidi ? 0 : 1;
    }
}
