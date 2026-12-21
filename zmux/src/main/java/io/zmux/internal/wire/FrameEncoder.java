package io.zmux.internal.wire;


import java.nio.ByteBuffer;

/**
 * Frame encoders writing at the buffer's position, every field in its shortest
 * encoding (compact frames). The caller checks room.
 */
public final class FrameEncoder {
    private FrameEncoder() {}

    /** Length of a STREAM frame header; the OFF field is present only for a non-zero offset. */
    public static int streamHeaderLength(long id, long off, int n, boolean withLength) {
        int l = 1 + VarInt.length(id);
        if (off > 0) l += VarInt.length(off);
        if (withLength) l += VarInt.length(n);
        return l;
    }

    /** STREAM frame header; {@code n} bytes of data follow it. */
    public static void streamHeader(ByteBuffer b, long id, long off, int n, boolean fin, boolean withLength) {
        int t = (int) FrameType.STREAM;
        if (off > 0) t |= FrameType.STREAM_OFF;
        if (withLength) t |= FrameType.STREAM_LEN;
        if (fin) t |= FrameType.STREAM_FIN;
        b.put((byte) t);
        VarInt.put(b, id);
        if (off > 0) VarInt.put(b, off);
        if (withLength) VarInt.put(b, n);
    }

    public static void resetStream(ByteBuffer b, long id, long code, long finalSize) {
        b.put((byte) FrameType.RESET_STREAM);
        VarInt.put(b, id);
        VarInt.put(b, code);
        VarInt.put(b, finalSize);
    }

    public static void resetStreamAt(ByteBuffer b, long id, long code, long finalSize, long reliable) {
        b.put((byte) FrameType.RESET_STREAM_AT);
        varints(b, id, code, finalSize, reliable);
    }

    public static void stopSending(ByteBuffer b, long id, long code) {
        b.put((byte) FrameType.STOP_SENDING);
        VarInt.put(b, id);
        VarInt.put(b, code);
    }

    public static void maxData(ByteBuffer b, long v) {
        b.put((byte) FrameType.MAX_DATA);
        VarInt.put(b, v);
    }

    public static void maxStreamData(ByteBuffer b, long id, long v) {
        b.put((byte) FrameType.MAX_STREAM_DATA);
        VarInt.put(b, id);
        VarInt.put(b, v);
    }

    public static void maxStreams(ByteBuffer b, boolean bidi, long v) {
        b.put((byte) (bidi ? FrameType.MAX_STREAMS_BIDI : FrameType.MAX_STREAMS_UNI));
        VarInt.put(b, v);
    }

    public static void dataBlocked(ByteBuffer b, long v) {
        b.put((byte) FrameType.DATA_BLOCKED);
        VarInt.put(b, v);
    }

    public static void streamDataBlocked(ByteBuffer b, long id, long v) {
        b.put((byte) FrameType.STREAM_DATA_BLOCKED);
        VarInt.put(b, id);
        VarInt.put(b, v);
    }

    public static void streamsBlocked(ByteBuffer b, boolean bidi, long v) {
        b.put((byte) (bidi ? FrameType.STREAMS_BLOCKED_BIDI : FrameType.STREAMS_BLOCKED_UNI));
        VarInt.put(b, v);
    }

    /** CONNECTION_CLOSE; {@code frameType} is written only for type 0x1c. */
    public static void close(ByteBuffer b, boolean application, long code, long frameType, byte[] reason) {
        b.put((byte) (application ? FrameType.CLOSE_APPLICATION : FrameType.CLOSE_TRANSPORT));
        VarInt.put(b, code);
        if (!application) VarInt.put(b, frameType);
        VarInt.put(b, reason.length);
        b.put(reason);
    }

    public static int closeLength(boolean application, long code, long frameType, int reasonLength) {
        int l = 1 + VarInt.length(code) + VarInt.length(reasonLength) + reasonLength;
        return application ? l : l + VarInt.length(frameType);
    }

    /** DATAGRAM header for {@code n} bytes of data. */
    public static void datagramHeader(ByteBuffer b, int n, boolean withLength) {
        if (withLength) {
            b.put((byte) FrameType.DATAGRAM_LEN);
            VarInt.put(b, n);
        } else {
            b.put((byte) FrameType.DATAGRAM);
        }
    }

    public static void transportParameters(ByteBuffer b, byte[] block) {
        VarInt.put(b, FrameType.TRANSPORT_PARAMETERS);
        VarInt.put(b, block.length);
        b.put(block);
    }

    public static void ping(ByteBuffer b, boolean response, long seq) {
        VarInt.put(b, response ? FrameType.PING_RESPONSE : FrameType.PING_REQUEST);
        VarInt.put(b, seq);
    }

    public static void goAway(ByteBuffer b, long maxBidi, long maxUni, long code) {
        VarInt.put(b, FrameType.GOAWAY);
        VarInt.put(b, maxBidi);
        VarInt.put(b, maxUni);
        VarInt.put(b, code);
    }

    public static void priorityUpdate(ByteBuffer b, long id, long seq, int urgency, boolean incremental) {
        VarInt.put(b, FrameType.PRIORITY_UPDATE);
        VarInt.put(b, id);
        VarInt.put(b, seq);
        b.put(Preamble.priorityByte(urgency, incremental));
    }

    public static final int MAX_QUALITY_SIZE = 8192;

    /** Type and Batch Sequence; the count and entries of the delivery table follow, then those of the loss table. */
    public static void pipeQualityHeader(ByteBuffer b, long sequence) {
        VarInt.put(b, FrameType.PIPE_QUALITY);
        VarInt.put(b, sequence);
    }

    /** An entry of the delivery table. */
    public static void pipeQualityDelivery(ByteBuffer b, long pipe, long interval, long delay, long delivered, long load) {
        qualityEntry(b, pipe, interval, delay, delivered, load);
    }

    /** An entry of the loss table. */
    public static void pipeQualityLoss(ByteBuffer b, long pipe, long interval, long delay, long sent, long lost) {
        qualityEntry(b, pipe, interval, delay, sent, lost);
    }

    private static void qualityEntry(ByteBuffer b, long pipe, long interval, long delay, long first, long second) {
        VarInt.put(b, pipe);
        VarInt.put(b, interval);
        VarInt.put(b, delay);
        VarInt.put(b, first);
        VarInt.put(b, second);
    }

    /** PIPE_ACK type and entry count, without ACK Time (zmux_ack_time not in use); the entries follow. */
    public static void pipeAckHeader(ByteBuffer b, int count) {
        VarInt.put(b, FrameType.PIPE_ACK);
        VarInt.put(b, count);
    }

    /** PIPE_ACK type, ACK Time (the sender's clock in microseconds) and entry count; the entries follow. */
    public static void pipeAckHeader(ByteBuffer b, long ackTime, int count) {
        VarInt.put(b, FrameType.PIPE_ACK);
        VarInt.put(b, ackTime);
        VarInt.put(b, count);
    }

    /** The PIPE_ACK header length; ackTime &lt; 0: without ACK Time. */
    public static int pipeAckHeaderLength(long ackTime, int count) {
        return VarInt.length(FrameType.PIPE_ACK) + (ackTime >= 0 ? VarInt.length(ackTime) : 0) + VarInt.length(count);
    }

    public static void ackEntry(ByteBuffer b, long pipeId, long lane, long position, long delay) {
        varints(b, pipeId, lane, position, delay);
    }

    private static void varints(ByteBuffer b, long v0, long v1, long v2, long v3) {
        VarInt.put(b, v0);
        VarInt.put(b, v1);
        VarInt.put(b, v2);
        VarInt.put(b, v3);
    }

    public static int ackEntryLength(long pipeId, long lane, long position, long delay) {
        return VarInt.length(pipeId) + VarInt.length(lane) + VarInt.length(position) + VarInt.length(delay);
    }

    public static void pipeLane(ByteBuffer b, byte[] laneKey, long pipeId, long lane) {
        VarInt.put(b, FrameType.PIPE_LANE);
        b.put(laneKey);
        VarInt.put(b, pipeId);
        VarInt.put(b, lane);
    }

    public static void pipePing(ByteBuffer b) {
        VarInt.put(b, FrameType.PIPE_PING);
    }

    public static void pipeAbandon(ByteBuffer b, long pipeId, long code) {
        VarInt.put(b, FrameType.PIPE_ABANDON);
        VarInt.put(b, pipeId);
        VarInt.put(b, code);
    }

    /** A SESSION_EPOCH from its body, Phase through Locator, which the sender keeps. */
    public static void sessionEpoch(ByteBuffer b, byte[] body) {
        VarInt.put(b, FrameType.SESSION_EPOCH);
        b.put(body);
    }

    /** The body of a SESSION_EPOCH. */
    public static byte[] sessionEpochBody(int phase, long epoch, byte[] share, byte[] locator) {
        ByteBuffer b = ByteBuffer.allocate(1 + 8 + 8 + share.length + 1 + locator.length);
        b.put((byte) phase);
        VarInt.put(b, epoch);
        VarInt.put(b, share.length);
        b.put(share);
        b.put((byte) locator.length);
        b.put(locator);
        return java.util.Arrays.copyOf(b.array(), b.position());
    }

    public static void pipeStatus(ByteBuffer b, long pipeId, long seq, long status, long priority) {
        VarInt.put(b, FrameType.PIPE_STATUS);
        varints(b, pipeId, seq, status, priority);
    }

    public static void datagramAckHeader(ByteBuffer b, long pipe, int channel, long largest, long delay, int ranges, long first) {
        VarInt.put(b, FrameType.DATAGRAM_ACK);
        VarInt.put(b, pipe);
        b.put((byte) channel);
        varints(b, largest, delay, ranges, first);
    }

    /**
     * Re-encodes a decoded frame in its shortest form (tests and tools; the core
     * builds frames with the encoders above).
     */
    public static void encode(ByteBuffer b, Frame f) {
        switch (f.kind) {
            case PADDING -> {
                for (int k = 0; k < f.count; k++) b.put((byte) 0);
            }
            case STREAM -> {
                if (f.hasOffset && f.offset == 0) {
                    int t = (int) FrameType.STREAM | FrameType.STREAM_OFF | (f.hasLength ? FrameType.STREAM_LEN : 0)
                            | (f.fin ? FrameType.STREAM_FIN : 0);
                    b.put((byte) t);
                    VarInt.put(b, f.streamId);
                    b.put((byte) 0);
                    if (f.hasLength) VarInt.put(b, f.dataLen);
                } else {
                    streamHeader(b, f.streamId, f.offset, f.dataLen, f.fin, f.hasLength);
                }
                f.writeData(b);
            }
            case RESET_STREAM -> resetStream(b, f.streamId, f.code, f.finalSize);
            case RESET_STREAM_AT -> resetStreamAt(b, f.streamId, f.code, f.finalSize, f.reliableSize);
            case STOP_SENDING -> stopSending(b, f.streamId, f.code);
            case MAX_DATA -> maxData(b, f.value);
            case MAX_STREAM_DATA -> maxStreamData(b, f.streamId, f.value);
            case MAX_STREAMS -> maxStreams(b, f.bidi, f.value);
            case DATA_BLOCKED -> dataBlocked(b, f.value);
            case STREAM_DATA_BLOCKED -> streamDataBlocked(b, f.streamId, f.value);
            case STREAMS_BLOCKED -> streamsBlocked(b, f.bidi, f.value);
            case CONNECTION_CLOSE -> close(b, f.application, f.code, f.errorFrameType, f.dataBytes());
            case DATAGRAM -> {
                datagramHeader(b, f.dataLen, f.hasLength);
                f.writeData(b);
            }
            case DATAGRAM_ACK -> {
                datagramAckHeader(b, f.pipeId, f.datagramChannel, f.value, f.datagramAckDelay, f.count, f.firstDatagramRange);
                for (int pos = f.entriesPos; pos < f.entriesEnd; ) {
                    VarInt.put(b, f.varint(pos, f.entriesEnd));
                    pos += VarInt.lengthOf(f.get(pos));
                }
            }
            case TRANSPORT_PARAMETERS -> transportParameters(b, f.dataBytes());
            case PING -> ping(b, f.response, f.value);
            case GOAWAY -> goAway(b, f.maxBidi, f.maxUni, f.code);
            case PRIORITY_UPDATE -> priorityUpdate(b, f.streamId, f.seq, f.urgency, f.incremental);
            case PIPE_QUALITY -> {
                pipeQualityHeader(b, f.seq);
                for (int pos = f.entriesPos; pos < f.entriesEnd; ) {
                    VarInt.put(b, f.varint(pos, f.entriesEnd));
                    pos += VarInt.lengthOf(f.get(pos));
                }
            }
            case PIPE_ACK -> {
                if (f.hasAckTime) pipeAckHeader(b, f.ackTime, f.count);
                else pipeAckHeader(b, f.count);
                Frame.AckEntries it = f.entries(new Frame.AckEntries());
                while (it.next()) ackEntry(b, it.pipeId, it.lane, it.position, it.delay);
            }
            case PIPE_LANE -> pipeLane(b, io.zmux.internal.core.CarrierAdmission.laneKey(f), f.pipeId, f.lane);
            case PIPE_PING -> pipePing(b);
            case PIPE_ABANDON -> pipeAbandon(b, f.pipeId, f.code);
            case PIPE_STATUS -> pipeStatus(b, f.pipeId, f.seq, f.status, f.priority);
            case SESSION_EPOCH -> sessionEpoch(b, f.bodyBytes());
        }
    }
}
