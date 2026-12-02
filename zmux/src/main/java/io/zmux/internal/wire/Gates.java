package io.zmux.internal.wire;


/**
 * Which frames a receiver accepts in a session:
 * features in use and unilateral announcements of the receiver.
 *
 * @param maxDatagram the receiver's max_datagram_frame_size; 0 = none
 * @param lanes lanes available toward the receiver
 * @param ackTime PIPE_ACK carries ACK Time: both peers sent zmux_ack_time and acknowledgement is in use
 */
public record Gates(long maxDatagram, boolean resetStreamAt, boolean goAway, boolean priority,
                    boolean multipath, boolean pipeAck, boolean lanes, boolean datagramAck, boolean pipeHold,
                    boolean ackTime, boolean peerQuality) {

    /** Returns normally when the decoded frame's feature is in use (RFC 9221 Section 3). */
    public void check(Frame f) throws WireException {
        boolean ok = switch (f.kind) {
            case RESET_STREAM_AT -> resetStreamAt;
            case DATAGRAM -> {
                if (maxDatagram == 0) {
                    throw new WireException(TransportError.PROTOCOL_VIOLATION, f.type, "DATAGRAM not advertised", "");
                }
                long size = 1L + f.dataLen + (f.hasLength ? VarInt.length(f.dataLen) : 0);
                if (Long.compareUnsigned(size, maxDatagram) > 0) {
                    throw new WireException(TransportError.PROTOCOL_VIOLATION, f.type, "DATAGRAM larger than advertised", "");
                }
                yield true;
            }
            case GOAWAY -> goAway;
            case DATAGRAM_ACK -> datagramAck;
            case PRIORITY_UPDATE -> priority;
            case PIPE_PING, PIPE_ABANDON, SESSION_EPOCH -> multipath;
            case PIPE_STATUS -> multipath && PipeStatus.valid(f.status, pipeHold);
            case PIPE_ACK -> multipath || pipeAck;
            case PIPE_QUALITY -> peerQuality;
            case PIPE_LANE -> lanes;
            default -> true;
        };
        if (!ok) throw WireException.frame(f.type, f.kind.wireName() + " not in use");
    }
}
