package io.zmux.shaping;

import io.zmux.PipeId;

/** A notification from the session owner. Length and cost are bytes at the carrier boundary. */
public record Event(EventKind kind, PipeId pipe, long lane, long nowNanos, int length, long stream,
                    ShapingMeters meters, Unit unit, boolean data, boolean control, long requestId, int wireCost,
                    RuntimeReason reason, boolean hasStream, boolean peerUnidirectional, int requestOwner) {
    public Event(EventKind kind, PipeId pipe, long lane, long nowNanos, int length, long stream,
                 ShapingMeters meters, Unit unit, boolean data, boolean control, long requestId,
                 int wireCost, RuntimeReason reason) {
        this(kind, pipe, lane, nowNanos, length, stream, meters, unit, data, control, requestId,
                wireCost, reason, kind == EventKind.STREAM_OPEN || kind == EventKind.STREAM_END, false, 0);
    }

    /** The carrier unit that completed. */
    public enum Unit { RECORD, NATIVE_DATAGRAM }

}
