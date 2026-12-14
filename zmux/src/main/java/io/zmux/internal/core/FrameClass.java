package io.zmux.internal.core;

import io.zmux.internal.wire.FrameKind;

/** Attachment hold admission (MULTIPATH Section 9.1 / S1a), shared by placement and encoding. */
enum FrameClass {
    DATA, CONTROL, HELD_ALLOWED;

    boolean maySend(Pipe pipe) {
        if (pipe == null || !pipe.held()) return true;
        if (this != HELD_ALLOWED) return false;
        Attach a = pipe.mp();
        return !a.handshaking() && !a.retired() && (a.out() == Attach.OUT_ACTIVE
                || a.out() == Attach.OUT_SUSPECT || a.out() == Attach.OUT_DRAINING);
    }

    static boolean maySend(Pipe pipe, FrameKind kind, long subject) {
        FrameClass category = switch (kind) {
            case STREAM, DATAGRAM -> DATA;
            case PIPE_PING, PADDING, CONNECTION_CLOSE -> HELD_ALLOWED;
            case PIPE_ACK -> pipe != null && pipe.mp() != null && pipe.mp().link.ackPair()
                    ? HELD_ALLOWED : CONTROL;
            case PIPE_ABANDON, PIPE_STATUS -> pipe != null && pipe.id == subject ? HELD_ALLOWED : CONTROL;
            default -> CONTROL;
        };
        if (!category.maySend(pipe)) return false;
        // After the abandon exchange, S1 only permits acknowledgements and closing.
        return pipe == null || pipe.mp() == null || pipe.mp().out() != Attach.OUT_DRAINING
                || !pipe.mp().health.abandonSent() || !pipe.mp().health.abandonRecv()
                || kind == FrameKind.PIPE_ACK || kind == FrameKind.CONNECTION_CLOSE;
    }
}
