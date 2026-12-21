package io.zmux;

/** Payload limits from one observation. Native carriage may allow only an empty packet. */
public record DatagramPath(int maxPayload, int pathPayload, int nativePayload, boolean nativeAvailable) {
    static DatagramPath session(io.zmux.internal.loop.SessionRuntime.SessionInfo info) {
        int overhead = info.datagramFlows() ? 1 : 0;
        return new DatagramPath(Math.max(0, info.datagramLimit() - overhead),
                Math.max(0, info.datagramPathLimit() - overhead), Math.max(0, info.datagramNativeLimit() - overhead),
                info.datagramNativeLimit() >= overhead);
    }

    static final DatagramPath NONE = new DatagramPath(0, 0, 0, false);
}
