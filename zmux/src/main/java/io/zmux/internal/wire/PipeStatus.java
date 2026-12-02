package io.zmux.internal.wire;

/** Status values shared by PIPE_STATUS frames and the Join Hello pipe descriptor. */
public final class PipeStatus {
    private PipeStatus() {}

    public static final int AVAILABLE = 0;
    public static final int STANDBY = 1;
    public static final int HELD = 2;

    public static boolean valid(long status, boolean holdNegotiated) {
        return status == AVAILABLE || status == STANDBY || (status == HELD && holdNegotiated);
    }
}
