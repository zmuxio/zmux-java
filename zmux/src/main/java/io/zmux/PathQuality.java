package io.zmux;

import java.time.Duration;
import java.util.Optional;

/** Outbound protocol evidence from one attachment, in the session clock domain. */
public record PathQuality(long generation, Optional<Timing> currentRtt, Optional<Timing> baselineRtt,
                          Optional<Delivery> delivery) {
    /** A local protocol RTT with its original observation and validity. */
    public record Timing(long sampledAt, long validUntil, Duration rtt) {}

    /** Whether the sender observed a limit or lacks proof about the whole interval. */
    public enum DeliveryLoad { BACKLOGGED, LIMITED, UNKNOWN }

    /**
     * Bytes acknowledged over one delivery window: the increase of the pipe's cumulative acknowledgement point between
     * two acknowledgements at least one round trip and the peer's maximum ACK delay apart and at most 1 s, with its
     * load classification. start and end place the window on the local clock at the peer's receipt of the
     * acknowledged bytes; interval is its duration in nanoseconds, timed on the peer's clock when both
     * acknowledgements carried ACK Time, so end less interval need not be start. bytesPerSecond is bytes over
     * interval.
     */
    public record Delivery(long start, long end, long interval, long bytes, double bytesPerSecond, long validUntil,
                           DeliveryLoad load) {}
}
