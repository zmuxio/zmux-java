package io.zmux;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalDouble;

/** Quality observations for the receive direction of an attachment, on the session clock. */
public record PeerReceiveQuality(long generation, Optional<Timing> rtt, Optional<Timing> queueDelay,
                                 Optional<Delivery> delivery, Optional<LoadObservation> load,
                                 Optional<PhysicalLoss> physicalLoss) {
    /** The sender’s observation of what limited delivery. */
    public enum Load {
        UNKNOWN(0), APPLICATION_LIMITED(1), CREDIT_LIMITED(2), LOCALLY_LIMITED(3), BACKLOGGED(4);

        private final int wire;

        Load(int wire) { this.wire = wire; }

        /** The value carried by PIPE_QUALITY. */
        public int wire() { return wire; }

        /** An unrecognized value carries unknown load evidence. */
        public static Load fromWire(long wire) {
            return switch ((int) Math.min(wire, BACKLOGGED.wire() + 1)) {
                case 1 -> APPLICATION_LIMITED;
                case 2 -> CREDIT_LIMITED;
                case 3 -> LOCALLY_LIMITED;
                case 4 -> BACKLOGGED;
                default -> UNKNOWN;
            };
        }

        public Load weakest(Load other) { return wire() < other.wire() ? this : other; }
    }

    /** A locally measured RTT or relative queue delay. */
    public record Timing(Duration delay, QualityReference reference) {}
    /** The peer’s delivery observation and reconstructed sample time. */
    public record Delivery(long start, long bytes, double bytesPerSecond, QualityReference reference) {}
    /** The peer’s load classification and the observation that supplied it. */
    public record LoadObservation(Load evidence, QualityReference reference) {}

    /** One observation shared by the receive directions bound to the same physical carrier. */
    public record PhysicalLoss(PipeId carrierScope, long sequence, long start, long end, long sent, long lost, QualityReference reference) {
        public OptionalDouble rate() {
            return sent == 0 ? OptionalDouble.empty() : OptionalDouble.of((double) lost / sent);
        }
    }
}
