package io.zmux;

import io.zmux.control.QualityReference;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalDouble;

/**
 * Quality observations for the receive direction of an attachment, on the session clock. Delivery and physical loss are
 * measured over intervals of their own and expire independently.
 */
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

    /**
     * What the peer's carrier sent and lost, shared by the receive directions bound to the same physical carrier. It
     * counts everything sent on that carrier, other pipes and protocol overhead included, and stays until it expires or
     * a newer one replaces it. It needs no delivery observation: traffic too sparse for one still has its loss
     * reported. Only a peer whose carrier has native counters reports it.
     *
     * @param carrierScope the pipe the report named for its carrier
     * @param sequence the sequence number of that report
     * @param start the start of the counted interval, independent of the delivery interval
     * @param end the end of the counted interval
     * @param sent what the carrier sent within the interval, in its own unit
     * @param lost how much of it the carrier declared lost
     * @param reference the identity and validity of the observation
     */
    public record PhysicalLoss(PipeId carrierScope, long sequence, long start, long end, long sent, long lost, QualityReference reference) {
        /** Lost over sent, empty when nothing was sent. */
        public OptionalDouble rate() {
            return sent == 0 ? OptionalDouble.empty() : OptionalDouble.of((double) lost / sent);
        }
    }
}
