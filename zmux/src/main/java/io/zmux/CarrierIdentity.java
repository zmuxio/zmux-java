package io.zmux;

import java.util.Objects;
import java.util.Optional;

/**
 * Who an inbound carrier is, as far as its setup has come: the one view that {@link ListenerConfig#offerConfig()},
 * {@link ListenerConfig#sessionConfig()} and {@link ListenerConfig#onAbandon()} get of it.
 *
 * @param info the outer carrier, as the admission saw it: its source and peer address, and the TLS or QUIC handshake
 *     this process terminated below the {@linkplain ListenerConfig#inboundTransform() inbound transform}, which never
 *     changes it
 * @param entry the value of the admission that accepted the carrier ({@link Admission.Decision#value()})
 * @param admitted whom the carrier authenticated as: what its transform established (a secure carrier's committed
 *     {@link io.zmux.seal.Peer}), else {@code entry}; also the session's {@link ZmuxSession#admitted()}
 */
public record CarrierIdentity(Admission.CarrierInfo info, Optional<Object> entry, Optional<Object> admitted) {
    public CarrierIdentity {
        Objects.requireNonNull(info, "info");
        Objects.requireNonNull(entry, "entry");
        Objects.requireNonNull(admitted, "admitted");
    }
}
