package io.zmux;

import java.util.Objects;
import java.util.Optional;

/**
 * What {@link ListenerConfig#sessionConfig()} knows of the carrier of a new session.
 *
 * @param identity the carrier
 * @param offered the configuration whose transport parameters were offered on this carrier, sent or still planned, which
 *     the selected one must agree with; empty when none were
 */
public record SessionRequest(CarrierIdentity identity, Optional<ZmuxConfig> offered) {
    public SessionRequest {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(offered, "offered");
    }
}
