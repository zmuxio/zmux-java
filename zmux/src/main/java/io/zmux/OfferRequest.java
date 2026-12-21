package io.zmux;

import java.util.Objects;
import java.util.Optional;

/**
 * What {@link ListenerConfig#offerConfig()} knows of a carrier whose transport parameters go out before its first
 * record tells a new session from a join.
 *
 * @param identity the carrier so far; inside a secure handshake its {@code admitted} is still its {@code entry}
 * @param layer what a transform whose handshake carries the parameters has read of the client before authenticating it
 *     ({@link io.zmux.seal.HelloInfo}); empty for parameters sent on their own
 */
public record OfferRequest(CarrierIdentity identity, Optional<Object> layer) {
    public OfferRequest {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(layer, "layer");
    }
}
