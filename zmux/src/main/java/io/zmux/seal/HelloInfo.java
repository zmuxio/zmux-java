package io.zmux.seal;

import io.zmux.RecordMode;
import java.util.Objects;

/**
 * What a secure carrier's server has read of its client before authenticating it: the {@link
 * io.zmux.OfferRequest#layer()} of the parameters its message 2 carries. Nothing here is proved.
 *
 * @param handle the PSK identity the Hello names, resolved by {@link Gate#resolve}
 * @param profile the Hello's profile
 * @param recordMode the Hello's record mode
 * @param staticKeyId the KeyId of the static key the server answers with
 */
public record HelloInfo(byte[] handle, Profile profile, RecordMode recordMode, byte[] staticKeyId) {
    public HelloInfo {
        handle = handle.clone();
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(recordMode, "recordMode");
        staticKeyId = staticKeyId.clone();
    }

    @Override public byte[] handle() { return handle.clone(); }
    @Override public byte[] staticKeyId() { return staticKeyId.clone(); }
}
