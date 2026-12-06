package io.zmux.seal;

import java.util.Arrays;
import java.util.Objects;

/**
 * What a {@link Gate} knows of a Handle before any authentication.
 *
 * <p>The static key is chosen before message 1 is authenticated, yet first used in message 2, which follows only a
 * message 1 that proves the pre-shared key. Several deployments can share one listener this way, each with its own
 * key; a Profile without a pre-shared key has no Handle to choose by and always uses {@link ServerConfig#staticKey()}.
 * The host keeps the ownership of the key: the handshake never closes it.
 *
 * @param psk the Handle's pre-shared key, {@value Handshake#PSK_LEN} bytes, copied in and out; the server keeps its
 *            own copy, so the caller may change or zero its array once the Resolution is made
 * @param staticKey the X25519 server key this Handle's clients pin; null: {@link ServerConfig#staticKey()}
 */
public record Resolution(byte[] psk, StaticKey staticKey) {
    public Resolution {
        psk = Objects.requireNonNull(psk, "psk").clone();
        if (psk.length != Handshake.PSK_LEN) {
            throw new IllegalArgumentException("pre-shared key must be " + Handshake.PSK_LEN + " bytes, not " + psk.length);
        }
    }

    /** A Resolution with the pre-shared key and the server's default static key. */
    public static Resolution of(byte[] psk) {
        return new Resolution(psk, null);
    }

    @Override public byte[] psk() { return psk.clone(); }

    /** Why the named static key cannot serve, or null: none named, or it is usable. The key stays the host's. */
    String unusableKey() { return staticKey == null ? null : staticKey.unusable(); }

    @Override
    public boolean equals(Object o) {
        return o instanceof Resolution r && Arrays.equals(psk, r.psk) && Objects.equals(staticKey, r.staticKey);
    }

    @Override
    public int hashCode() { return Arrays.hashCode(psk) * 31 + Objects.hashCode(staticKey); }

    @Override
    public String toString() { return "Resolution[psk of " + psk.length + " bytes, staticKey=" + (staticKey == null ? "default" : "set") + "]"; }
}
