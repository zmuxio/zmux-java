package io.zmux.seal;

import static io.zmux.seal.SecureCarrierException.Kind.INVALID_CONFIG;
import static java.nio.charset.StandardCharsets.US_ASCII;

import io.zmux.internal.join.Kdf;

/**
 * A Handle and pre-shared key derived from one uniformly random secret. Not for passwords: a Handle lets anyone test
 * guesses. Both are copied in and out and compared by content; {@link #toString()} shows neither.
 */
public record HandlePsk(byte[] handle, byte[] psk) {
    public HandlePsk {
        handle = java.util.Objects.requireNonNull(handle, "handle").clone();
        psk = java.util.Objects.requireNonNull(psk, "psk").clone();
    }

    @Override public byte[] handle() { return handle.clone(); }

    @Override public byte[] psk() { return psk.clone(); }

    @Override
    public boolean equals(Object o) {
        return o instanceof HandlePsk h && java.util.Arrays.equals(handle, h.handle) && java.security.MessageDigest.isEqual(psk, h.psk);
    }

    @Override
    public int hashCode() { return java.util.Arrays.hashCode(handle); }

    @Override
    public String toString() { return "HandlePsk[handle of " + handle.length + " bytes, psk of " + psk.length + " bytes]"; }

    /** The shortest secret. */
    public static final int MIN_SECRET = 16;

    private static final int PSK_LEN = 32;

    /** {@code domain} and {@code salt} are optional; null is the same as empty. */
    public static HandlePsk derive(byte[] secret, byte[] domain, byte[] salt) throws SecureCarrierException {
        if (domain == null) domain = new byte[0];
        if (secret == null || secret.length < MIN_SECRET || domain.length > 0xffff) {
            throw new SecureCarrierException(INVALID_CONFIG, "token secret or domain");
        }
        byte[] label = "zmux-seal token".getBytes(US_ASCII);
        byte[] prk = Kdf.extract(salt == null ? label : Kdf.concat(label, salt), secret);
        byte[] handle = null, psk = null;
        try {
            handle = Kdf.expand(prk, info("handle", domain), Handshake.HANDLE_LEN);
            psk = Kdf.expand(prk, info("psk", domain), PSK_LEN);
            return new HandlePsk(handle, psk); // keeps copies
        } finally {
            java.util.Arrays.fill(prk, (byte) 0);
            if (handle != null) java.util.Arrays.fill(handle, (byte) 0);
            if (psk != null) java.util.Arrays.fill(psk, (byte) 0);
        }
    }

    private static byte[] info(String label, byte[] domain) {
        byte[] l = {(byte) (domain.length >>> 8), (byte) domain.length};
        return Kdf.concat(label.getBytes(US_ASCII), l, domain);
    }
}
