package io.zmux.internal.kex;

import static io.zmux.seal.SecureCarrierException.Kind.INVALID_CONFIG;
import static io.zmux.seal.SecureCarrierException.Kind.KEX;
import static io.zmux.seal.SecureCarrierException.Kind.RANDOM_FAILED;

import io.zmux.internal.platform.ZmuxCrypto;
import io.zmux.internal.random.OsRandom;
import io.zmux.seal.SecureCarrierException;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.SecureRandom;

/**
 * X25519 of RFC 7748 on the platform's implementation ({@link ZmuxCrypto}): the one implementation of Establish's
 * static and ephemeral keys and of the Groups. A private key is its raw 32-byte scalar.
 */
public final class X25519 {
    /** The length of a key and of a shared secret. */
    public static final int LEN = 32;

    private static final byte[] BASE_POINT = new byte[LEN];
    private static final byte[] ZERO = new byte[LEN];

    static {
        BASE_POINT[0] = 9;
    }

    private X25519() {}

    /** A new private scalar: 32 bytes of {@code random}, null for the operating system's source ({@link OsRandom}). */
    public static byte[] generate(SecureRandom random) throws SecureCarrierException {
        SecureRandom r = random != null ? random : OsRandom.get();
        byte[] scalar = new byte[LEN];
        try {
            r.nextBytes(scalar);
        } catch (RuntimeException e) {
            throw new SecureCarrierException(RANDOM_FAILED, "key generation", e); // no fallback
        }
        return scalar;
    }

    /** The public key of a 32-byte scalar. */
    public static byte[] publicKey(byte[] scalar) throws SecureCarrierException {
        if (scalar == null || scalar.length != LEN) throw new SecureCarrierException(INVALID_CONFIG, "X25519 key");
        ZmuxCrypto crypto = ZmuxCrypto.get();
        try {
            return crypto.x25519(scalar, BASE_POINT);
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SecureCarrierException(INVALID_CONFIG, "X25519 key", e);
        }
    }

    /** X25519 with a peer's raw key. An all-zero output, compared in constant time, is KEX. */
    public static byte[] dh(byte[] scalar, byte[] peer) throws SecureCarrierException {
        if (peer == null || peer.length != LEN) throw new SecureCarrierException(KEX, "X25519 key length");
        ZmuxCrypto crypto = ZmuxCrypto.get();
        // RFC 7748: little-endian, the top bit of the last byte ignored.
        byte[] u = peer.clone();
        u[LEN - 1] &= 0x7f;
        try {
            byte[] out = crypto.x25519(scalar, u);
            if (MessageDigest.isEqual(out, ZERO)) throw new SecureCarrierException(KEX);
            return out;
        } catch (InvalidKeyException e) {
            throw new SecureCarrierException(KEX); // how the JDK reports a small-order point
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SecureCarrierException(KEX, "key agreement", e);
        }
    }
}
