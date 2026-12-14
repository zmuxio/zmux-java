package io.zmux.internal.kex;

import static io.zmux.seal.SecureCarrierException.Kind.KEX;
import static io.zmux.seal.SecureCarrierException.Kind.RANDOM_FAILED;

import io.zmux.internal.platform.ZmuxCrypto;
import io.zmux.internal.random.OsRandom;
import io.zmux.seal.SecureCarrierException;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;

/**
 * ML-KEM-768 of FIPS 203 on the platform's implementation ({@link ZmuxCrypto}), as the KEM of the hybrid Profiles (Noise HFS). The initiator sends
 * an encapsulation key, the responder a ciphertext, and both mix the shared secret. A KEM is not contributory: the
 * encapsulating end alone decides the secret.
 */
public final class MlKem768 {
    /** The KEM's name in a Noise protocol name. */
    public static final String NAME = "MLKEM768";
    public static final int ENCAPSULATION_KEY_LEN = 1184;
    public static final int CIPHERTEXT_LEN = 1088;
    public static final int SECRET_LEN = 32;

    /** The bytes of the 3 x 256 coefficients of t, 12 bits each; the 32 bytes of rho follow. */
    private static final int T_LEN = 3 * 384;
    private static final int Q = 3329;

    private MlKem768() {}

    /** A key pair for one handshake: its private part decapsulates once. */
    public record DecapsulationKey(Object key, byte[] encapsulationKey) {}

    /** A ciphertext and the shared secret it carries. */
    public record Encapsulation(byte[] ciphertext, byte[] secret) {}

    /** A new key pair; {@code random} is the source of the seed (d, z), null for the operating system's ({@link OsRandom}). */
    public static DecapsulationKey generate(SecureRandom random) throws SecureCarrierException {
        ZmuxCrypto crypto = ZmuxCrypto.get();
        SecureRandom r = random != null ? random : OsRandom.get();
        try {
            ZmuxCrypto.KemKeyPair kp = crypto.mlKem768Generate(r);
            if (kp.encapsulationKey().length != ENCAPSULATION_KEY_LEN) throw new GeneralSecurityException("unexpected ML-KEM-768 key length");
            return new DecapsulationKey(kp.decapsulationKey(), kp.encapsulationKey());
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SecureCarrierException(RANDOM_FAILED, "ML-KEM key generation", e); // no fallback
        }
    }

    /**
     * The encapsulation key check of FIPS 203 Section 7.2, the one place a received key is judged: its length, and every
     * 12-bit coefficient below q. The key is public, so the check need not take constant time.
     */
    public static void check(byte[] ek) throws SecureCarrierException {
        if (ek == null || ek.length != ENCAPSULATION_KEY_LEN) throw new SecureCarrierException(KEX, "encapsulation key length");
        for (int i = 0; i < T_LEN; i += 3) {
            int b0 = ek[i] & 0xff, b1 = ek[i + 1] & 0xff, b2 = ek[i + 2] & 0xff;
            if ((b0 | (b1 & 0x0f) << 8) >= Q || (b1 >> 4 | b2 << 4) >= Q) {
                throw new SecureCarrierException(KEX, "encapsulation key coefficient out of range");
            }
        }
    }

    /** Checks a received key and encapsulates to it; {@code random} is the source of m, null for the operating system's ({@link OsRandom}). */
    public static Encapsulation encapsulate(byte[] ek, SecureRandom random) throws SecureCarrierException {
        check(ek);
        ZmuxCrypto crypto = ZmuxCrypto.get();
        SecureRandom r = random != null ? random : OsRandom.get();
        ZmuxCrypto.KemEncapsulation e;
        try {
            e = crypto.mlKem768Encapsulate(ek, r);
        } catch (GeneralSecurityException | RuntimeException x) {
            throw new SecureCarrierException(KEX, "encapsulation", x); // the library's own key check, after this one
        }
        return new Encapsulation(e.ciphertext(), secret(e.secret()));
    }

    /**
     * The shared secret of a ciphertext. A wrong ciphertext gives a pseudorandom secret (implicit rejection) and the AEAD
     * that follows fails, so nothing here judges it.
     */
    public static byte[] decapsulate(Object dk, byte[] ct) throws SecureCarrierException {
        ZmuxCrypto crypto = ZmuxCrypto.get();
        try {
            return secret(crypto.mlKem768Decapsulate(dk, ct));
        } catch (GeneralSecurityException | RuntimeException x) {
            throw new SecureCarrierException(SecureCarrierException.Kind.MALFORMED, "ciphertext", x);
        }
    }

    private static byte[] secret(byte[] s) throws SecureCarrierException {
        if (s == null || s.length != SECRET_LEN) throw new SecureCarrierException(SecureCarrierException.Kind.MALFORMED, "shared secret");
        return s;
    }
}
