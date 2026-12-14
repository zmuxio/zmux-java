package io.zmux.internal.platform;

import io.zmux.ZmuxRuntime;
import io.zmux.internal.platform.bc.BcCrypto;
import io.zmux.internal.platform.jvm.JdkCrypto;
import io.zmux.seal.SecureCarrierException;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;

/**
 * The primitives of Seal and Join that not every platform provides, chosen once per process
 * ({@link ZmuxRuntime.Crypto}): the JDK's where it has them all (JDK 25), else BouncyCastle's lightweight API when
 * {@code bcprov-jdk18on} is on the class path. Each implementation is its own class, loaded only when chosen. Both
 * take randomness from the caller's {@link SecureRandom} in the same draws, so fixed randomness gives the same bytes.
 *
 * <p>Private keys are the implementation's own objects, opaque here. AES-256-GCM, SHA-256 and HMAC exist everywhere
 * and are used through JCA directly ({@link JcaAead}).
 */
public abstract class ZmuxCrypto {
    /** The line a build adds when the platform lacks these primitives. */
    public static final String BC_DEPENDENCY = "org.bouncycastle:bcprov-jdk18on:1.87";

    private static final String BC_PROBE = "org.bouncycastle.crypto.kems.MLKEMGenerator";

    /** An ML-KEM-768 decapsulation key and its raw encapsulation key. */
    public record KemKeyPair(Object decapsulationKey, byte[] encapsulationKey) {}

    /** An ML-KEM-768 ciphertext and its shared secret. */
    public record KemEncapsulation(byte[] ciphertext, byte[] secret) {}

    /** An ML-DSA-44 private key and its raw (pkEncode) public key. */
    public record SignatureKeyPair(Object privateKey, byte[] publicKey) {}

    /** X25519(scalar, u) of RFC 7748, u with its top bit clear; a small-order u may give zeros or InvalidKeyException. */
    public abstract byte[] x25519(byte[] scalar, byte[] u) throws GeneralSecurityException;

    /** A key pair from random's 64 bytes (d, z). */
    public abstract KemKeyPair mlKem768Generate(SecureRandom random) throws GeneralSecurityException;

    /** Encapsulates to a checked raw encapsulation key with random's 32 bytes (m). */
    public abstract KemEncapsulation mlKem768Encapsulate(byte[] ek, SecureRandom random) throws GeneralSecurityException;

    public abstract byte[] mlKem768Decapsulate(Object dk, byte[] ciphertext) throws GeneralSecurityException;

    /** A key pair from random's 32 bytes (the seed ξ). */
    public abstract SignatureKeyPair mlDsa44Generate(SecureRandom random) throws GeneralSecurityException;

    /** Pure ML-DSA-44 with an empty context; rnd, 32 bytes, from random. */
    public abstract byte[] mlDsa44Sign(Object privateKey, byte[] message, SecureRandom random) throws GeneralSecurityException;

    /** Whether sig is a valid signature of message under the raw public key; false for any malformed input. */
    public abstract boolean mlDsa44Verify(byte[] publicKey, byte[] message, byte[] sig);

    /** A new ChaCha20-Poly1305 cipher. */
    public abstract AeadCipher chacha20Poly1305() throws GeneralSecurityException;

    /**
     * The process's implementation.
     *
     * @throws SecureCarrierException {@code INVALID_CONFIG} when this platform has none: the message names the
     *     dependency to add
     */
    public static ZmuxCrypto get() throws SecureCarrierException {
        ZmuxCrypto c = Holder.CHOSEN;
        if (c == null) throw new SecureCarrierException(SecureCarrierException.Kind.INVALID_CONFIG, Holder.MISSING);
        return c;
    }

    private static final class Holder {
        static final String MISSING;
        static final ZmuxCrypto CHOSEN;

        static {
            ZmuxRuntime.Crypto choice = RuntimeChoice.freeze().crypto();
            boolean bc = bouncyCastlePresent();
            ZmuxCrypto chosen = null;
            if (choice == ZmuxRuntime.Crypto.BOUNCY_CASTLE) {
                if (bc) chosen = new BcCrypto();
            } else if (!Platform.ANDROID && JdkCrypto.available()) {
                chosen = new JdkCrypto();
            } else if (choice == null && bc) {
                chosen = new BcCrypto();
            }
            CHOSEN = chosen;
            MISSING = choice == ZmuxRuntime.Crypto.JDK
                    ? "this JDK lacks ML-KEM-768, ML-DSA-44, X25519 or ChaCha20-Poly1305 (JDK 25 has them)"
                    : "Seal and Join need ML-KEM-768, ML-DSA-44, X25519 and ChaCha20-Poly1305, which this platform lacks: add "
                            + BC_DEPENDENCY + " to the dependencies";
        }

        private static boolean bouncyCastlePresent() {
            try {
                Class.forName(BC_PROBE, false, ZmuxCrypto.class.getClassLoader());
                return true;
            } catch (ClassNotFoundException | LinkageError absent) {
                return false;
            }
        }
    }
}
