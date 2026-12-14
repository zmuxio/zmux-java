package io.zmux.seal;

import io.zmux.internal.platform.ZmuxCrypto;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;

/** Pure ML-DSA-44 of FIPS 204 on the platform's implementation ({@link ZmuxCrypto}), with an empty context; keys in raw pkEncode form. */
final class MlDsa44 {
    static final int PUBLIC_KEY_LEN = 1312;
    static final int SIGNATURE_LEN = 2420;
    static final int SEED_LEN = 32;

    private MlDsa44() {}

    /** Whether sig signs message under the raw key; false when this platform has no ML-DSA either. */
    static boolean verify(byte[] key, byte[] message, byte[] sig) {
        try {
            return ZmuxCrypto.get().mlDsa44Verify(key, message, sig);
        } catch (SecureCarrierException unavailable) {
            return false;
        }
    }

    /** A key pair; KeyGen draws its seed ξ, 32 bytes, from random. */
    static ZmuxCrypto.SignatureKeyPair generate(SecureRandom random) throws SecureCarrierException, GeneralSecurityException {
        ZmuxCrypto.SignatureKeyPair kp = ZmuxCrypto.get().mlDsa44Generate(random);
        if (kp.publicKey().length != PUBLIC_KEY_LEN) throw new GeneralSecurityException("not an ML-DSA-44 public key");
        return kp;
    }

    /** Signs message; the signature's rnd, 32 bytes, comes from random: hedged, or zeros for the deterministic form. */
    static byte[] sign(Object key, byte[] message, SecureRandom random) throws SecureCarrierException, GeneralSecurityException {
        return ZmuxCrypto.get().mlDsa44Sign(key, message, random);
    }
}
