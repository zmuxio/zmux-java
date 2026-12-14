package io.zmux.internal.join;

import static io.zmux.seal.SecureCarrierException.Kind.AUTH;

import io.zmux.internal.platform.AeadCipher;
import io.zmux.internal.platform.JcaAead;
import io.zmux.internal.platform.ZmuxCrypto;
import io.zmux.seal.SecureCarrierException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import javax.crypto.AEADBadTagException;

/**
 * One key of a Suite's AEAD; the cipher object is kept across messages. AES-256-GCM is the platform's JCA cipher,
 * ChaCha20-Poly1305 the one of {@link ZmuxCrypto}.
 */
final class Aead {
    private static final int NONCE_LEN = 12;

    private final Suite suite;
    private final AeadCipher cipher;
    private final byte[] nonce = new byte[NONCE_LEN];

    Aead(Suite suite) {
        this.suite = suite;
        try {
            this.cipher = suite.isAes() ? JcaAead.aesGcm() : ZmuxCrypto.get().chacha20Poly1305();
        } catch (GeneralSecurityException | SecureCarrierException e) {
            throw new IllegalStateException("no " + suite + " here: " + e.getMessage(), e);
        }
    }

    void setKey(byte[] k) {
        cipher.setKey(k);
    }

    private void start(boolean encrypt, long n, byte[] ad) throws GeneralSecurityException {
        // Four zero bytes, then n: big-endian for AES-GCM, little-endian for ChaCha20-Poly1305.
        for (int i = 0; i < Long.BYTES; i++) {
            int shift = suite.isAes() ? (Long.BYTES - 1 - i) * Byte.SIZE : i * Byte.SIZE;
            nonce[NONCE_LEN - Long.BYTES + i] = (byte) (n >>> shift);
        }
        cipher.start(encrypt, nonce, ad);
    }

    byte[] encrypt(long n, byte[] ad, byte[] in, int off, int len) {
        try {
            start(true, n, ad);
            return cipher.doFinal(in, off, len);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e); // lengths and key are the Suite's
        }
    }

    int encrypt(long n, ByteBuffer in, ByteBuffer out) {
        try {
            start(true, n, null);
            return cipher.doFinal(in, out);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e); // the caller checked the room
        }
    }

    byte[] decrypt(long n, byte[] ad, byte[] in, int off, int len) throws SecureCarrierException {
        try {
            start(false, n, ad);
            return cipher.doFinal(in, off, len);
        } catch (AEADBadTagException e) {
            throw new SecureCarrierException(AUTH);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    int decrypt(long n, ByteBuffer in, ByteBuffer out) throws SecureCarrierException {
        try {
            start(false, n, null);
            return cipher.doFinal(in, out);
        } catch (AEADBadTagException e) {
            throw new SecureCarrierException(AUTH);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
