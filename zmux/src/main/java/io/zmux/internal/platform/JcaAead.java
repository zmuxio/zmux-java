package io.zmux.internal.platform;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.spec.AlgorithmParameterSpec;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.ShortBufferException;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/** An AEAD of the platform's JCA providers: AES-256-GCM everywhere, ChaCha20-Poly1305 on the JDK. */
public final class JcaAead implements AeadCipher {
    private static final int TAG_BITS = 128;

    private final Cipher cipher;
    private final String keyAlgorithm;
    private final boolean gcm;
    private SecretKeySpec key;

    private static JcaAead create(String transformation, String keyAlgorithm, boolean gcm) throws GeneralSecurityException {
        // The transformation is one of the two below (AES/GCM or ChaCha20-Poly1305). Error Prone wants a constant naming
        // mode and padding; a constant ChaCha20-Poly1305 then trips SpotBugs CIPHER_INTEGRITY, which knows only
        // block-cipher AEAD modes. Both are authenticated encryption.
        @SuppressWarnings("InsecureCryptoUsage") Cipher c = Cipher.getInstance(transformation);
        return new JcaAead(c, keyAlgorithm, gcm);
    }

    /** Over a given cipher, for a test with a provider of its own. */
    JcaAead(Cipher cipher, String keyAlgorithm, boolean gcm) {
        this.cipher = cipher;
        this.keyAlgorithm = keyAlgorithm;
        this.gcm = gcm;
    }

    /** AES-256-GCM, which every platform zmux runs on provides. */
    public static JcaAead aesGcm() throws GeneralSecurityException {
        return create("AES/GCM/NoPadding", "AES", true);
    }

    /** ChaCha20-Poly1305 under the JDK's name. */
    public static JcaAead chacha20Poly1305() throws GeneralSecurityException {
        return create("ChaCha20-Poly1305", "ChaCha20", false);
    }

    @Override
    public void setKey(byte[] k) {
        key = new SecretKeySpec(k, keyAlgorithm);
    }

    @Override
    public void start(boolean encrypt, byte[] nonce, byte[] ad) throws GeneralSecurityException {
        AlgorithmParameterSpec spec = gcm ? new GCMParameterSpec(TAG_BITS, nonce) : new IvParameterSpec(nonce);
        cipher.init(encrypt ? Cipher.ENCRYPT_MODE : Cipher.DECRYPT_MODE, key, spec);
        if (ad != null && ad.length > 0) cipher.updateAAD(ad);
    }

    @Override
    public byte[] doFinal(byte[] in, int off, int len) throws GeneralSecurityException {
        return cipher.doFinal(in, off, len);
    }

    @Override
    public int doFinal(ByteBuffer in, ByteBuffer out) throws GeneralSecurityException {
        int bound = cipher.getOutputSize(in.remaining());
        if (out.remaining() >= bound) return cipher.doFinal(in, out);
        // Cipher may ask for more room than the result takes, and refuses a smaller buffer: older Android AES-GCM
        // (seen on API 26) wants room for the tag when decrypting. Stage such a result and copy it.
        byte[] staged = new byte[bound];
        try {
            int n = cipher.doFinal(in, ByteBuffer.wrap(staged));
            if (n > out.remaining()) throw new ShortBufferException("output needs " + n + " bytes, has " + out.remaining());
            out.put(staged, 0, n);
            return n;
        } finally {
            Arrays.fill(staged, (byte) 0);
        }
    }
}
