package io.zmux.internal.platform;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.Provider;
import java.security.SecureRandom;
import java.security.spec.AlgorithmParameterSpec;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.CipherSpi;
import org.junit.jupiter.api.Test;

class JcaAeadTest {
    /**
     * AES-GCM whose getOutputSize, as Android's (API 26 to 28), counts the tag when decrypting too; CipherSpi's
     * ByteBuffer doFinal then refuses an output buffer sized for the plaintext.
     */
    public static final class GenerousGcm extends CipherSpi {
        private final Cipher real;
        private int mode;

        public GenerousGcm() throws GeneralSecurityException {
            real = Cipher.getInstance("AES/GCM/NoPadding");
        }

        @Override protected void engineSetMode(String m) { }
        @Override protected void engineSetPadding(String p) { }
        @Override protected int engineGetBlockSize() { return 16; }
        @Override protected int engineGetOutputSize(int len) { return mode == Cipher.DECRYPT_MODE ? len : len + 16; }
        @Override protected byte[] engineGetIV() { return real.getIV(); }
        @Override protected AlgorithmParameters engineGetParameters() { return real.getParameters(); }
        @Override protected void engineInit(int m, Key k, SecureRandom r) throws java.security.InvalidKeyException {
            mode = m;
            real.init(m, k, r);
        }
        @Override protected void engineInit(int m, Key k, AlgorithmParameterSpec p, SecureRandom r)
                throws java.security.InvalidKeyException, java.security.InvalidAlgorithmParameterException {
            mode = m;
            real.init(m, k, p, r);
        }
        @Override protected void engineInit(int m, Key k, AlgorithmParameters p, SecureRandom r)
                throws java.security.InvalidKeyException, java.security.InvalidAlgorithmParameterException {
            mode = m;
            real.init(m, k, p, r);
        }
        @Override protected void engineUpdateAAD(byte[] ad, int off, int len) { real.updateAAD(ad, off, len); }
        @Override protected byte[] engineUpdate(byte[] in, int off, int len) { return real.update(in, off, len); }
        @Override protected int engineUpdate(byte[] in, int off, int len, byte[] out, int outOff) throws javax.crypto.ShortBufferException {
            return real.update(in, off, len, out, outOff);
        }
        @Override protected byte[] engineDoFinal(byte[] in, int off, int len)
                throws javax.crypto.IllegalBlockSizeException, javax.crypto.BadPaddingException {
            return real.doFinal(in, off, len);
        }
        @Override protected int engineDoFinal(byte[] in, int off, int len, byte[] out, int outOff)
                throws javax.crypto.ShortBufferException, javax.crypto.IllegalBlockSizeException, javax.crypto.BadPaddingException {
            return real.doFinal(in, off, len, out, outOff);
        }
    }

    private static final Provider GENEROUS = new GenerousProvider();

    private static final class GenerousProvider extends Provider {
        @java.io.Serial private static final long serialVersionUID = 1L;
        GenerousProvider() {
            super("ZmuxGenerousGcm", "1", "AES-GCM over-estimating its output");
            putService(new Service(this, "Cipher", "AES/GCM/NoPadding", GenerousGcm.class.getName(), null, null) {
                @Override public Object newInstance(Object parameter) throws java.security.NoSuchAlgorithmException {
                    try {
                        return new GenerousGcm();
                    } catch (GeneralSecurityException e) {
                        throw new java.security.NoSuchAlgorithmException(e);
                    }
                }
            });
        }
    }

    /** Decryption into a buffer of exactly the plaintext's size, where the provider asks for the tag's room as well. */
    @Test void decryptsIntoAnExactBufferWhenTheProviderOverEstimates() throws Exception {
        JcaAead aead = new JcaAead(Cipher.getInstance("AES/GCM/NoPadding", GENEROUS), "AES", true);
        byte[] key = new byte[32];
        byte[] nonce = new byte[12];
        Arrays.fill(key, (byte) 3);
        aead.setKey(key);
        byte[] plain = "sealed record payload".getBytes(java.nio.charset.StandardCharsets.UTF_8);

        aead.start(true, nonce, null);
        ByteBuffer sealed = ByteBuffer.allocate(plain.length + 16);
        assertEquals(plain.length + 16, aead.doFinal(ByteBuffer.wrap(plain), sealed));

        aead.start(false, nonce, null);
        ByteBuffer out = ByteBuffer.allocate(plain.length);
        assertEquals(plain.length, aead.doFinal(sealed.flip(), out));
        assertArrayEquals(plain, out.array());

        aead.start(false, nonce, null);
        sealed.rewind();
        assertThrows(javax.crypto.ShortBufferException.class, () -> aead.doFinal(sealed, ByteBuffer.allocate(plain.length - 1)));
    }
}
