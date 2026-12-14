package io.zmux.internal.platform.bc;

import io.zmux.internal.platform.AeadCipher;
import io.zmux.internal.platform.ZmuxCrypto;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import javax.crypto.AEADBadTagException;
import org.bouncycastle.crypto.AsymmetricCipherKeyPair;
import org.bouncycastle.crypto.InvalidCipherTextException;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.crypto.generators.MLDSAKeyPairGenerator;
import org.bouncycastle.crypto.generators.MLKEMKeyPairGenerator;
import org.bouncycastle.crypto.kems.MLKEMExtractor;
import org.bouncycastle.crypto.kems.MLKEMGenerator;
import org.bouncycastle.crypto.modes.ChaCha20Poly1305;
import org.bouncycastle.crypto.params.AEADParameters;
import org.bouncycastle.crypto.params.KeyParameter;
import org.bouncycastle.crypto.params.MLDSAKeyGenerationParameters;
import org.bouncycastle.crypto.params.MLDSAParameters;
import org.bouncycastle.crypto.params.MLDSAPrivateKeyParameters;
import org.bouncycastle.crypto.params.MLDSAPublicKeyParameters;
import org.bouncycastle.crypto.params.MLKEMKeyGenerationParameters;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.bouncycastle.crypto.params.MLKEMPublicKeyParameters;
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.crypto.signers.MLDSASigner;
import org.bouncycastle.math.ec.rfc7748.X25519;

/**
 * {@link ZmuxCrypto} on BouncyCastle's lightweight API ({@code bcprov-jdk18on}, an optional dependency): no JCA
 * provider is registered, so it runs unchanged on Android. Loaded only when chosen.
 */
public final class BcCrypto extends ZmuxCrypto {
    private static final int TAG_BITS = 128;

    @Override
    public byte[] x25519(byte[] scalar, byte[] u) throws GeneralSecurityException {
        if (scalar.length != X25519.SCALAR_SIZE || u.length != X25519.POINT_SIZE) throw new InvalidKeyException("X25519 key length");
        byte[] out = new byte[X25519.POINT_SIZE];
        X25519.scalarMult(scalar, 0, u, 0, out, 0); // all zeros for a small-order u: the caller refuses them
        return out;
    }

    @Override
    public KemKeyPair mlKem768Generate(SecureRandom random) {
        MLKEMKeyPairGenerator g = new MLKEMKeyPairGenerator();
        g.init(new MLKEMKeyGenerationParameters(random, MLKEMParameters.ml_kem_768));
        AsymmetricCipherKeyPair kp = g.generateKeyPair();
        if (!(kp.getPublic() instanceof MLKEMPublicKeyParameters pub)) throw new IllegalStateException("not an ML-KEM key");
        return new KemKeyPair(kp.getPrivate(), pub.getEncoded());
    }

    @Override
    public KemEncapsulation mlKem768Encapsulate(byte[] ek, SecureRandom random) {
        SecretWithEncapsulation e = new MLKEMGenerator(random).generateEncapsulated(new MLKEMPublicKeyParameters(MLKEMParameters.ml_kem_768, ek));
        return new KemEncapsulation(e.getEncapsulation(), e.getSecret());
    }

    @Override
    public byte[] mlKem768Decapsulate(Object dk, byte[] ciphertext) {
        return new MLKEMExtractor((MLKEMPrivateKeyParameters) dk).extractSecret(ciphertext);
    }

    @Override
    public SignatureKeyPair mlDsa44Generate(SecureRandom random) {
        MLDSAKeyPairGenerator g = new MLDSAKeyPairGenerator();
        g.init(new MLDSAKeyGenerationParameters(random, MLDSAParameters.ml_dsa_44));
        AsymmetricCipherKeyPair kp = g.generateKeyPair();
        if (!(kp.getPublic() instanceof MLDSAPublicKeyParameters pub)) throw new IllegalStateException("not an ML-DSA key");
        return new SignatureKeyPair(kp.getPrivate(), pub.getEncoded());
    }

    @Override
    public byte[] mlDsa44Sign(Object privateKey, byte[] message, SecureRandom random) throws GeneralSecurityException {
        MLDSASigner s = new MLDSASigner();
        s.init(true, new ParametersWithRandom((MLDSAPrivateKeyParameters) privateKey, random));
        s.update(message, 0, message.length);
        try {
            return s.generateSignature();
        } catch (org.bouncycastle.crypto.CryptoException e) {
            throw new GeneralSecurityException("ML-DSA signature", e);
        }
    }

    @Override
    public boolean mlDsa44Verify(byte[] publicKey, byte[] message, byte[] sig) {
        try {
            MLDSASigner v = new MLDSASigner();
            v.init(false, new MLDSAPublicKeyParameters(MLDSAParameters.ml_dsa_44, publicKey));
            v.update(message, 0, message.length);
            return v.verifySignature(sig);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    @Override
    public AeadCipher chacha20Poly1305() {
        return new ChaCha();
    }

    /** ChaCha20-Poly1305 of RFC 8439 on BouncyCastle's engine; a direct buffer goes through a heap copy. */
    private static final class ChaCha implements AeadCipher {
        private final ChaCha20Poly1305 engine = new ChaCha20Poly1305();
        private KeyParameter key;
        private boolean encrypt;

        @Override
        public void setKey(byte[] k) {
            key = new KeyParameter(k);
        }

        @Override
        public void start(boolean encrypt, byte[] nonce, byte[] ad) {
            this.encrypt = encrypt;
            engine.init(encrypt, new AEADParameters(key, TAG_BITS, nonce.clone(), ad == null || ad.length == 0 ? null : ad));
        }

        @Override
        public byte[] doFinal(byte[] in, int off, int len) throws GeneralSecurityException {
            byte[] out = new byte[engine.getOutputSize(len)];
            int n = run(in, off, len, out, 0);
            return n == out.length ? out : java.util.Arrays.copyOf(out, n);
        }

        @Override
        public int doFinal(ByteBuffer in, ByteBuffer out) throws GeneralSecurityException {
            int len = in.remaining();
            int room = engine.getOutputSize(len);
            if (out.remaining() < room) throw new javax.crypto.ShortBufferException("output room " + out.remaining() + " < " + room);
            byte[] src;
            int srcOff;
            if (in.hasArray()) {
                src = in.array();
                srcOff = in.arrayOffset() + in.position();
            } else {
                src = new byte[len];
                in.duplicate().get(src);
                srcOff = 0;
            }
            int n;
            if (out.hasArray() && src == out.array()) {
                // In place, or overlapping: the engine reads what it already wrote otherwise.
                src = java.util.Arrays.copyOfRange(src, srcOff, srcOff + len);
                srcOff = 0;
            }
            if (out.hasArray()) {
                n = run(src, srcOff, len, out.array(), out.arrayOffset() + out.position());
            } else {
                byte[] dst = new byte[room];
                n = run(src, srcOff, len, dst, 0);
                out.duplicate().put(dst, 0, n);
            }
            in.position(in.position() + len);
            out.position(out.position() + n);
            return n;
        }

        private int run(byte[] in, int off, int len, byte[] out, int outOff) throws GeneralSecurityException {
            try {
                int n = engine.processBytes(in, off, len, out, outOff);
                return n + engine.doFinal(out, outOff + n);
            } catch (InvalidCipherTextException e) {
                if (!encrypt) throw new AEADBadTagException("ChaCha20-Poly1305 tag mismatch");
                throw new GeneralSecurityException(e);
            }
        }
    }
}
