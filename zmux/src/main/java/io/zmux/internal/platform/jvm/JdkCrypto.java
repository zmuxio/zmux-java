package io.zmux.internal.platform.jvm;

import io.zmux.internal.platform.AeadCipher;
import io.zmux.internal.platform.JcaAead;
import io.zmux.internal.platform.ZmuxCrypto;
import java.math.BigInteger;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.NamedParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.security.spec.XECPrivateKeySpec;
import java.security.spec.XECPublicKeySpec;
import java.util.Arrays;
import javax.crypto.KEM;
import javax.crypto.KeyAgreement;
import javax.crypto.SecretKey;

/**
 * {@link ZmuxCrypto} on the JDK's own providers (JDK 25). Loaded only on a JVM: Android has no {@code javax.crypto.KEM}
 * (tools/android-api-check.py keeps this package out of the Android check).
 */
public final class JdkCrypto extends ZmuxCrypto {
    private static final String KEM_KEY = "ML-KEM-768";
    private static final String DSA = "ML-DSA-44";
    /** {@code NamedParameterSpec.ML_KEM_768} and {@code ML_DSA_44} by name: those constants are newer than the bytecode level. */
    private static final NamedParameterSpec KEM_SPEC = new NamedParameterSpec(KEM_KEY);
    private static final NamedParameterSpec DSA_SPEC = new NamedParameterSpec(DSA);
    private static final int EK_LEN = 1184;
    private static final int DSA_PUBLIC_LEN = 1312;
    /** The fixed DER head of the X.509 SubjectPublicKeyInfo of an ML-KEM-768 key: the raw key follows it. */
    private static final byte[] KEM_SPKI = {
        0x30, (byte) 0x82, 0x04, (byte) 0xb2, 0x30, 0x0b, 0x06, 0x09, 0x60, (byte) 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x04,
        0x02, 0x03, (byte) 0x82, 0x04, (byte) 0xa1, 0x00
    };
    /** The SubjectPublicKeyInfo before a raw ML-DSA-44 key: id-ml-dsa-44 (2.16.840.1.101.3.4.3.17), no parameters. */
    private static final byte[] DSA_SPKI = {
        0x30, (byte) 0x82, 0x05, 0x32, 0x30, 0x0b, 0x06, 0x09, 0x60, (byte) 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03,
        0x11, 0x03, (byte) 0x82, 0x05, 0x21, 0x00
    };

    /** Whether this JDK provides every primitive. */
    public static boolean available() {
        try {
            KEM.getInstance("ML-KEM");
            Signature.getInstance(DSA);
            KeyAgreement.getInstance("X25519");
            return java.security.Security.getProviders("Cipher.ChaCha20-Poly1305") != null;
        } catch (GeneralSecurityException absent) {
            return false;
        }
    }

    @Override
    public byte[] x25519(byte[] scalar, byte[] u) throws GeneralSecurityException {
        PrivateKey priv = KeyFactory.getInstance("X25519").generatePrivate(new XECPrivateKeySpec(NamedParameterSpec.X25519, scalar));
        byte[] be = new byte[u.length];
        for (int i = 0; i < u.length; i++) be[i] = u[u.length - 1 - i];
        PublicKey pub = KeyFactory.getInstance("X25519").generatePublic(new XECPublicKeySpec(NamedParameterSpec.X25519, new BigInteger(1, be)));
        KeyAgreement ka = KeyAgreement.getInstance("X25519");
        ka.init(priv);
        ka.doPhase(pub, true);
        return ka.generateSecret();
    }

    @Override
    public KemKeyPair mlKem768Generate(SecureRandom random) throws GeneralSecurityException {
        KeyPairGenerator g = KeyPairGenerator.getInstance(KEM_KEY);
        g.initialize(KEM_SPEC, random);
        KeyPair kp = g.generateKeyPair();
        return new KemKeyPair(kp.getPrivate(), raw(kp.getPublic(), KEM_SPKI, EK_LEN));
    }

    @Override
    public KemEncapsulation mlKem768Encapsulate(byte[] ek, SecureRandom random) throws GeneralSecurityException {
        PublicKey pk = KeyFactory.getInstance(KEM_KEY).generatePublic(new X509EncodedKeySpec(spki(KEM_SPKI, ek)));
        KEM.Encapsulated e = KEM.getInstance("ML-KEM").newEncapsulator(pk, null, random).encapsulate();
        return new KemEncapsulation(e.encapsulation(), encoded(e.key()));
    }

    @Override
    public byte[] mlKem768Decapsulate(Object dk, byte[] ciphertext) throws GeneralSecurityException {
        return encoded(KEM.getInstance("ML-KEM").newDecapsulator((PrivateKey) dk).decapsulate(ciphertext));
    }

    @Override
    public SignatureKeyPair mlDsa44Generate(SecureRandom random) throws GeneralSecurityException {
        KeyPairGenerator g = KeyPairGenerator.getInstance(DSA);
        g.initialize(DSA_SPEC, random);
        KeyPair kp = g.generateKeyPair();
        return new SignatureKeyPair(kp.getPrivate(), raw(kp.getPublic(), DSA_SPKI, DSA_PUBLIC_LEN));
    }

    @Override
    public byte[] mlDsa44Sign(Object privateKey, byte[] message, SecureRandom random) throws GeneralSecurityException {
        Signature s = Signature.getInstance(DSA);
        s.initSign((PrivateKey) privateKey, random);
        s.update(message);
        return s.sign();
    }

    @Override
    public boolean mlDsa44Verify(byte[] publicKey, byte[] message, byte[] sig) {
        try {
            Signature v = Signature.getInstance(DSA);
            v.initVerify(KeyFactory.getInstance(DSA).generatePublic(new X509EncodedKeySpec(spki(DSA_SPKI, publicKey))));
            v.update(message);
            return v.verify(sig);
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }

    @Override
    public AeadCipher chacha20Poly1305() throws GeneralSecurityException {
        return JcaAead.chacha20Poly1305();
    }

    private static byte[] spki(byte[] prefix, byte[] raw) {
        byte[] spki = Arrays.copyOf(prefix, prefix.length + raw.length);
        System.arraycopy(raw, 0, spki, prefix.length, raw.length);
        return spki;
    }

    /** The raw key of a JDK public key whose encoding is prefix then len bytes. */
    private static byte[] raw(PublicKey k, byte[] prefix, int len) throws GeneralSecurityException {
        byte[] spki = k.getEncoded();
        if (spki.length != prefix.length + len || !Arrays.equals(spki, 0, prefix.length, prefix, 0, prefix.length)) {
            throw new GeneralSecurityException("unexpected " + k.getAlgorithm() + " public key encoding");
        }
        return Arrays.copyOfRange(spki, prefix.length, spki.length);
    }

    private static byte[] encoded(SecretKey k) throws GeneralSecurityException {
        byte[] s = k.getEncoded();
        if (s == null) throw new GeneralSecurityException("shared secret not extractable");
        return s;
    }
}
