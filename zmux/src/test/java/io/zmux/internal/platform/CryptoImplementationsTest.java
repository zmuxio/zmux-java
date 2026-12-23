package io.zmux.internal.platform;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.zmux.internal.platform.bc.BcCrypto;
import io.zmux.internal.platform.jvm.JdkCrypto;
import io.zmux.internal.util.Hex;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The two implementations of {@link ZmuxCrypto}: the JDK's (a JVM) and BouncyCastle's (Android) give the same bytes
 * for the same randomness, and each meets the published vectors.
 */
class CryptoImplementationsTest {
    static Stream<ZmuxCrypto> implementations() {
        return Stream.of(new JdkCrypto(), new BcCrypto());
    }

    private static boolean jdkHasPostQuantum() {
        try {
            KeyPairGenerator.getInstance("ML-KEM-768");
            KeyPairGenerator.getInstance("ML-DSA-44");
            return true;
        } catch (NoSuchAlgorithmException absent) {
            return false;
        }
    }

    /** A deterministic SecureRandom: the same seed gives the same byte stream however the draws are split. */
    private static final class Stream64 extends SecureRandom {
        @java.io.Serial private static final long serialVersionUID = 1L;
        private final Random bytes;

        Stream64(long seed) { bytes = new Random(seed); }

        @Override public void nextBytes(byte[] out) {
            for (int i = 0; i < out.length; i++) out[i] = (byte) bytes.nextInt(256);
        }
    }

    @ParameterizedTest @MethodSource("implementations")
    void x25519MeetsRfc7748(ZmuxCrypto c) throws Exception {
        byte[] scalar = Hex.parse("a546e36bf0527c9d3b16154b82465edd62144c0ac1fc5a18506a2244ba449ac4");
        byte[] u = Hex.parse("e6db6867583030db3594c1a424b15f7c726624ec26b3353b10a903a6d0ab1c4c");
        assertEquals("c3da55379de9c6908e94ea4df28d084f32eccf03491c71f754b4075577a28552", Hex.format(c.x25519(scalar, u)));
    }

    @ParameterizedTest @MethodSource("implementations")
    void chacha20Poly1305MeetsRfc8439(ZmuxCrypto c) throws Exception {
        byte[] key = Hex.parse("808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f");
        byte[] nonce = Hex.parse("070000004041424344454647");
        byte[] ad = Hex.parse("50515253c0c1c2c3c4c5c6c7");
        byte[] plain = ("Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, "
                + "sunscreen would be it.").getBytes(StandardCharsets.US_ASCII);
        String sealed = "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d63dbea45e8ca9671282fafb69da92728b"
                + "1a71de0a9e060b2905d6a5b67ecd3b3692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc3ff4def0"
                + "8e4b7a9de576d26586cec64b6116" + "1ae10b594f09e26a7e902ecbd0600691";
        AeadCipher aead = c.chacha20Poly1305();
        aead.setKey(key);
        aead.start(true, nonce, ad);
        assertEquals(sealed, Hex.format(aead.doFinal(plain, 0, plain.length)));
        // The buffer path, heap and direct, both ways; a cipher refuses to encrypt twice under one nonce.
        for (boolean direct : new boolean[] {false, true}) {
            ByteBuffer in = buffer(plain, direct), out = buffer(new byte[plain.length + 16], direct);
            aead = c.chacha20Poly1305();
            aead.setKey(key);
            aead.start(true, nonce, ad);
            assertEquals(plain.length + 16, aead.doFinal(in, out));
            assertEquals(sealed, Hex.format(bytes(out.flip())));
            out.rewind();
            ByteBuffer opened = buffer(new byte[plain.length], direct);
            aead.start(false, nonce, ad);
            assertEquals(plain.length, aead.doFinal(out, opened));
            assertArrayEquals(plain, bytes(opened.flip()));
        }
    }

    @Test void mlKem768AgreesAcrossImplementations() throws Exception {
        assumeTrue(jdkHasPostQuantum(), "this JDK lacks ML-KEM or ML-DSA");
        ZmuxCrypto jdk = new JdkCrypto(), bc = new BcCrypto();
        var a = jdk.mlKem768Generate(new Stream64(1));
        var b = bc.mlKem768Generate(new Stream64(1));
        assertArrayEquals(a.encapsulationKey(), b.encapsulationKey());
        var fromJdk = jdk.mlKem768Encapsulate(a.encapsulationKey(), new Stream64(2));
        var fromBc = bc.mlKem768Encapsulate(a.encapsulationKey(), new Stream64(2));
        assertArrayEquals(fromJdk.ciphertext(), fromBc.ciphertext());
        assertArrayEquals(fromJdk.secret(), fromBc.secret());
        assertArrayEquals(fromJdk.secret(), bc.mlKem768Decapsulate(b.decapsulationKey(), fromJdk.ciphertext()));
        assertArrayEquals(fromBc.secret(), jdk.mlKem768Decapsulate(a.decapsulationKey(), fromBc.ciphertext()));
    }

    @Test void mlDsa44AgreesAcrossImplementations() throws Exception {
        assumeTrue(jdkHasPostQuantum(), "this JDK lacks ML-KEM or ML-DSA");
        ZmuxCrypto jdk = new JdkCrypto(), bc = new BcCrypto();
        var a = jdk.mlDsa44Generate(new Stream64(3));
        var b = bc.mlDsa44Generate(new Stream64(3));
        assertArrayEquals(a.publicKey(), b.publicKey());
        byte[] message = "zmux".getBytes(StandardCharsets.US_ASCII);
        byte[] fromJdk = jdk.mlDsa44Sign(a.privateKey(), message, new Stream64(4));
        byte[] fromBc = bc.mlDsa44Sign(b.privateKey(), message, new Stream64(4));
        assertArrayEquals(fromJdk, fromBc);
        assertTrue(bc.mlDsa44Verify(a.publicKey(), message, fromJdk));
        assertTrue(jdk.mlDsa44Verify(b.publicKey(), message, fromBc));
        fromBc[0] ^= 1;
        assertFalse(jdk.mlDsa44Verify(a.publicKey(), message, fromBc));
        assertFalse(bc.mlDsa44Verify(a.publicKey(), message, fromBc));
    }

    private static ByteBuffer buffer(byte[] b, boolean direct) {
        ByteBuffer buf = direct ? ByteBuffer.allocateDirect(b.length) : ByteBuffer.allocate(b.length);
        return buf.put(b).flip();
    }

    private static byte[] bytes(ByteBuffer b) {
        byte[] out = new byte[b.remaining()];
        b.get(out);
        return out;
    }
}
