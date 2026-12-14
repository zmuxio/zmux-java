package io.zmux.internal.platform;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;

/**
 * One AEAD key of a Suite, reused across messages: {@link #setKey}, then per message {@link #start} and one
 * {@code doFinal}. A failed authentication is {@link javax.crypto.AEADBadTagException}. Not thread-safe.
 */
public interface AeadCipher {
    void setKey(byte[] key);

    /** Starts a message with a 12-byte nonce and its associated data (null or empty for none). */
    void start(boolean encrypt, byte[] nonce, byte[] ad) throws GeneralSecurityException;

    byte[] doFinal(byte[] in, int off, int len) throws GeneralSecurityException;

    /** Seals or opens in's remaining bytes into out; the bytes written. */
    int doFinal(ByteBuffer in, ByteBuffer out) throws GeneralSecurityException;
}
