package io.zmux.seal;

import io.zmux.RecordMode;
import io.zmux.carrier.Framing;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.join.Mode;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

/** Sans-IO helpers for tests that record or supply Establish handshake messages. */
public final class SealTestAccess {
    private SealTestAccess() {}

    /** The padding value length in a recorded, unbound PSK Hello on a byte stream. */
    public static int recordedHelloPaddingLength(byte[] wire, HandlePsk key, StaticKey node)
            throws SecureCarrierException {
        var hello = EstablishHello.parseExact(wire, 0, wire.length, io.zmux.internal.join.Framing.STREAM);
        var responder = new Handshake(hello.profile(), hello.mode(), false, hello.handle(), key.psk(),
                null, node, StaticKey::generate);
        return responder.readMessage(hello.message()).padding();
    }

    /** A fresh client for an exchange over a test carrier. */
    public static byte[] exchange(Profile profile, HandlePsk hp, StaticKey server, String failure,
                                  java.util.function.Function<byte[], byte[]> reply, java.util.function.Consumer<byte[]> send)
            throws Exception {
        var peer = EstablishClient.create(profile, Mode.TRUSTED, io.zmux.internal.join.Framing.STREAM,
                profile.isPskBased() ? hp.handle() : null, profile.isPskBased() ? hp.psk() : null, null, StaticKey.generate());
        byte[] wire = reply.apply(peer.writeHello(EstablishPayload.padding(0, false)));
        peer.readReply(wire, 0, wire.length);
        peer.verify(new PinAnchor(KeyId.of(KeyAlg.X25519, server.publicKey())), null, false);
        var credential = "proof".equals(failure) ? new Credential(7, new byte[]{1}) : null;
        byte[] finish = peer.writeFinish(new EstablishPayload(credential, null, null, 0), null);
        if ("finish".equals(failure)) finish[finish.length - 1] ^= 1;
        send.accept(finish);
        return peer.heldFirstBytes();
    }

    private static EstablishClient client;
    private static Established done;

    /** Runs messages 1 and 2 over ch: the pipe input for what follows them. */
    public static synchronized PipeIo handshakeUpToFinish(SocketChannel ch) throws Exception {
        done = null;
        byte[] secret = new byte[32];
        HandlePsk hp = HandlePsk.derive(secret, "test".getBytes(java.nio.charset.StandardCharsets.UTF_8), null);
        client = EstablishClient.create(Profile.XXHFS_PSK0_AES, Mode.TRUSTED, io.zmux.internal.join.Framing.STREAM, hp.handle(), hp.psk(), null, StaticKey.generate());
        var hello = EstablishPayload.padding(0, false);
        ByteBuffer wire = ByteBuffer.wrap(client.writeHello(hello));
        while (wire.hasRemaining()) ch.write(wire);
        ByteBuffer b = ByteBuffer.allocate(4096);
        while (true) {
            if (ch.read(b) < 0) throw new java.io.EOFException();
            try {
                client.readReply(b.array(), 0, b.position());
                break;
            } catch (io.zmux.seal.SecureCarrierException e) {
                if (e.kind() != io.zmux.seal.SecureCarrierException.Kind.INCOMPLETE) throw e;
            }
        }
        client.trustPskOnly(null);
        return PipeChannel.pipe(ch, ch, Framing.BYTE_STREAM, 1 << 16);
    }

    /** The carrier first bytes of the message 2 that {@link #handshakeUpToFinish} read: held until message 3. */
    public static synchronized byte[] heldFirstBytes() { return client.heldFirstBytes(); }

    /**
     * Messages 1 and 2 of Profile 4 (XXhfs, no pre-shared key) over ch, Trusted: the carrier first
     * bytes message 2 carried, which that Profile does not know there (secure-carrier 6.3).
     */
    public static byte[] profileFourReplyFirstBytes(SocketChannel ch) throws Exception {
        var c = EstablishClient.create(Profile.XXHFS_AES, Mode.TRUSTED, io.zmux.internal.join.Framing.STREAM, null, null, null, StaticKey.generate());
        ch.write(ByteBuffer.wrap(c.writeHello(EstablishPayload.padding(0, false))));
        ByteBuffer b = ByteBuffer.allocate(8192);
        while (true) {
            if (ch.read(b) < 0) throw new java.io.EOFException();
            try {
                c.readReply(b.array(), 0, b.position());
                return c.heldFirstBytes();
            } catch (SecureCarrierException e) {
                if (e.kind() != SecureCarrierException.Kind.INCOMPLETE) throw e;
            }
        }
    }

    /** Message 3 with first as its carrier first bytes. */
    public static synchronized void finishWith(SocketChannel ch, byte[] first) throws Exception {
        ByteBuffer m = ByteBuffer.wrap(client.writeFinish(new EstablishPayload(null, null, first, 0), null));
        while (m.hasRemaining()) ch.write(m);
        done = client.finish();
    }

    /** The carrier as a Trusted secure first pipe; its exporter becomes readable with message 3's finish. */
    public static synchronized PipeIo established(PipeIo p) throws Exception {
        PipeIo.Exporter e = (label, context, n) -> {
            try {
                synchronized (SealTestAccess.class) {
                    return done == null ? null : done.export(label, context, n);
                }
            } catch (Exception notYet) {
                return null;
            }
        };
        byte[] held = done == null ? client.heldFirstBytes() : done.firstBytes();
        PipeIo in = held == null ? p : p.withHalves(new io.zmux.carrier.PipeReader() {
            // The server's carrier first bytes of message 2 come before the carrier's later bytes.
            @Override public void start(Sink s) {
                s.onLent(ByteBuffer.wrap(held), () -> {});
                p.reader().start(s);
            }
            @Override public void close() { p.reader().close(); }
        }, p.writer());
        return io.zmux.internal.loop.PipeIoAccess.get().withEstablished(in, RecordMode.TRUSTED, e, null, null);
    }
}
