package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeChannel;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Time;
import io.zmux.internal.join.RecordProtection;
import io.zmux.internal.join.Suite;
import io.zmux.internal.loop.PipeIoAccess;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.seal.Seal;
import io.zmux.seal.ServerConfig;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Scripted carriers exercise bootstrap and both listener entry points without automatically returning PIPE_ACK. */
public final class FirstRttAdmissionContract {
    private FirstRttAdmissionContract() {}

    private record AdmissionPoint(ZmuxSession session, ZmuxPipe pipe) {}

    public static void run(List<Map<String, Object>> steps) throws Exception {
        String entry = (String) steps.getFirst().get("action");
        var clock = new SpliceHooksTest.ManualClock();
        try (EventLoops loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            ZmuxConfig cfg = ZmuxConfig.builder().eventLoops(loops).clockDomain(clock.domain()).noHandshakeTimeout().build();
            PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            if ("secure_establish_and_start".equals(entry)) secure(steps, clock, cfg, workers, pair);
            else admit(steps, clock, cfg, workers, pair, entry);
        }
    }

    private static void secure(List<Map<String, Object>> steps, SpliceHooksTest.ManualClock clock,
                               ZmuxConfig cfg, ExecutorService workers, PipeIo[] pair) throws Exception {
        var server = Seal.server(ServerConfig.builder(SealTest.gate(null), SealTest.NODE).build());
        var inbound = server.transform(pair[1], new InboundTransform.Context(JoinHint.inBand(null), Optional.empty(),
                new Admission.Deadline(Long.MAX_VALUE), InboundTransform.Presenter.NONE)).toCompletableFuture();
        var secured = Seal.establish(pair[0], SealTest.client().noHandshakeTimeout().build()).get(5, TimeUnit.SECONDS);
        try (var peer = new Peer(inbound.get(5, TimeUnit.SECONDS))) {
            var opening = workers.submit(() -> Zmux.open(secured, Role.CLIENT, cfg));
            parameters(peer);
            long initial = readParameters(peer);
            try (var session = opening.get(5, TimeUnit.SECONDS)) {
                var pipe = session.pipe(0);
                assertNotNull(pipe);
                assertEquals(0, pipe.id().value());
                verify(steps, clock, session, pipe, peer, initial);
            }
        }
    }

    private static void admit(List<Map<String, Object>> steps, SpliceHooksTest.ManualClock clock,
                              ZmuxConfig cfg, ExecutorService workers, PipeIo[] pair, String entry) throws Exception {
        var callbacks = new AtomicInteger();
        var attached = new CompletableFuture<AdmissionPoint>();
        var hint = JoinHint.inBand(null);
        try (var listener = Zmux.listener(ListenerConfig.builder().session(cfg).onPipeAttached((session, pipe) -> {
            callbacks.incrementAndGet();
            attached.complete(new AdmissionPoint(session, pipe));
        }).build()); var peer = new Peer(pair[0])) {
            var admission = workers.submit(() -> {
                if ("admit_via_handle_pipe".equals(entry)) listener.handlePipe(pair[1], hint);
                else listener.adapter().handle(pair[1], hint).awaitSetup();
                return null;
            });
            parameters(peer);
            long initial = readParameters(peer);
            try (var session = listener.accept(Duration.ofSeconds(5))) {
                admission.get(5, TimeUnit.SECONDS);
                var point = attached.get(5, TimeUnit.SECONDS);
                assertSame(session, point.session());
                verify(steps, clock, session, point.pipe(), peer, initial);
                assertEquals(1, callbacks.get());
            }
        }
    }

    private static void verify(List<Map<String, Object>> steps, SpliceHooksTest.ManualClock clock, ZmuxSession session,
                               ZmuxPipe pipe, Peer peer, long initialPosition) throws Exception {
        // The handle returned by admission and the session's lookup retain the same first result.
        var lookup = session.pipe(pipe.id().value());
        assertNotNull(lookup);
        assertEquals(session.pipes().getFirst().id(), lookup.id());
        var wait = pipe.waitFirstRtt().toCompletableFuture();
        var independent = lookup.waitFirstRtt().toCompletableFuture();
        assertNotSame(wait, independent);
        assertFalse(wait.isDone());
        assertFalse(independent.isDone());

        try (var stream = session.openStream()) {
            stream.write(new byte[]{17});
            long pos = initialPosition;
            boolean streamWritten = false;
            FrameDecoder decoder = new FrameDecoder();
            var f = new Frame();
            while (!streamWritten) {
                var bytes = peer.record();
                pos += VarInt.length(bytes.remaining()) + bytes.remaining();
                for (int at = 0; at < bytes.limit(); ) {
                    at += decoder.decode(bytes, at, bytes.limit(), f);
                    streamWritten |= f.kind == FrameKind.STREAM;
                }
            }
            long at = steps.stream().filter(s -> "advance".equals(s.get("op"))).mapToLong(
                    s -> ((Number) s.get("at_us")).longValue()).findFirst().orElseThrow();
            clock.advance(Duration.ofNanos(at * Time.MICROSECOND));
            var ack = ByteBuffer.allocate(32);
            FrameEncoder.pipeAckHeader(ack, 1);
            FrameEncoder.ackEntry(ack, 0, 0, pos, 0);
            peer.write(ack.flip());
            wait.get(5, TimeUnit.SECONDS);
            independent.get(5, TimeUnit.SECONDS);
            pipe.waitFirstRtt().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static long readParameters(Peer peer) throws Exception {
        if (peer.protection != null) {
            int size = peer.record().remaining();
            return (long) VarInt.length(size) + size;
        }
        int size = peer.channel.read(ByteBuffer.allocate(65536));
        assertTrue(size > 0);
        return size;
    }

    private static void parameters(Peer peer) throws Exception {
        var tp = CoreConfig.defaults().local();
        tp.present &= ~TransportParams.ACK_TIME;
        byte[] block = tp.toBytes();
        var bytes = ByteBuffer.allocate(block.length + 16);
        FrameEncoder.transportParameters(bytes, block);
        peer.write(bytes.flip());
    }

    private static final class Peer implements AutoCloseable {
        final PipeChannel channel;
        final RecordProtection protection;

        Peer(PipeIo io) {
            channel = PipeChannel.of(io);
            protection = PipeIoAccess.get().records(io);
        }

        void write(ByteBuffer body) throws Exception {
            if (protection != null) {
                int size = body.remaining() + Suite.TAG_LEN;
                var sealed = ByteBuffer.allocate(2 + size).putShort((short) size);
                assertEquals(size, protection.seal(body, sealed.slice()));
                channel.write(sealed.position(2 + size).flip());
            } else {
                var b = ByteBuffer.allocate(8 + body.remaining());
                VarInt.put(b, body.remaining());
                channel.write(b.put(body).flip());
            }
        }

        ByteBuffer record() throws Exception {
            if (protection != null) {
                var header = ByteBuffer.allocate(2);
                fill(header);
                var sealed = ByteBuffer.allocate(Short.toUnsignedInt(header.getShort(0)));
                fill(sealed);
                var plain = ByteBuffer.allocate(sealed.position() - Suite.TAG_LEN);
                int size = protection.open(sealed.flip(), plain);
                return plain.limit(size).position(0);
            }
            var head = ByteBuffer.allocate(8).limit(1);
            fill(head);
            head.limit(VarInt.lengthOf(head.get(0)));
            fill(head);
            int length = (int) VarInt.get(head, 0, head.position());
            var body = ByteBuffer.allocate(length);
            fill(body);
            return body.flip();
        }

        private void fill(ByteBuffer out) throws Exception {
            while (out.hasRemaining()) if (channel.read(out) < 0) throw new EOFException();
        }

        @Override public void close() { channel.close(); }
    }
}
