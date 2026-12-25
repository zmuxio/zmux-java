package io.zmux.internal.core;

import io.zmux.EventLoops;
import io.zmux.SessionClosedException;
import io.zmux.SessionError;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PlainQmuxResumption;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(12)
class PlainQmuxResumptionTest {
    private static final byte[] PAYLOAD = "plain".getBytes(StandardCharsets.US_ASCII);
    private static final TransportParams LIMITS = plain();

    @Test void acceptedEarlyStreamStaysOnTheFirstFlight() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var wire = new Carrier();
            try (var session = Zmux.startEarly(wire.pipe(), ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build());
                 var stream = session.openBi(io.zmux.Preamble.EMPTY)) {
                stream.write(PAYLOAD);
                stream.finish();
                wire.readStream();
                assertFalse(wire.reader.isDone());

                wire.verdict.complete(true);
                wire.feed(LIMITS);
                session.awaitEstablished(Duration.ofSeconds(4));
                assertArrayEquals(LIMITS.toBytes(), session.security().rememberedParameters().orElseThrow());
                assertFalse(wire.restarting.isDone());
                assertEquals(PAYLOAD.length, stream.stats().bytesSent());
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aFailedCarrierHandshakeIsTheCauseOfTheSessionsEnd(boolean restart) throws Exception {
        try (var loops = EventLoops.create(1)) {
            var wire = new Carrier();
            var failure = new java.io.IOException("text of the carrier");
            try (var session = Zmux.startEarly(wire.pipe(), ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build())) {
                if (restart) {
                    wire.verdict.complete(false);
                    wire.restarting.get(4, TimeUnit.SECONDS);
                    wire.restarted.completeExceptionally(failure);
                } else wire.verdict.completeExceptionally(failure);
                var closed = assertThrows(io.zmux.SessionClosedException.class, () -> session.awaitEstablished(Duration.ofSeconds(4)));
                assertSame(failure, assertInstanceOf(io.zmux.SessionError.HandshakeFailed.class, closed.error()).carrierError());
                assertSame(failure, closed.getCause());
                assertEquals("carrier handshake failed", closed.getMessage());
            }
        }
    }

    @Test void rejectionRestartsParametersThenReissuesDataAndFin() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var wire = new Carrier();
            wire.holdEarlyFin = true;
            try (var session = Zmux.startEarly(wire.pipe(), ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build());
                 var stream = session.openBi(io.zmux.Preamble.EMPTY)) {
                stream.write(PAYLOAD);
                stream.finish();
                wire.readStream();

                wire.verdict.complete(false);
                assertTrue(session.security().rememberedParameters().isEmpty());
                assertFalse(wire.restarting.isDone());
                wire.releaseEarlyFin.complete(null);
                wire.restarting.get(4, TimeUnit.SECONDS);
                assertFalse(wire.reader.isDone());
                wire.restarted.complete(null);

                assertEquals(FrameKind.TRANSPORT_PARAMETERS, wire.next().kind);
                assertNull(session.security().rememberedParameters().orElse(null));
                wire.feed(LIMITS);
                wire.readStream();
                assertEquals(PAYLOAD.length, stream.stats().bytesSent());
            }
        }
    }

    @Test void acceptedEarlyStreamCannotEstablishWithZmuxParameters() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var wire = new Carrier();
            try (var session = Zmux.startEarly(wire.pipe(), ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build());
                 var stream = session.openBi(io.zmux.Preamble.EMPTY)) {
                stream.write(PAYLOAD);
                stream.finish();
                wire.readStream();
                wire.verdict.complete(true);
                var incompatible = LIMITS.copy();
                incompatible.present |= TransportParams.FAMILY;
                wire.feed(incompatible);
                var closed = assertThrows(SessionClosedException.class, () -> session.awaitEstablished(Duration.ofSeconds(4)));
                var error = assertInstanceOf(SessionError.TransportClosed.class, closed.error());
                assertEquals(TransportError.TRANSPORT_PARAMETER_ERROR, error.code());
            }
        }
    }

    private static TransportParams plain() {
        var p = new TransportParams();
        p.present = TransportParams.MAX_DATA | TransportParams.BIDI_LOCAL | TransportParams.BIDI_REMOTE
                | TransportParams.STREAMS_BIDI;
        p.initialMaxData = 8192;
        p.maxStreamDataBidiLocal = 2048;
        p.maxStreamDataBidiRemote = 2048;
        p.maxStreamsBidi = 4;
        return p;
    }

    private static final class Carrier implements PlainQmuxResumption {
        private boolean holdEarlyFin;
        private final CompletableFuture<Void> releaseEarlyFin = new CompletableFuture<>();
        private final CompletableFuture<Boolean> verdict = new CompletableFuture<>();
        private final CompletableFuture<Void> restarting = new CompletableFuture<>();
        private final CompletableFuture<Void> restarted = new CompletableFuture<>();
        private final CompletableFuture<PipeReader.Sink> reader = new CompletableFuture<>();
        private final LinkedBlockingQueue<Frame> sent = new LinkedBlockingQueue<>();

        PipeIo pipe() {
            return PipeIo.of(new PipeReader() {
                @Override public void start(Sink sink) { reader.complete(sink); }
                @Override public void close() { }
            }, this);
        }

        @Override public byte[] rememberedParameters() { return LIMITS.toBytes(); }
        @Override public CompletableFuture<Boolean> accepted() { return verdict; }
        @Override public CompletableFuture<Void> restart() {
            restarting.complete(null);
            return restarted;
        }

        @Override public void write(OutboundBatch batch, Completion completion) {
            var bytes = ByteBuffer.allocate(batch.bytes());
            for (int i = 0; i < batch.segmentCount(); i++) bytes.put(batch.segment(i));
            bytes.flip();
            try {
                var decoder = new FrameDecoder();
                int pos = 0;
                boolean fin = false;
                while (pos < bytes.limit()) {
                    long size = VarInt.get(bytes, pos, bytes.limit());
                    pos += VarInt.lengthOf(bytes.get(pos));
                    int end = pos + Math.toIntExact(size);
                    while (pos < end) {
                        var frame = new Frame();
                        pos += decoder.decode(bytes, pos, end, frame);
                        fin |= frame.kind == FrameKind.STREAM && frame.fin;
                        sent.add(frame);
                    }
                }
                if (fin && holdEarlyFin) {
                    holdEarlyFin = false;
                    releaseEarlyFin.thenRun(completion::completed);
                } else completion.completed();
            } catch (io.zmux.internal.wire.WireException failure) {
                completion.failed(failure);
            }
        }

        @Override public void close() { }

        Frame next() throws InterruptedException {
            var frame = sent.poll(4, TimeUnit.SECONDS);
            assertNotNull(frame, "timed out waiting for a frame");
            return frame;
        }

        void readStream() throws InterruptedException {
            var payload = new java.io.ByteArrayOutputStream();
            while (true) {
                var frame = next();
                if (frame.kind != FrameKind.STREAM) continue;
                assertEquals(0, frame.streamId);
                payload.writeBytes(frame.dataBytes());
                if (frame.fin) break;
            }
            assertArrayEquals(PAYLOAD, payload.toByteArray());
        }

        void feed(TransportParams p) throws Exception {
            var tp = p.toBytes();
            var body = ByteBuffer.allocate(tp.length + 16);
            FrameEncoder.transportParameters(body, tp);
            int size = body.position();
            var record = ByteBuffer.allocate(VarInt.length(size) + size);
            VarInt.put(record, size);
            record.put(body.flip()).flip();
            reader.get(4, TimeUnit.SECONDS).onLent(record, () -> {});
        }
    }
}
