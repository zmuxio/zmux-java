package io.zmux.seal;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.zmux.Chunk;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** What a handshake holds of its carrier goes when it fails, and so does what arrives after. */
class HandshakeIoTest {
    @Test void failClosesWhatIsHeldAndWhatArrives() throws Exception {
        AtomicInteger released = new AtomicInteger(), consumed = new AtomicInteger();
        PipeReader.Sink[] sink = new PipeReader.Sink[1];
        PipeReader r = new PipeReader() {
            @Override public void start(Sink s) { sink[0] = s; }
            @Override public void close() {}
        };
        PipeWriter w = new PipeWriter() {
            @Override public void write(OutboundBatch batch, Completion done) { done.completed(); }
            @Override public void close() {}
            @Override public void abort(Throwable cause) {}
        };
        HandshakeIo io = new HandshakeIo(PipeIo.of(r, w).withLabel("test"));
        for (int i = 0; i < 2; i++) sink[0].onChunk(Chunk.of(ByteBuffer.allocate(8), released::incrementAndGet), consumed::incrementAndGet);
        io.fail();
        assertEquals(2, released.get());
        assertEquals(2, consumed.get());
        sink[0].onChunk(Chunk.of(ByteBuffer.allocate(8), released::incrementAndGet), consumed::incrementAndGet);
        assertEquals(3, released.get(), "a failed handshake closes what still arrives");
        assertEquals(3, consumed.get());
    }

    @Test void closingTheRestBeforeItIsStartedClosesWhatIsHeld() throws Exception {
        AtomicInteger released = new AtomicInteger(), consumed = new AtomicInteger(), carrierClosed = new AtomicInteger();
        PipeReader.Sink[] sink = new PipeReader.Sink[1];
        PipeReader r = new PipeReader() {
            @Override public void start(Sink s) { sink[0] = s; }
            @Override public void close() { carrierClosed.incrementAndGet(); }
        };
        PipeWriter w = new PipeWriter() {
            @Override public void write(OutboundBatch batch, Completion done) { done.completed(); }
            @Override public void close() {}
            @Override public void abort(Throwable cause) {}
        };
        HandshakeIo io = new HandshakeIo(PipeIo.of(r, w).withLabel("test"));
        PipeIo rest = io.rest(null);
        // Records the peer sent right behind its reply, held for a session that never takes them.
        for (int i = 0; i < 2; i++) sink[0].onChunk(Chunk.of(ByteBuffer.allocate(8), released::incrementAndGet), consumed::incrementAndGet);
        rest.reader().close();
        assertEquals(2, released.get());
        assertEquals(2, consumed.get());
        assertEquals(1, carrierClosed.get());
    }

    /** The callbacks of a carrier and of a sink may meet a delivery on another thread. */
    @Test void callbacksRunWhileTheCarrierDelivers() throws Exception {
        for (boolean failed : new boolean[] {true, false}) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var sink = new PipeReader.Sink[1];
            var io = new HandshakeIo(PipeIo.of(new PipeReader() {
                @Override public void start(Sink s) { sink[0] = s; }
                @Override public void close() {}
            }, pair[0].writer()));
            Runnable delivery = () -> assertDoesNotThrow(() ->
                    CompletableFuture.runAsync(sink[0]::onEnd, Thread::startVirtualThread).get(5, TimeUnit.SECONDS));
            var events = new ArrayList<String>();
            if (failed) {
                sink[0].onChunk(Chunk.of(ByteBuffer.allocate(8)), () -> { delivery.run(); events.add("consumed"); });
                io.fail();
                assertEquals(List.of("consumed"), events);
                continue;
            }
            sink[0].onChunk(Chunk.of(ByteBuffer.allocate(8)), () -> {});
            io.rest(null).reader().start(new PipeReader.Sink() {
                @Override public void onChunk(Chunk chunk, Runnable consumed) {
                    delivery.run();
                    chunk.close();
                    events.add("chunk");
                }
                @Override public void onEnd() { events.add("end"); }
                @Override public void onError(Throwable cause) { events.add("error"); }
            });
            assertEquals(List.of("chunk", "end"), events);
        }
    }
}
