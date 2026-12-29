package io.zmux.carrier;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.Chunk;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class MemoryPipeTest {
    /** Runs action on another thread and waits for it, as a callback whose carrier is used elsewhere at the same time. */
    static void elsewhere(Runnable action) {
        assertDoesNotThrow(() -> CompletableFuture.runAsync(action, Thread::startVirtualThread).get(5, TimeUnit.SECONDS));
    }

    private static PipeWriter.Completion completion(List<String> events, Runnable completed) {
        return new PipeWriter.Completion() {
            @Override public void completed() { completed.run(); events.add("completed"); }
            @Override public void failed(Throwable cause) { events.add("failed"); }
        };
    }

    private static PipeReader.Sink sink(List<String> events, Runnable delivered) {
        return new PipeReader.Sink() {
            @Override public void onChunk(Chunk chunk, Runnable consumed) {
                delivered.run();
                events.add("chunk");
                chunk.close();
                consumed.run();
            }
            @Override public void onEnd() { events.add("end"); }
            @Override public void onError(Throwable cause) { events.add("error"); }
        };
    }

    @Test void theWriterClosesWhileTheReaderReleasesItsWrites() {
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        var writer = pair[0].writer();
        var events = new ArrayList<String>();
        writer.write(OutboundBatch.of(ByteBuffer.allocate(1)), completion(events, () -> elsewhere(writer::close)));
        pair[1].reader().close();
        assertEquals(List.of("completed"), events);
    }

    @Test void theWriterClosesDuringADelivery() {
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        var writer = pair[0].writer();
        var events = new ArrayList<String>();
        pair[1].reader().start(sink(events, () -> elsewhere(writer::close)));
        writer.write(OutboundBatch.of(ByteBuffer.allocate(1)), completion(events, () -> {}));
        assertEquals(List.of("chunk", "completed", "end"), events);
    }

    @Test void nothingFollowsAnAbort() {
        var pair = MemoryPipe.pair(Framing.MESSAGES);
        var writer = pair[0].writer();
        var events = new ArrayList<String>();
        writer.write(OutboundBatch.of(ByteBuffer.allocate(1), ByteBuffer.allocate(1)), completion(events, () -> {}));
        writer.abort(null);
        writer.write(OutboundBatch.of(ByteBuffer.allocate(1)), completion(events, () -> {}));
        assertEquals(List.of("failed", "failed"), events);
        pair[1].reader().start(sink(events, () -> {}));
        assertEquals(List.of("failed", "failed", "chunk", "chunk", "error"), events);
    }
}
