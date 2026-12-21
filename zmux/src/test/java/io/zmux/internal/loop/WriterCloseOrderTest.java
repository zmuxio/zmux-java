package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** PipeWriter: a graceful close may be followed by one abort, never preceded by it. */
@Timeout(15)
class WriterCloseOrderTest {
    @Test void anAbortBeforeTheGracefulCloseBeginsReplacesIt() throws Exception {
        var loop = new EventLoop("close-order", true, BufferPool.DEFAULT_IDLE_BYTES);
        var closes = new AtomicInteger();
        var aborts = new AtomicInteger();
        var aborted = new CompletableFuture<Void>();
        PipeWriter writer = new PipeWriter() {
            @Override public void write(io.zmux.carrier.OutboundBatch bytes, Completion done) { done.completed(); }
            @Override public void close() { closes.incrementAndGet(); }
            @Override public void abort(Throwable cause) { aborts.incrementAndGet(); aborted.complete(null); }
        };
        var gate = new CompletableFuture<Void>();
        var ran = new CompletableFuture<Void>();
        try {
            ExternalTransportTest.run(loop, () -> {
                var carrier = new ExternalTransport(loop, PipeIo.of(PipeIo.NO_READER, writer));
                // Hold the closing thread before it reaches the writer.
                carrier.closerThread = task -> Thread.ofVirtual().unstarted(() -> {
                    gate.join();
                    try { task.run(); } finally { ran.complete(null); }
                });
                var escalate = carrier.closeEscalation();
                carrier.shutdownOutput();
                escalate.accept(new java.io.IOException("linger deadline"));
            });
            gate.complete(null);
            ran.get(5, TimeUnit.SECONDS);
            aborted.get(5, TimeUnit.SECONDS);
            assertEquals(1, aborts.get());
            assertEquals(0, closes.get(), "closed after the abort");
        } finally {
            gate.complete(null);
            loop.close();
        }
    }
}
