package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Cancellation;
import io.zmux.CarrierOpener;
import io.zmux.Chunk;
import io.zmux.Directions;
import io.zmux.ManualClock;
import io.zmux.OpenRequest;
import io.zmux.PipeOptions;

import io.zmux.testutil.Watchdog;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.spi.AdapterPorts;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static io.zmux.hosttest.HostContract.require;

/** Fixtures shared by the controller host contract drivers: held openers, held carrier halves and an owner barrier. */
public final class CacheHostSupport {
    public static final Duration GUARD = Watchdog.DURATION;
    public static final List<AttachmentSpec> SEND = List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()));
    public static final List<AttachmentSpec> RECEIVE = List.of(new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()));

    private CacheHostSupport() {}

    public static <T> T get(CompletableFuture<T> future) throws Exception {
        return future.get(GUARD.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Moves the clock to target and waits for the work that depends on it. A timer armed concurrently with the
     * move, after its reading of the clock, is due without having fired; moving to the same target again fires it.
     */
    public static void advanceUntil(ManualClock clock, long target, CompletableFuture<?> done) throws Exception {
        long guard = System.nanoTime() + GUARD.toNanos();
        while (!done.isDone()) {
            clock.advance(target);
            try {
                done.get(5, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.TimeoutException pending) {
                require(System.nanoTime() < guard, "work due at the virtual deadline did not run");
            }
        }
        get(done);
    }

    /**
     * Waits for the future while the clock moves to each delay deadline that a session arms after the script's last
     * move: an acknowledgement whose delay began then would otherwise wait for an advance that never comes.
     */
    public static <T> T awaitPumped(ManualClock clock, CompletableFuture<T> future) throws Exception {
        long guard = System.nanoTime() + GUARD.toNanos();
        while (!future.isDone()) {
            clock.advanceWithin(ManualClock.ACK_DELAY_NANOS);
            try {
                future.get(5, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.TimeoutException pending) {
                require(System.nanoTime() < guard, "work waiting on a delay deadline did not run");
            }
        }
        return get(future);
    }

    /** A host opener that records its request and returns only when the script releases it. */
    static final class HeldOpener implements CarrierOpener {
        final CompletableFuture<OpenRequest> entered = new CompletableFuture<>();
        final CompletableFuture<Cancellation> setup = new CompletableFuture<>();
        private final CompletableFuture<Opened> released = new CompletableFuture<>();
        private final AtomicInteger calls = new AtomicInteger();

        @Override public Opened open(OpenRequest request) {
            var cancellation = request.setup();
            calls.incrementAndGet();
            setup.complete(cancellation);
            entered.complete(request);
            return released.join();
        }

        int calls() { return calls.get(); }
        boolean released() { return released.isDone(); }
        void release(PipeIo... carriers) { released.complete(new Opened(List.of(carriers))); }
        void fail(Throwable failure) { released.complete(new Opened(List.of(), failure)); }
    }

    /** Takes every write as sent but delivers the ones after the first n to the carrier only when released. */
    static final class HeldWriter implements PipeWriter {
        private final PipeWriter lower;
        private final int free;
        private final AtomicInteger writes = new AtomicInteger();
        private final CompletableFuture<Void> requested = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        public HeldWriter(PipeWriter lower, int free) {
            this.lower = lower;
            this.free = free;
        }

        /** Completes when the first held write was offered by the session. */
        CompletableFuture<Void> requested() { return requested; }
        void release() { release.complete(null); }

        @Override public void write(OutboundBatch batch, Completion done) {
            if (writes.incrementAndGet() <= free) {
                lower.write(batch, done);
                return;
            }
            var bytes = ByteBuffer.allocate(batch.bytes());
            for (int i = 0; i < batch.segmentCount(); i++) bytes.put(batch.segment(i));
            bytes.flip();
            requested.complete(null);
            release.thenRun(() -> lower.write(OutboundBatch.of(bytes), done));
        }

        @Override public void close() { lower.close(); }
        @Override public void abort(Throwable cause) { lower.abort(cause); }
    }

    /**
     * Holds what the carrier's reader has read until the script releases it, in order: bytes the transport already
     * returned that the session has not been handed yet. {@code edit} changes the bytes of every delivery.
     */
    static final class HeldReader implements PipeReader {
        private final PipeReader lower;
        private final UnaryOperator<byte[]> edit;
        private final CompletableFuture<Void> arrived = new CompletableFuture<>();
        private final List<Runnable> held = new ArrayList<>();
        private boolean open;

        public HeldReader(PipeReader lower) { this(lower, bytes -> bytes); }

        public HeldReader(PipeReader lower, UnaryOperator<byte[]> edit) {
            this.lower = lower;
            this.edit = edit;
        }

        /** Completes when the first bytes were read and held. */
        CompletableFuture<Void> arrived() { return arrived; }

        /** Hands every held delivery to the session, and later ones as they come. */
        synchronized void release() {
            open = true;
            held.forEach(Runnable::run);
            held.clear();
        }

        private synchronized void deliver(Runnable delivery) {
            if (open) {
                delivery.run();
                return;
            }
            held.add(delivery);
            arrived.complete(null);
        }

        @Override public void start(Sink sink) {
            lower.start(new Sink() {
                @Override public void onChunk(Chunk chunk, Runnable consumed) {
                    deliver(() -> {
                        var bytes = edit.apply(chunk.copy());
                        chunk.close();
                        sink.onChunk(Chunk.of(ByteBuffer.wrap(bytes)), consumed);
                    });
                }

                @Override public void onEnd() { deliver(sink::onEnd); }
                @Override public void onError(Throwable cause) { deliver(() -> sink.onError(cause)); }
            });
        }

        @Override public void close() { lower.close(); }
    }

    /** A writer that counts how often the session ended it, and lets the script wait for the first end. */
    static final class CountedWriter implements PipeWriter, AdapterPorts.ReleasingHalf {
        private final PipeWriter lower;
        private final AtomicInteger ends = new AtomicInteger();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();

        CountedWriter(PipeWriter lower) { this.lower = lower; }

        int ends() { return ends.get(); }
        CompletableFuture<Void> ended() { return ended; }

        @Override public void write(OutboundBatch batch, Completion done) { lower.write(batch, done); }

        @Override public void close() {
            ends.incrementAndGet();
            lower.close();
            ended.complete(null);
        }

        @Override public void abort(Throwable cause) {
            ends.incrementAndGet();
            lower.abort(cause);
            ended.complete(null);
        }

        @Override public CompletionStage<Void> released() { return AdapterPorts.releasedHalf(lower); }
    }
}
