package io.zmux;

import io.zmux.control.SessionTarget;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;

import static io.zmux.control.CacheHostSupport.GUARD;
import static io.zmux.SessionTestSupport.await;
import static io.zmux.hosttest.HostContract.require;

/**
 * A session pair on the host clock whose peer-to-local direction can be held. A round trip is one ack-eliciting
 * write that the peer acknowledges at once; the acknowledgement stays in the carrier until the script moves the clock
 * and releases it, so the protocol's own RTT sample equals the virtual time it was held.
 */
public final class RttFixture implements AutoCloseable {
    /** Takes the peer's writes as sent but delivers them to the local session only when released, in order. */
    public static final class HeldDirection implements PipeWriter {
        private final PipeWriter lower;
        private final ArrayDeque<ByteBuffer> queue = new ArrayDeque<>();
        private CompletableFuture<Void> arrival = new CompletableFuture<>();
        private boolean holding, writing;

        HeldDirection(PipeWriter lower) { this.lower = lower; }

        synchronized void hold() {
            holding = true;
            arrival = new CompletableFuture<>();
        }

        /** Completes when a write has been taken into the hold. */
        synchronized CompletableFuture<Void> arrival() { return arrival; }

        void release() {
            synchronized (this) { holding = false; }
            pump();
        }

        @Override public void write(OutboundBatch batch, Completion done) {
            boolean direct;
            synchronized (this) {
                direct = !holding && queue.isEmpty() && !writing;
                if (direct) writing = true;
            }
            if (direct) {
                lower.write(batch, new Completion() {
                    @Override public void completed() {
                        finish();
                        done.completed();
                    }
                    @Override public void failed(Throwable cause) {
                        finish();
                        done.failed(cause);
                    }
                });
                return;
            }
            var bytes = ByteBuffer.allocate(batch.bytes());
            for (int i = 0; i < batch.segmentCount(); i++) bytes.put(batch.segment(i));
            bytes.flip();
            synchronized (this) {
                queue.add(bytes);
                if (holding) arrival.complete(null);
            }
            done.completed();
            pump();
        }

        private void pump() {
            ByteBuffer next;
            synchronized (this) {
                if (holding || writing || queue.isEmpty()) return;
                writing = true;
                next = queue.poll();
            }
            lower.write(OutboundBatch.of(next), new Completion() {
                @Override public void completed() { finish(); }
                @Override public void failed(Throwable cause) { finish(); }
            });
        }

        private void finish() {
            synchronized (this) { writing = false; }
            pump();
        }

        @Override public void close() { lower.close(); }
        @Override public void abort(Throwable cause) { lower.abort(cause); }
    }

    public final ManualClock clock;
    public final SessionTestSupport.Fixture fixture;
    public final HeldDirection wire;
    private ZmuxStream stream;

    public RttFixture(ManualClock clock, ZmuxConfig config, CarrierKind kind) throws Exception {
        this.clock = clock;
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        wire = new HeldDirection(pair[1].writer());
        fixture = new SessionTestSupport.Fixture(config, new PipeIo[] {pair[0].withCarrier(kind), pair[1].withHalves(pair[1].reader(), wire)});
    }

    public ZmuxSession session() { return fixture.client; }

    /** The identity of the latest current-RTT observation of an attachment; zero before the first. */
    public long rttIdentity(PipeId pipe) throws IOException {
        return session().membership().capacity().members().stream().flatMap(member -> member.paths().stream())
                .filter(path -> path.pipe().equals(pipe)).flatMap(path -> path.samples().stream())
                .filter(sample -> sample.field() == SessionTarget.QualityInput.Field.CURRENT_RTT)
                .mapToLong(CapacitySnapshot.QualitySample::identity).max().orElse(0);
    }

    /**
     * Moves the clock to at, which fires the acknowledgement delay the establishment of each fixture still owes, and
     * delivers those acknowledgements: afterwards the peers are idle and answer the next write at once.
     */
    public static void settle(ManualClock clock, long at, PipeId pipe, RttFixture... fixtures) throws Exception {
        var owed = new java.util.ArrayList<CompletableFuture<Void>>();
        for (var fixture : fixtures) {
            fixture.wire.hold();
            owed.add(fixture.wire.arrival());
        }
        clock.advance(at);
        for (var arrival : owed) {
            // A peer whose first record reached it after the advance owes its acknowledgement at a deadline later than
            // at: move to it when it is armed, instead of waiting for an advance the script does not make.
            long guard = System.nanoTime() + GUARD.toNanos();
            while (!arrival.isDone()) {
                clock.advanceWithin(ManualClock.ACK_DELAY_NANOS);
                try {
                    arrival.get(5, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException pending) {
                    require(System.nanoTime() < guard, "the establishment's acknowledgement was never held");
                }
            }
        }
        for (var fixture : fixtures) fixture.acknowledge(pipe);
    }

    /** Sends one ack-eliciting write at the current virtual time and waits until its acknowledgement is held. */
    public void send() throws Exception {
        if (stream == null) stream = session().openBi(Preamble.EMPTY);
        wire.hold();
        var arrival = wire.arrival();
        stream.write(new byte[] {1}, 0, 1);
        stream.flush();
        arrival.get(GUARD.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
    }

    /** Delivers the held acknowledgement at the current virtual time and waits for the resulting RTT observation. */
    public void acknowledge(PipeId pipe) throws Exception {
        long before = rttIdentity(pipe);
        wire.release();
        var sampled = new CompletableFuture<Void>();
        Thread.ofVirtual().start(() -> {
            try {
                await(session(), () -> rttIdentity(pipe) != before);
                sampled.complete(null);
            } catch (Exception | Error failure) {
                sampled.completeExceptionally(failure);
            }
        });
        try {
            sampled.get(GUARD.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.TimeoutException lost) {
            throw new AssertionError("no RTT observation after the acknowledgement: " + session().membership().capacity().members(), lost);
        }
    }

    @Override public void close() throws IOException {
        wire.release();
        fixture.close(clock);
    }
}
