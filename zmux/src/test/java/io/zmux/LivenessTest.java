package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.wire.FrameType;
import io.zmux.internal.wire.VarInt;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The first liveness record of a newly joined carrier. */
@Timeout(60)
class LivenessTest {
    static ZmuxConfig.Builder multipath(ZmuxConfig.Builder b) {
        return b
                .multipath(b.multipath().toBuilder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                .scheduling(Scheduling.builder().noProbation().build());
    }

    /** Records what a session writes to one carrier. */
    static final class Recorder implements PipeWriter {
        final PipeWriter inner;
        final java.util.concurrent.LinkedBlockingQueue<byte[]> writes = new java.util.concurrent.LinkedBlockingQueue<>();
        final java.util.concurrent.CompletableFuture<Void> wrote = new java.util.concurrent.CompletableFuture<>();
        Recorder(PipeWriter inner) { this.inner = inner; }
        @Override public void write(io.zmux.carrier.OutboundBatch data, Completion done) {
            ByteArrayOutputStream one = new ByteArrayOutputStream();
            for (ByteBuffer b : data.segments(new ByteBuffer[data.segmentCount()])) {
                var d = b.duplicate(); byte[] a = new byte[d.remaining()]; d.get(a); one.writeBytes(a);
            }
            writes.add(one.toByteArray());
            wrote.complete(null);
            inner.write(data, done);
        }
        @Override public void close() { inner.close(); }
        @Override public void abort(Throwable cause) { inner.abort(cause); }
        /**
         * The first record after the Join's Reply, which is one write. The listener may write the parameters of the
         * session the carrier would start before it reads the Hello (SPEC.md Section 6.1 rule 4); they then come
         * first, as one write of their own.
         */
        byte[] firstRecord() throws InterruptedException {
            byte[] reply = writes.take();
            if (startsWithParameters(reply)) reply = writes.take();
            assertEquals(io.zmux.internal.join.Frames.REPLY_TYPE, reply[0], "the Join's Reply");
            byte[] b = writes.take();
            long n = VarInt.get(ByteBuffer.wrap(b), 0, b.length);
            int start = VarInt.lengthOf(b[0]);
            return start + n > b.length ? null : Arrays.copyOfRange(b, start, (int) (start + n));
        }
    }

    static boolean startsWithParameters(byte[] record) {
        int at = VarInt.lengthOf(record[0]);
        byte[] tp = type(FrameType.TRANSPORT_PARAMETERS);
        return record.length >= at + tp.length && Arrays.equals(tp, Arrays.copyOfRange(record, at, at + tp.length));
    }

    /** Holds the first write until {@code first} completes: the Hello reaches the listener after its parameters. */
    static PipeWriter after(java.util.concurrent.CompletableFuture<?> first, PipeWriter inner) {
        return new PipeWriter() {
            private boolean held = true;
            @Override public void write(io.zmux.carrier.OutboundBatch data, Completion done) {
                if (!held) { inner.write(data, done); return; }
                held = false;
                first.thenRun(() -> inner.write(data, done));
            }
            @Override public void close() { inner.close(); }
            @Override public void abort(Throwable cause) { inner.abort(cause); }
        };
    }

    static byte[] type(long t) {
        ByteBuffer b = ByteBuffer.allocate(8);
        VarInt.put(b, t);
        return Arrays.copyOf(b.array(), b.position());
    }

    static boolean contains(byte[] hay, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= hay.length; i++) {
            for (int k = 0; k < needle.length; k++) if (hay[i + k] != needle[k]) continue outer;
            return true;
        }
        return false;
    }

    /**
     * The acceptor of a join whose records are delayed delays the pipe's first record whole: once the delay ends it
     * still leads with the PIPE_ACK snapshot and carries the PIPE_PING. The Hello is held until the listener wrote
     * the parameters it presents on an unclassified carrier, which then precede the Reply.
     */
    @Test void aDelayedFirstRecordOfAnAcceptedJoinKeepsItsSnapshotAndPing() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        var delay = Duration.ofMillis(1);
        var firstDelay = ShapingTest.firstDelay(delay.toNanos(), false);
        try (EventLoops loops = EventLoops.create(2)) {
            var ccfg = multipath(ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()))
                    .security(SecurityConfig.builder().recordPolicy(c -> RecordMode.TRUSTED).build()).build();
            var scfg = multipath(ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()))
                    .security(SecurityConfig.builder().allowRecordMode((c, m, p) -> true).build())
                    .shaping(ShapingConfig.builder().shaper(pipe -> pipe.id().equals(PipeId.BOOTSTRAP) ? null : firstDelay.create(pipe)).build()).build();
            try (var l = Zmux.listener(ListenerConfig.of(scfg))) {
                var boot = MemoryPipe.pair(Framing.BYTE_STREAM);
                l.adapter().handle(boot[1], JoinHint.inBand(TestAddr.peer("peer"))).closed();
                try (var c = Zmux.start(boot[0], Role.CLIENT, ccfg); var s = l.accept()) {
                    try (var sent = c.openBi(Preamble.EMPTY)) {
                        sent.write(new byte[]{7});
                        sent.finish();
                        try (var received = s.acceptBi()) {
                            assertArrayEquals(new byte[]{7}, received.readToEnd(16));
                        }
                    }
                    var m = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var rec = new Recorder(m[1].writer());
                    l.adapter().handle(PipeIo.of(m[1].reader(), rec).withLabel("memory"), JoinHint.inBand(TestAddr.peer("peer"))).closed();
                    c.addPipe(m[0].withHalves(m[0].reader(), after(rec.wrote, m[0].writer())), PipeOptions.defaults());
                    assertTrue(startsWithParameters(rec.writes.peek()), "the listener presents parameters first");
                    clock.whenDueBy(delay.toNanos()).get();
                    assertEquals(2, rec.writes.size(), "the first session record is still held");
                    clock.advance(delay);
                    byte[] first = rec.firstRecord();
                    assertNotNull(first, "first join record is complete");
                    byte[] ack = type(FrameType.PIPE_ACK);
                    assertArrayEquals(ack, Arrays.copyOf(first, ack.length), "the first record leads with the snapshot");
                    assertTrue(contains(first, type(FrameType.PIPE_PING)), "and holds the PIPE_PING");
                }
            }
            Leaks.none(loops);
        }
    }
}
