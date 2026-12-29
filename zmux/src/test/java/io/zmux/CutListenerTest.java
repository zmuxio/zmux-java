package io.zmux;

import static io.zmux.internal.join.VectorFiles.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.Framing;
import io.zmux.seal.CutSealedTest;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import io.zmux.seal.Seal;
import io.zmux.seal.ServerConfig;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Reuse a single inbound slot after each lost carrier. */
@Timeout(30)
class CutListenerTest {
    @Test void lostBeforeFirstRecord() throws Exception {
        var clock = new ManualClock();
        var limit = Duration.ofSeconds(2);
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build())
                     .limits(ListenerLimits.builder().maxPending(1).firstRecordTimeout(limit).build()).build())) {
            for (String mode : new String[] {"eof", "reset", "silent"}) {
                System.err.println("Java listener step=0 inbound " + mode);
                var input = GlobalBoundTest.handle(listener, "first");
                var sink = input.sink.get();
                clock.whenDueBy(clock.now() + limit.toNanos()).get();
                switch (mode) {
                    case "eof" -> sink.onEnd();
                    case "reset" -> sink.onError(new IOException("reset"));
                    case "silent" -> {
                        clock.advance(limit.minusNanos(1));
                        assertFalse(input.handled.closed().isDone());
                        clock.advance(Duration.ofNanos(1));
                        var linger = Duration.ofMillis(999);
                        clock.whenDueBy(clock.now() + linger.toNanos()).get();
                        clock.advance(linger.minusNanos(1));
                        assertFalse(input.handled.closed().isDone());
                        clock.advance(Duration.ofNanos(1));
                    }
                    default -> fail(mode);
                }
                input.handled.closed().get();
                input.awaitClosed();
                assertEquals(0, listener.adapter().memoryUsed(), mode);
                assertTrue(clock.pending().isEmpty(), mode);
            }
            assertEquals(1, listener.stats().timedOut());
            assertEquals(0, listener.stats().refused());
        }
    }

    @Test void partialSealedHello() throws Exception {
        var establish = list("handshake.json").stream().filter(v -> "profile1-sealed-empty".equals(v.get("name")))
                .findFirst().orElseThrow();
        var join = list("join.json").stream().filter(v -> "suite1-group1-sealed-i-phase0".equals(v.get("name")))
                .findFirst().orElseThrow();
        cutHello("Establish", hex(items(establish, "messages").getFirst(), "wire_stream"));
        cutHello("Join", hex(join, "hello_stream"));
    }

    private static InboundTransform observeWorker(InboundTransform seal, AtomicReference<Thread> worker) {
        return (pipe, context) -> seal.transform(pipe.withHalves(new PipeReader() {
            @Override public void start(Sink sink) {
                worker.set(Thread.currentThread());
                pipe.reader().start(sink);
            }
            @Override public void close() { pipe.reader().close(); }
        }, pipe.writer()), context);
    }

    // Before the complete Hello the listener cannot write, so a blocked
    // writer and a sink give the same first-record timeout.
    private static void cutHello(String kind, byte[] hello) throws Exception {
        var clock = new ManualClock();
        var limit = Duration.ofSeconds(2);
        var server = ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).build();
        var seal = Seal.server(server);
        var worker = new AtomicReference<Thread>();
        var loops = EventLoops.create(1);
        try (loops; var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build())
                .inboundTransform(observeWorker(seal, worker))
                .limits(ListenerLimits.builder().maxPending(1).firstRecordTimeout(limit).handshakeTimeout(limit).build()).build())) {
            for (String mode : new String[] {"eof", "reset", "silent"}) {
                for (int n = 0; n < hello.length; n++) {
                    String what = "Java " + kind + " inbound step=1 " + mode + " byte=" + n;
                    var input = GlobalBoundTest.handle(listener, "hello");
                    var sink = input.sink.get();
                    clock.whenDueBy(clock.now() + limit.toNanos()).get();
                    if (n > 0) sink.onLent(ByteBuffer.wrap(hello, 0, n), () -> {});
                    clock.advance(limit.minusNanos(1));
                    assertFalse(input.handled.closed().isDone(), what);
                    switch (mode) {
                        case "eof" -> sink.onEnd();
                        case "reset" -> sink.onError(new IOException("reset"));
                        case "silent" -> clock.advance(Duration.ofNanos(1));
                        default -> fail(mode);
                    }
                    input.handled.closed().get();
                    input.awaitClosed();
                    // Completion of cancellation can precede the interrupted
                    // worker unwinding and returning its last borrowed chunk.
                    var thread = worker.getAndSet(null);
                    assertNotNull(thread, what);
                    thread.join();
                    assertEquals(0, loops.outstandingBuffers(), what);
                    assertEquals(0, input.written.get(), what);
                    assertEquals(0, listener.adapter().memoryUsed(), what);
                    assertTrue(clock.pending().isEmpty(), what);
                }
            }
            assertEquals(hello.length, listener.stats().timedOut());
            assertEquals(0, listener.stats().refused());
        }
        assertEquals(0, loops.outstandingBuffers(), () -> kind + " " + io.zmux.internal.diag.Diagnostics.outstandingTrace(loops));
        assertEquals(0, loops.liveThreads());
    }

    private static final Duration LIMIT = Duration.ofSeconds(2);

    private record Cut(boolean join, int step, boolean receiver, String mode, int position) {
        int head(ByteBuffer bytes) {
            // Profile 1 carries a handle. Suite 1 uses a 32-byte nonce.
            return 2 + switch (step) {
                case 0 -> join ? 4 + Byte.toUnsignedInt(bytes.get(3)) + 32 : 2 + 16;
                case 1 -> join ? 1 + 32 : 0;
                default -> 0;
            };
        }

        int prefix(ByteBuffer bytes) {
            return position < 2 ? bytes.remaining() - position : position - 2;
        }

        boolean silent() { return mode.equals("block") || mode.equals("sink") || mode.equals("one-way"); }
    }

    private static final class FlightWriter implements PipeWriter, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
        final CompletableFuture<Void> released = new CompletableFuture<>();
        final CompletableFuture<PipeReader.Sink> peer = new CompletableFuture<>();
        final CompletableFuture<Integer> hit;
        final Cut cut;
        final AtomicReference<Completion> held = new AtomicReference<>();
        int step;
        int count;

        FlightWriter(Cut cut, int step, CompletableFuture<Integer> hit) {
            this.cut = cut;
            this.step = step;
            this.hit = hit;
        }

        PipeIo pipe(FlightWriter reverse) {
            return PipeIo.of(new PipeReader() {
                @Override public void start(Sink sink) {
                    reverse.peer.complete(sink);
                }
                @Override public void close() {}
            }, this);
        }

        @Override public void write(OutboundBatch data, Completion done) {
            var bytes = ByteBuffer.allocate(data.bytes());
            for (int i = 0; i < data.segmentCount(); i++) bytes.put(data.segment(i));
            bytes.flip();
            int index = step;
            step += 2;
            boolean target = index == cut.step;
            boolean pass = index < cut.step || (index % 2 != cut.step % 2
                    && (cut.mode.equals("half") || cut.mode.equals("one-way")));
            int n = target ? cut.prefix(bytes) : pass ? bytes.remaining() : 0;
            if (target) count = cut.head(bytes) + 4;
            // Receiver faults consume from an already accepted whole batch.
            // A send fault puts only the accepted prefix on the link.
            if (target && !cut.receiver) bytes.limit(n);
            boolean block = !pass && cut.mode.equals("block");
            if (block) held.set(done);
            peer.thenAccept(sink -> {
                if (n > 0) sink.onLent(bytes.slice(0, n), () -> {});
                if (!pass && !cut.silent()) {
                    if (cut.mode.equals("reset")) sink.onError(new IOException("reset"));
                    else sink.onEnd();
                }
                if (!block) {
                    if (pass || cut.silent() || (target && (cut.receiver || n == bytes.capacity()))) done.completed();
                    else done.failed(new IOException("lost write"), n);
                } else if (released.isDone()) close();
                if (target) hit.complete(n);
            });
        }

        @Override public CompletableFuture<Void> released() { return released; }
        @Override public void close() {
            released.complete(null);
            var pending = held.getAndSet(null);
            if (pending != null) pending.failed(new IOException("closed"));
        }
    }

    private static int sealedFlight(EventLoops loops, Cut cut) throws Exception {
        var clock = ManualClock.eagerHost();
        var config = SealTest.sessions(loops)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                .timeouts(Timeouts.builder().joinTimeout(LIMIT).build()).build();
        var limits = ListenerLimits.builder().maxPending(1).firstRecordTimeout(LIMIT)
                .handshakeTimeout(LIMIT).pendingJoinTimeout(LIMIT).build();
        var server = Seal.server(ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).build());
        var client = SealTest.client().allowedProfiles(io.zmux.seal.Profile.XXHFS_PSK0_CHACHA).handshakeTimeout(LIMIT).build();
        var worker = new AtomicReference<Thread>();
        var l = Zmux.listener(ListenerConfig.builder().session(config).limits(limits)
                .inboundTransform(observeWorker(server, worker)).build());
        int count;
        try (l) {
            var hit = new CompletableFuture<Integer>();
            var left = new FlightWriter(cut, 0, hit);
            var right = new FlightWriter(cut, 1, hit);
            var source = left.pipe(right);
            ZmuxSession a;
            PipeIo[] bootstrap;
            var retired = CompletableFuture.<Void>completedFuture(null);
            ZmuxSession b;
            if (cut.join) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                bootstrap = pair;
                retired = l.adapter().handle(pair[1], GlobalBoundTest.from("bootstrap")).closed();
                var sealed = CutSealedTest.establish(pair[0], client, clock.domain()).get();
                a = Zmux.start(sealed, Role.CLIENT, config);
                b = l.accept();
                SessionTestSupport.awaitOwners(a, b);
            } else {
                a = b = null;
                bootstrap = new PipeIo[0];
            }
            var handler = l.adapter().handle(right.pipe(left), GlobalBoundTest.from("cut"));
            var attempt = new FutureTask<Object>(() -> a == null
                    ? CutSealedTest.establish(source, client, clock.domain()).get()
                    : a.addPipe(source, PipeOptions.builder().recordMode(RecordMode.SEALED).build()));
            Thread.startVirtualThread(attempt);
            int n = hit.get();
            count = cut.step == 1 ? right.count : left.count;
            boolean partial = cut.position != 0;
            // A complete Finish is already in the receiver. Let authentication
            // finish before advancing the clock to the next phase.
            if (!cut.join && !partial && cut.step == 2) {
                worker.get().join();
                SessionTestSupport.awaitTurns(2, loops.group().next());
            }
            if (cut.silent() && partial) {
                clock.advance(LIMIT.minusNanos(1));
                assertFalse(handler.closed().isDone());
                if (cut.step < 2) assertFalse(attempt.isDone());
                clock.advance(Duration.ofNanos(1));
            } else {
                clock.advance(LIMIT);
            }
            try {
                var result = attempt.get();
                assertTrue(cut.step == 2 || !partial, "early success byte=" + n);
                if (result instanceof PipeIo pipe) {
                    pipe.reader().close();
                    pipe.writer().close();
                }
            } catch (ExecutionException e) {
                var cause = e.getCause() instanceof ExecutionException nested ? nested.getCause() : e.getCause();
                assertInstanceOf(IOException.class, cause);
                if (cut.silent() && partial && cut.step < 2) {
                    assertInstanceOf(java.net.SocketTimeoutException.class,
                            cause instanceof io.zmux.seal.NoReplyException ? cause.getCause() : cause);
                }
            }
            if (a != null) {
                // Once the join verdict is known, release the silent carrier in both directions.
                left.peer.join().onEnd();
                right.peer.join().onEnd();
                left.close();
                right.close();
                assertTrue(!a.closed().isDone() && !b.closed().isDone());
                SessionTestSupport.awaitOwners(a, b);
                for (var carrier : bootstrap) carrier.writer().abort(new IOException("test teardown"));
                drain(clock, CompletableFuture.allOf(a.closed(), b.closed()));
                drain(clock, retired);
            }
            drain(clock, handler.closed());
            // The server transform may still be unwinding after cancellation.
            worker.get().join();
            if (!cut.join) assertEquals(0, l.stats().sessions());
            if (cut.silent() && partial) assertEquals(1, l.stats().timedOut());
        }
        // Carrier retirement and the owner returning the last charge are separate notifications.
        SessionTestSupport.await(loops, () -> l.adapter().memoryUsed() == 0);
        assertEquals(0, l.adapter().memoryUsed());
        return count;
    }

    static void drain(ManualClock clock, CompletableFuture<?> done) throws Exception {
        long end = clock.now() + 4 * LIMIT.toNanos();
        while (!done.isDone()) {
            CompletableFuture.anyOf(done, clock.whenDueBy(end)).get();
            if (!done.isDone()) clock.advanceWithin(end - clock.now());
        }
        done.get();
    }

    @Test void sealedDriver() throws Exception {
        var loops = EventLoops.create(1);
        int cases = 0;
        try (loops) {
            for (boolean join : new boolean[] {false, true}) {
                for (int step = 0; step < 3; step++) {
                    for (boolean receiver : new boolean[] {false, true}) {
                        for (String mode : new String[] {"eof", "reset", "half", "sink", "block", "one-way"}) {
                            for (int pos = 0, count = 1; pos < count; pos++) {
                                var cut = new Cut(join, step, receiver, mode, pos);
                                try {
                                    count = sealedFlight(loops, cut);
                                    cases++;
                                } catch (Exception | AssertionError e) {
                                    throw new AssertionError("Java sealed pipe=" + (join ? 1 : 0) + " from=" + step % 2 + " " + cut, e);
                                }
                            }
                        }
                    }
                }
            }
        }
        System.out.printf("Java sealed cuts=%d%n", cases);
        assertEquals(0, loops.outstandingBuffers());
        assertEquals(0, loops.liveThreads());
    }
}
