package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class CutCallsTest {
    @Test void abortWithNoIdleDeadline() throws Exception {
        var loops = EventLoops.create(1);
        var config = NonBlockingCallsTest.smallBuilder(loops, NonBlockingCallsTest.WINDOW)
                .maxIncomingStreams(1).timeouts(Timeouts.builder().noHandshakeTimeout().noMaxIdleTimeout().build()).build();
        try (loops; var pair = Pair.memory(config)) {
            var client = pair.client();
            var stream = client.openBi();
            var write = stream.writeAsync(ByteBuffer.allocate(4 << 20));
            var incoming = pair.server().acceptBi();
            var read = stream.readAsync(ByteBuffer.allocate(1));
            var open = client.openBiAsync();
            var accept = client.acceptUniAsync();
            var pending = List.of(read, write, open, accept);
            for (var call : pending) assertFalse(call.isDone());
            var event = client.nextEventAsync();
            client.abort(42, "");
            for (var call : pending) {
                assertInstanceOf(SessionClosedException.class,
                        assertThrows(ExecutionException.class, call::get).getCause());
            }
            try { event.get(); } catch (ExecutionException e) {
                assertInstanceOf(SessionClosedException.class, e.getCause());
            }
            client.awaitClosed();
            incoming.close();
            assertEquals(0, client.stats().streamsActive());
        }
        assertEquals(0, loops.outstandingBuffers());
        assertEquals(0, loops.liveThreads());
    }

    private static <T> FutureTask<T> blocked(Callable<T> call) throws Exception {
        var task = new FutureTask<>(call);
        var worker = Thread.startVirtualThread(task);
        while (!task.isDone() && worker.getState() != Thread.State.WAITING && worker.getState() != Thread.State.TIMED_WAITING) {
            if (Thread.interrupted()) throw new InterruptedException();
            Thread.onSpinWait();
        }
        if (task.isDone()) fail("returned before cut: " + task.get());
        return task;
    }

    @Test void waitingCalls() throws Exception {
        for (String script : List.of("traffic", "peer", "together", "abort", "multi", "resume")) {
            int steps = switch (script) {
                case "traffic" -> 6;
                case "multi", "resume" -> 4;
                default -> 2;
            };
            for (int at = 0; at <= steps; at++) {
                for (boolean reset : new boolean[] {false, true}) {
                    try {
                        calls(script, at, reset);
                    } catch (Exception | AssertionError e) {
                        throw new AssertionError("Java " + script + " step=" + at + " pipe=all both "
                                + (reset ? "reset" : "local"), e);
                    }
                }
            }
        }
    }

    private static void calls(String script, int at, boolean reset) throws Exception {
        var loops = EventLoops.create(1);
        var clock = ManualClock.eagerHost();
        boolean resume = script.equals("resume");
        var paths = SessionTestSupport.paths(4);
        if (resume) paths.resumeTimeout(Duration.ofSeconds(3));
        var cfg = NonBlockingCallsTest.smallBuilder(loops, NonBlockingCallsTest.WINDOW)
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                .maxIncomingStreams(1).maxIncomingUniStreams(1)
                .datagram(DatagramConfig.builder().sendQueue(1).noQueueDelay().build())
                .multipath(paths.build()).build();
        var io = MemoryPipe.pair(Framing.BYTE_STREAM);
        var gate = new NonBlockingCallsTest.Gate();
        io[0] = gate.wrap(io[0]);
        try (loops; var pair = Pair.open(io, cfg, cfg)) {
            var c = pair.client();
            var s = pair.server();
            var stream = c.openBi();
            stream.write(new byte[]{1});
            var input = s.acceptBi();
            var uni = c.openUni();
            uni.write(new byte[]{2});
            var uniInput = s.acceptUni();
            uni.flush();
            var links = new ArrayList<io.zmux.carrier.PipeIo[]>();
            links.add(io);
            ZmuxPipe extra = null;
            for (int step = 1; step <= at; step++) {
                boolean mp = resume || script.equals("multi");
                if (mp && step == 1) {
                    if (resume) {
                        for (var side : io) side.writer().abort(new IOException("suspend"));
                        SessionTestSupport.awaitTurns(2, c.driver.loop());
                    }
                    var second = MemoryPipe.pair(Framing.BYTE_STREAM);
                    links.add(second);
                    second[0] = gate.wrap(second[0]);
                    pair.listener().adapter().handle(second[1], GlobalBoundTest.from("extra"));
                    extra = c.addPipe(second[0], PipeOptions.builder().hold(!resume).build());
                } else if (mp && step == 4) {
                    if (resume) uni.write(new byte[]{4});
                    else extra.close();
                } else {
                    switch (mp ? step - 1 : step) {
                        case 1 -> { stream.write(new byte[]{2}); stream.flush(); }
                        case 2 -> assertEquals(1, input.read(ByteBuffer.allocate(1)));
                        case 3 -> { uni.write(new byte[]{3}); uni.flush(); }
                        case 4 -> assertEquals(1, uniInput.read(ByteBuffer.allocate(1)));
                        case 5 -> c.datagrams().trySendDatagram(ByteBuffer.allocate(1));
                        case 6 -> assertEquals(1, s.datagrams().receiveDatagram().length);
                        default -> fail(script);
                    }
                }
                SessionTestSupport.awaitOwners(c, s);
            }
            gate.holdCompletions();
            try {
                c.datagrams().trySendDatagram(ByteBuffer.allocate(1));
                gate.writeHeld.get();
                uni.write(new byte[]{3});
                var flush = blocked(() -> { uni.flush(); return null; });
                c.datagrams().trySendDatagram(ByteBuffer.allocate(1));
                var send = blocked(() -> { c.datagrams().sendDatagramWait(ByteBuffer.allocate(1)); return null; });
                var read = stream.readAsync(ByteBuffer.allocate(1));
                var pending = List.of(c.openBiAsync(), c.openUniAsync(), c.acceptBiAsync(), c.acceptUniAsync(),
                        read, stream.writeAsync(ByteBuffer.allocate(2 << 20)),
                        c.datagrams().receiveDatagramAsync(), flush, send);
                var join = MemoryPipe.pair(Framing.BYTE_STREAM);
                var joining = blocked(() -> c.addPipe(join[0]));
                var event = blocked(() -> { for (;;) c.nextEventAsync().get(); });
                var ended = c.closed();
                SessionTestSupport.awaitOwners(c);
                for (var call : pending) assertFalse(call.isDone());
                assertFalse(ended.isDone() || joining.isDone() || event.isDone());
                FutureTask<Void> closing = null;
                if (reset) {
                    // Deliver all resets in one owner turn before either peer can respond.
                    c.driver.loop().execute(() -> {
                        for (var link : links) link[1].writer().abort(new IOException("reset"));
                    });
                } else if (script.equals("abort")) {
                    c.abort(42, "");
                } else if (script.equals("peer")) {
                    s.abort(42, "");
                    SessionTestSupport.await(s, () -> s.error().isPresent());
                } else {
                    // Enter close only once all the calls it can wake are waiting.
                    closing = blocked(() -> { c.close(42, ""); return null; });
                    c.abort(42, "");
                    SessionTestSupport.await(c, () -> c.error().isPresent());
                    if (script.equals("together")) s.abort(42, "");
                }
                SessionTestSupport.awaitTurns(2, c.driver.loop());
                join[1].writer().abort(new IOException("reset"));
                join[1].reader().close();
                // Let the selected terminal error wake the blocked reader before
                // releasing the remaining held carrier completions.
                CutListenerTest.drain(clock, read.handle((v, e) -> null));
                gate.open();
                for (var link : links) link[0].writer().abort(new IOException("teardown"));
                CutListenerTest.drain(clock, ended);
                var error = ended.get();
                if (closing != null) closing.get();
                if (!reset && script.equals("peer") && error instanceof SessionError.PipesLost) {
                    assertInstanceOf(SessionError.ApplicationClosed.class, s.closed().get());
                } else if (reset && resume) assertInstanceOf(SessionError.ResumeTimeout.class, error);
                else if (reset) assertInstanceOf(SessionError.PipesLost.class, error);
                else assertInstanceOf(SessionError.ApplicationClosed.class, error);
                for (int i = 0; i < pending.size(); i++) {
                    var failure = assertThrows(ExecutionException.class, pending.get(i)::get, "call " + i);
                    var selected = assertInstanceOf(SessionClosedException.class, failure.getCause()).error();
                    if (script.equals("together") && !reset) {
                        assertEquals(42, assertInstanceOf(SessionError.ApplicationClosed.class, selected).code());
                    } else assertEquals(error, selected);
                }
                var eventError = assertThrows(ExecutionException.class, event::get);
                assertInstanceOf(SessionClosedException.class, eventError.getCause().getCause());
                var failure = assertThrows(ExecutionException.class, joining::get);
                assertTrue(failure.getCause() instanceof SessionClosedException || failure.getCause() instanceof PipeGoneException, failure::toString);
                assertEquals(0, c.stats().streamsActive());
            } finally {
                gate.open();
                for (var link : links) for (var carrier : link) carrier.writer().abort(new IOException("teardown"));
                s.abort(42, "");
                CutListenerTest.drain(clock, s.closed());
            }
        }
        assertEquals(0, loops.outstandingBuffers());
        assertEquals(0, loops.liveThreads());
    }
}
