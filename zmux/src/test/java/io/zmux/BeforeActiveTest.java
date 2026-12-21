package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The acceptor's activation point, the carrier's admission value and inbound Join results (ZA-01..ZA-15). */
@Timeout(60)
class BeforeActiveTest {
    private static final Duration WAIT = Duration.ofSeconds(30);

    /** One log of the held carrier's engine I/O and the host's marker, in order. */
    private static final class Log {
        final CopyOnWriteArrayList<String> entries = new CopyOnWriteArrayList<>();
        /** The first engine write after the host's marker. */
        final CompletableFuture<Void> writeAfterMark = new CompletableFuture<>();

        void add(String entry) {
            if (entry.equals("write") && entries.contains("MARK")) writeAfterMark.complete(null);
            entries.add(entry);
        }

        PipeIo observe(PipeIo io) {
            PipeWriter writer = io.writer();
            PipeReader reader = io.reader();
            return io.withHalves(new PipeReader() {
                @Override public void start(Sink sink) {
                    reader.start(new Sink() {
                        // A push reader delivers into the engine's buffer; the engine reads when it consumes.
                        @Override public void onChunk(Chunk chunk, Runnable consumed) {
                            sink.onChunk(chunk, () -> {
                                add("read");
                                consumed.run();
                            });
                        }
                        @Override public void onEnd() { sink.onEnd(); }
                        @Override public void onError(Throwable cause) { sink.onError(cause); }
                    });
                }
                @Override public void close() { reader.close(); }
            }, new PipeWriter() {
                @Override public void write(OutboundBatch batch, Completion completion) {
                    add("write");
                    writer.write(batch, completion);
                }
                @Override public void close() { writer.close(); }
                @Override public void abort(Throwable cause) { writer.abort(cause); }
            });
        }

        int indexOf(String entry) { return entries.indexOf(entry); }
    }

    /** A listener whose admission gives each carrier a distinct value object. */
    private static final class Rig implements AutoCloseable {
        final EventLoops loops = EventLoops.create(2);
        final ZmuxListener listener;
        final ZmuxSession client, server;
        final LinkedBlockingQueue<Object> admittedValues = new LinkedBlockingQueue<>();

        Rig(UnaryOperator<ZmuxConfig.Builder> server) throws Exception {
            var count = new AtomicInteger();
            var admission = Admission.builder(1, Admission.Decider.immediate((info, prefix) -> {
                Object value = "carrier-" + count.incrementAndGet();
                admittedValues.add(value);
                return new Admission.Decision(AdmissionVerdict.ACCEPT, 0, value);
            })).peekTimeout(WAIT).build();
            var serverConfig = server.apply(base(loops)).build();
            listener = Zmux.listener(ListenerConfig.builder().session(serverConfig).admission(admission).build());
            PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            listener.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("bootstrap")));
            client = Zmux.start(pair[0], Role.CLIENT, base(loops).build());
            this.server = listener.accept(WAIT);
        }

        static ZmuxConfig.Builder base(EventLoops loops) {
            return SessionTestSupport.configBuilder(loops, 4)
                    .timeouts(Timeouts.builder().joinTimeout(Duration.ofMinutes(1)).build())
                    .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> true).build());
        }

        /** Hands the server half of a new carrier to the listener and joins it from the client. */
        CompletableFuture<ZmuxPipe> join(Log log) { return join(log, PipeOptions.defaults()); }

        /** {@link #join(Log)} with the joiner's pipe options. */
        CompletableFuture<ZmuxPipe> join(Log log, PipeOptions options) {
            PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            listener.adapter().handle(log == null ? pair[1] : log.observe(pair[1]), JoinHint.inBand(null));
            return CompletableFuture.supplyAsync(() -> {
                try {
                    return client.addPipe(pair[0], options);
                } catch (IOException e) {
                    throw new java.util.concurrent.CompletionException(e);
                }
            });
        }

        ZmuxPipe serverPipe(PipeId id) {
            return server.pipes().stream().filter(p -> p.id().equals(id)).findFirst().orElse(null);
        }

        @Override public void close() throws IOException {
            try {
                client.abort(0, "test");
                server.abort(0, "test");
                listener.close();
            } finally {
                loops.close();
            }
        }
    }

    /** Blocks the hook until released and records its point. */
    private static final class Hook implements BeforeActive {
        final CompletableFuture<ActivePoint> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final Log log;
        volatile IOException failure;

        Hook(Log log) { this.log = log; }

        @Override public void beforeActive(ActivePoint point) throws IOException {
            if (point.bootstrap()) return;
            log.add("MARK");
            entered.complete(point);
            release.join();
            if (failure != null) throw failure;
        }
    }

    private static InboundJoin result(LinkedBlockingQueue<InboundJoin> results) throws InterruptedException {
        var r = results.poll(30, TimeUnit.SECONDS);
        assertNotNull(r, "no inbound join result");
        return r;
    }

    /** ZA-01, ZA-03, ZA-04, ZA-11: the marker follows the Reply, precedes every later engine I/O; one success after it. */
    @Test void markOrdersBetweenReplyAndTheFirstActiveRecord() throws Exception {
        var log = new Log();
        var hook = new Hook(log);
        var results = new LinkedBlockingQueue<InboundJoin>();
        var requested = new AtomicReference<AuthorizeJoin.Request>();
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().beforeActive(hook).inboundJoin(results::add).build()).multipath(b.multipath().toBuilder().authorizeJoin(request -> { requested.set(request); return true; }).steadyAttachments(4).build()))) {
            rig.admittedValues.take();
            var joined = rig.join(log);
            var point = hook.entered.get(30, TimeUnit.SECONDS);
            Object admitted = rig.admittedValues.take();
            assertSame(admitted, requested.get().admitted().orElseThrow());
            assertSame(admitted, point.admitted().orElseThrow());
            assertFalse(point.bootstrap());
            assertEquals(rig.server.id(), point.session());
            // The rest of the session keeps working on its other pipe while the hook runs.
            try (var stream = rig.client.openBi(Preamble.EMPTY)) {
                stream.write(new byte[] {7});
                stream.finish();
                try (var peer = rig.server.acceptBi()) { assertArrayEquals(new byte[] {7}, peer.readToEnd(4)); }
            }
            int mark = log.indexOf("MARK");
            assertEquals(log.entries.size() - 1, mark, "engine I/O on the held carrier: " + log.entries);
            assertTrue(log.entries.subList(0, mark).contains("write"), "the Reply was not written first");
            assertTrue(results.isEmpty(), "success reported before the release");
            hook.release.complete(null);
            // The initiator's join completes on the acceptor's first records, which follow the release.
            var pipe = joined.get(30, TimeUnit.SECONDS);
            assertEquals(pipe.id(), point.pipe());
            var r = result(results);
            assertTrue(r.failure().isEmpty());
            assertEquals(pipe.id(), r.pipe());
            assertSame(admitted, r.admitted().orElseThrow());
            assertSame(admitted, rig.serverPipe(pipe.id()).admitted().orElseThrow());
            SessionTestSupport.awaitCapacity(rig.server, c -> rig.serverPipe(pipe.id()) != null);
            // Engine output now flows on the released pipe.
            rig.server.observation().ping(WAIT);
            log.writeAfterMark.get(30, TimeUnit.SECONDS);
        }
    }

    /** ZA-07: an activation error retires the pipe with JoinRefusedException wrapping the host error. */
    @Test void activationErrorRetiresThePipe() throws Exception {
        var log = new Log();
        var hook = new Hook(log);
        hook.failure = new IOException("host marker failed");
        var results = new LinkedBlockingQueue<InboundJoin>();
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().beforeActive(hook).inboundJoin(results::add).build()))) {
            rig.join(log);
            var point = hook.entered.get(30, TimeUnit.SECONDS);
            hook.release.complete(null);
            var r = result(results);
            var refused = assertInstanceOf(JoinRefusedException.class, r.failure().orElseThrow());
            assertSame(hook.failure, refused.getCause());
            assertEquals(point.pipe(), refused.pipeId());
            int mark = log.indexOf("MARK");
            assertFalse(log.entries.subList(mark, log.entries.size()).contains("write"), "an active record: " + log.entries);
            SessionTestSupport.awaitCapacity(rig.server, c -> rig.serverPipe(point.pipe()) == null);
        }
    }

    /** A peer-held Join reports its hold once, on activation release; a refused one never reports it. */
    @Test void peerHoldIsReportedOnlyOnActivationRelease() throws Exception { heldJoin(false); }

    @Test void refusedPeerHeldJoinReportsNoHold() throws Exception { heldJoin(true); }

    private static void heldJoin(boolean refuse) throws Exception {
        var hook = new Hook(new Log());
        if (refuse) hook.failure = new IOException("refused");
        var holds = new LinkedBlockingQueue<SessionEvent.PipeHold>();
        var results = new LinkedBlockingQueue<InboundJoin>();
        Tracer tracer = new Tracer() {
            @Override public void onPipeHold(SessionId session, SessionEvent.PipeHold change) { holds.add(change); }
        };
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().beforeActive(hook).inboundJoin(results::add).tracer(tracer).build()))) {
            rig.join(null, PipeOptions.builder().hold(true).build());
            var point = hook.entered.get(30, TimeUnit.SECONDS);
            roundTrip(rig);
            assertTrue(holds.isEmpty(), "hold reported before activation: " + holds);
            hook.release.complete(null);
            var r = result(results);
            assertEquals(refuse, r.failure().isPresent());
            if (refuse) {
                SessionTestSupport.awaitCapacity(rig.server, c -> rig.serverPipe(point.pipe()) == null);
            } else {
                var change = holds.poll(30, TimeUnit.SECONDS);
                assertNotNull(change, "no hold event after the release");
                assertEquals(point.pipe(), change.pipe());
                assertTrue(change.held());
                assertEquals(java.util.EnumSet.of(HoldSource.PEER), change.heldBy());
            }
            roundTrip(rig);
            assertTrue(holds.isEmpty(), "unexpected hold events: " + holds);
        }
    }

    /** One stream exchange over the bootstrap pipe: both loops have run past every earlier step. */
    private static void roundTrip(Rig rig) throws IOException {
        try (var stream = rig.client.openBi(Preamble.EMPTY)) {
            stream.write(new byte[] {1});
            stream.finish();
            try (var peer = rig.server.acceptBi()) { assertArrayEquals(new byte[] {1}, peer.readToEnd(4)); }
        }
    }

    /** ZA-08: the bound cancels the hook; the Join deadline no longer applies; a normal return still releases. */
    @Test void boundCancelsWithoutFailingTheJoin() throws Exception {
        var results = new LinkedBlockingQueue<InboundJoin>();
        var entered = new CompletableFuture<ActivePoint>();
        BeforeActive hook = point -> {
            if (point.bootstrap()) return;
            entered.complete(point);
            var cancelled = new CompletableFuture<Void>();
            point.cancellation().onCancel(() -> cancelled.complete(null));
            cancelled.join();
        };
        var clock = new ManualClock();
        try (var rig = new Rig(b -> b
                .runtime(b.runtime().toBuilder().clockDomain(clock.domain()).build())
                .timeouts(Timeouts.builder().joinTimeout(Duration.ofSeconds(5)).build())
                .hooks(Hooks.builder().beforeActive(hook).beforeActiveTimeout(Duration.ofSeconds(20)).inboundJoin(results::add).build()))) {
            rig.join(null);
            var point = entered.get(30, TimeUnit.SECONDS);
            clock.advance(Duration.ofSeconds(10));
            assertFalse(point.cancellation().isCancelled(), "cancelled by the Join deadline");
            clock.advance(Duration.ofSeconds(10));
            var r = result(results);
            assertTrue(point.cancellation().isCancelled());
            assertTrue(r.failure().isEmpty(), () -> "failed: " + r.failure());
            assertNotNull(rig.serverPipe(point.pipe()));
        }
    }

    /** ZA-09: a listener stop during the hook does not cancel it. */
    @Test void listenerStopKeepsTheHeldPipe() throws Exception {
        var hook = new Hook(new Log());
        var results = new LinkedBlockingQueue<InboundJoin>();
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().beforeActive(hook).inboundJoin(results::add).build()))) {
            var joined = rig.join(null);
            var point = hook.entered.get(30, TimeUnit.SECONDS);
            rig.listener.close();
            assertFalse(point.cancellation().isCancelled());
            hook.release.complete(null);
            assertTrue(result(results).failure().isEmpty());
            var pipe = joined.get(30, TimeUnit.SECONDS);
            assertNotNull(rig.serverPipe(pipe.id()));
            rig.server.observation().ping(WAIT);
        }
    }

    /** ZA-10: closing and waiting from inside the hook do not deadlock; the result reports the session's end. */
    @Test void closeAndWaitFromTheHookReturn() throws Exception {
        var results = new LinkedBlockingQueue<InboundJoin>();
        var waited = new CompletableFuture<Boolean>();
        var server = new AtomicReference<ZmuxSession>();
        var cancelled = new AtomicReference<Boolean>();
        BeforeActive hook = point -> {
            if (point.bootstrap()) return;
            try {
                var session = server.get();
                session.close();
                session.awaitClosed(WAIT);
                cancelled.set(point.cancellation().isCancelled());
                waited.complete(true);
            } catch (IOException e) {
                waited.complete(false);
                throw e;
            }
        };
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().beforeActive(hook).inboundJoin(results::add).build()))) {
            server.set(rig.server);
            rig.join(null);
            assertTrue(waited.get(40, TimeUnit.SECONDS), "awaitClosed timed out inside the hook");
            assertTrue(cancelled.get());
            assertTrue(result(results).failure().isPresent());
        }
    }

    /** ZA-02, ZA-15, ZA-11: a mode rejection never calls the authorizer and reports nothing; a deny reports nothing. */
    @Test void rejectionsBeforeAuthorizationReportNothing() throws Exception {
        var results = new LinkedBlockingQueue<InboundJoin>();
        var asked = new AtomicInteger();
        var deny = new java.util.concurrent.atomic.AtomicBoolean(true);
        var allow = new java.util.concurrent.atomic.AtomicBoolean(false);
        try (var rig = new Rig(b -> b
                .hooks(b.hooks().toBuilder().inboundJoin(results::add).build())
                .security(SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> allow.get()).build())
                .multipath(b.multipath().toBuilder().authorizeJoin(request -> { asked.incrementAndGet(); return !deny.get(); }).steadyAttachments(4).build()))) {
            assertThrows(Exception.class, () -> rig.join(null).get(30, TimeUnit.SECONDS));
            assertEquals(0, asked.get(), "the authorizer ran for a mode rejection");
            allow.set(true);
            assertThrows(Exception.class, () -> rig.join(null).get(30, TimeUnit.SECONDS));
            assertEquals(1, asked.get());
            deny.set(false);
            var pipe = rig.join(null).get(30, TimeUnit.SECONDS);
            var r = result(results);
            assertEquals(pipe.id(), r.pipe());
            assertTrue(r.failure().isEmpty());
        }
    }

    /** ZA-11: an authorization change between the host's yes and the claim reports one failure. */
    @Test void failureAfterAuthorizationReportsOnce() throws Exception {
        var results = new LinkedBlockingQueue<InboundJoin>();
        var asked = new CompletableFuture<Void>();
        var answer = new CompletableFuture<Void>();
        AuthorizeJoin authorizer = request -> {
            asked.complete(null);
            answer.join();
            return true;
        };
        try (var rig = new Rig(b -> b.hooks(b.hooks().toBuilder().inboundJoin(results::add).build()).multipath(b.multipath().toBuilder().authorizeJoin(authorizer).steadyAttachments(4).build()))) {
            var joined = rig.join(null);
            asked.get(30, TimeUnit.SECONDS);
            var policy = rig.server.membership().sessionPolicy();
            rig.server.membership().setSessionPolicy(policy.withRevision(1).withRevokeJoinAuthorization(true));
            answer.complete(null);
            assertThrows(Exception.class, () -> joined.get(30, TimeUnit.SECONDS));
            var r = result(results);
            assertTrue(r.failure().isPresent());
        }
    }

    /** The first connection: the responder's pipe 0 writes its parameters, then waits for the hook with no I/O. */
    @Test void bootstrapReleaseActivatesTheSession() throws Exception { bootstrap(false); }

    /** A bootstrap activation error ends the session without an active record. */
    @Test void bootstrapErrorEndsTheSession() throws Exception { bootstrap(true); }

    private static void bootstrap(boolean fail) throws Exception {
        var log = new Log();
        var entered = new CompletableFuture<ActivePoint>();
        var release = new CompletableFuture<IOException>();
        BeforeActive hook = point -> {
            log.add("MARK");
            entered.complete(point);
            IOException failure = release.join();
            if (failure != null) throw failure;
        };
        Object value = new Object();
        var admission = Admission.builder(1, Admission.Decider.immediate((info, prefix) ->
                new Admission.Decision(AdmissionVerdict.ACCEPT, 0, value))).peekTimeout(WAIT).build();
        try (var loops = EventLoops.create(2);
             var listener = Zmux.listener(ListenerConfig.builder().session(Rig.base(loops).hooks(Hooks.builder().beforeActive(hook).build()).build())
                     .admission(admission).build())) {
            PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            listener.adapter().handle(log.observe(pair[1]), JoinHint.inBand(TestAddr.peer("bootstrap")));
            var opened = CompletableFuture.supplyAsync(() -> {
                try {
                    return Zmux.start(pair[0], Role.CLIENT, Rig.base(loops).build());
                } catch (IOException e) {
                    throw new java.util.concurrent.CompletionException(e);
                }
            });
            var point = entered.get(30, TimeUnit.SECONDS);
            assertTrue(point.bootstrap());
            assertEquals(PipeId.BOOTSTRAP, point.pipe());
            assertSame(value, point.admitted().orElseThrow());
            int mark = log.indexOf("MARK");
            assertTrue(log.entries.subList(0, mark).contains("write"), "the parameters were not written first");
            try (var client = opened.get(30, TimeUnit.SECONDS)) {
                // The client's traffic reaches the held carrier, which neither reads nor writes it.
                var ping = CompletableFuture.runAsync(() -> {
                    try { client.observation().ping(WAIT); } catch (IOException e) { throw new java.util.concurrent.CompletionException(e); }
                });
                assertEquals(log.entries.size() - 1, log.indexOf("MARK"), "engine I/O during the hold: " + log.entries);
                if (fail) {
                    release.complete(new IOException("refused"));
                    assertThrows(Exception.class, () -> ping.get(30, TimeUnit.SECONDS));
                    // Failed: the carrier closes without a record, CONNECTION_CLOSE included; the peer loses it.
                    assertFalse(client.awaitClosed(WAIT).remote(), "a close was delivered: " + log.entries);
                    assertEquals(0, log.entries.subList(mark, log.entries.size()).stream().filter("write"::equals).count(),
                            "a write after the mark: " + log.entries);
                    return;
                }
                release.complete(null);
                try (var server = listener.accept(WAIT)) {
                    assertNotNull(server);
                    ping.get(30, TimeUnit.SECONDS);
                    log.writeAfterMark.get(30, TimeUnit.SECONDS);
                    assertNotNull(client.id());
                }
            }
        }
    }

    /**
     * A bootstrap session that enters Closing while its hook runs (here its idle timeout, the input being paused)
     * cancels the hook's context at once, not at Closed; the hook's success then writes the pending close.
     */
    @Test void closingCancelsTheBootstrapHookAndTheReleaseWritesTheClose() throws Exception {
        long limit = io.zmux.internal.core.Session.closeLimit;
        io.zmux.internal.core.Session.closeLimit = TimeUnit.SECONDS.toNanos(60); // Closed only long after
        try {
            var cancelledWhileClosing = new CompletableFuture<Boolean>();
            var log = new Log();
            BeforeActive hook = point -> {
                log.add("MARK");
                var cancelled = new CompletableFuture<Void>();
                point.cancellation().onCancel(() -> cancelled.complete(null));
                try {
                    cancelled.get(10, TimeUnit.SECONDS);
                    cancelledWhileClosing.complete(true);
                } catch (Exception notCancelled) {
                    cancelledWhileClosing.complete(false);
                }
            };
            var admission = Admission.builder(1, Admission.Decider.immediate((info, prefix) ->
                    new Admission.Decision(AdmissionVerdict.ACCEPT, 0, null))).peekTimeout(WAIT).build();
            try (var loops = EventLoops.create(2);
                 var listener = Zmux.listener(ListenerConfig.builder().session(Rig.base(loops)
                         .hooks(Hooks.builder().beforeActive(hook).beforeActiveTimeout(Duration.ofNanos(-1)).build())
                         .timeouts(Timeouts.builder().maxIdleTimeout(Duration.ofMillis(300)).build()).build())
                         .admission(admission).build())) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                listener.adapter().handle(log.observe(pair[1]), JoinHint.inBand(TestAddr.peer("bootstrap")));
                try (var client = Zmux.start(pair[0], Role.CLIENT, Rig.base(loops).build())) {
                    assertTrue(cancelledWhileClosing.get(30, TimeUnit.SECONDS), "the hook was not cancelled at Closing");
                    // Released: the close that became pending while the hook ran is written after the hook.
                    log.writeAfterMark.get(30, TimeUnit.SECONDS);
                    assertNotNull(client.id());
                }
            }
        } finally {
            io.zmux.internal.core.Session.closeLimit = limit;
        }
    }

    /**
     * Writes of io go out at once; those made once {@code armed} holds (the session's own, after the parameters the
     * listener wrote) complete only after gate: the carrier is not write-idle, so the hook is not yet due.
     */
    private static PipeIo gated(PipeIo io, java.util.function.BooleanSupplier armed, CompletableFuture<Void> gate) {
        PipeWriter writer = io.writer();
        return io.withHalves(io.reader(), new PipeWriter() {
            @Override public void write(OutboundBatch batch, Completion completion) {
                if (!armed.getAsBoolean()) {
                    writer.write(batch, completion);
                    return;
                }
                writer.write(batch, new Completion() {
                    @Override public void completed() { gate.thenRun(completion::completed); }
                    @Override public void failed(Throwable cause) { gate.thenRun(() -> completion.failed(cause)); }
                });
            }
            @Override public void close() { writer.close(); }
        });
    }

    @Test void presentingCloseEndsWithoutTheLinger() throws Exception {
        // close() returns once CONNECTION_CLOSE was handed to the carrier, behind the held write.
        presentingEnd(s -> CompletableFuture.runAsync(s::close));
    }
    @Test void presentingAbortEndsWithoutTheLinger() throws Exception { presentingEnd(s -> s.abort(0, "")); }
    /** Nothing can drain before establishment: a shutdown closes. */
    @Test void presentingShutdownEndsWithoutTheLinger() throws Exception {
        presentingEnd(s -> CompletableFuture.runAsync(() -> {
            try { s.shutdown(7, "DRAIN"); } catch (IOException ignored) { /* The session ends all the same. */ }
        }));
    }

    /**
     * A Presenting bootstrap whose parameters never leave (the peer does not read) is not established though the
     * peer's parameters were processed: nothing that needs an established session starts and the handshake timeout
     * still ends it. Its input is paused meanwhile, so no peer close would.
     */
    @Test void presentingWithUnwrittenParametersEndsAtTheHandshakeTimeout() throws Exception {
        var clock = ManualClock.host();
        var timeout = Duration.ofSeconds(1);
        try (var loops = EventLoops.create(2)) {
            PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var writer = new CloseHandOffTest.Stalling(pair[1].writer());
            writer.held.set(true);
            PipeIo stalled = pair[1].withHalves(pair[1].reader(), writer);
            var serverRole = Zmux.core(Role.SERVER);
            var held = Zmux.started(Zmux.startExternal(stalled, ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().handshakeTimeout(timeout).build())
                    .hooks(Hooks.builder().beforeActive(point -> { }).build()).build(), serverRole, serverRole));
            var role = Zmux.core(Role.CLIENT);
            try (var client = Zmux.started(Zmux.startExternal(pair[0], ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()).build(), role, role))) {
                writer.pending.get(30, TimeUnit.SECONDS);
                awaitPeerParams(held);
                assertFalse(held.info().established(), "established with its own parameters unwritten");
                clock.advance(timeout.toNanos());
                assertInstanceOf(SessionError.HandshakeTimeout.class, held.awaitClosed(WAIT));
                client.abort(0, "");
            }
        }
    }

    private interface End { void apply(ZmuxSession session) throws Exception; }

    /** Waits until the session reached at least state, on its owner. */
    private static void awaitState(ZmuxSession session, io.zmux.internal.core.SessionState state) throws Exception {
        long end = System.nanoTime() + WAIT.toNanos();
        while (((io.zmux.internal.core.SessionState) session.run(op -> session.core.state())).compareTo(state) < 0) {
            if (System.nanoTime() - end > 0) throw new AssertionError("never reached " + state);
            Thread.sleep(5);
        }
    }

    /** Waits until the session processed the peer's parameters and its round ended. */
    private static void awaitPeerParams(ZmuxSession session) throws Exception {
        long end = System.nanoTime() + WAIT.toNanos();
        while (!(Boolean) session.run(op -> session.core.peerParams() != null)) {
            if (System.nanoTime() - end > 0) throw new AssertionError("the peer's parameters never arrived");
            Thread.sleep(5);
        }
        SessionTestSupport.afterRound(session);
    }

    /**
     * A bootstrap session ended while Presenting (the peer's parameters processed, its own not yet written out,
     * so the hook is not yet due) never calls the hook, and its held input resumes: it reads the peer's end and
     * finishes long before the linger would.
     */
    private static void presentingEnd(End end) throws Exception {
        io.zmux.internal.diag.Diagnostics.lingerForTests(Duration.ofMinutes(10));
        try {
            var called = new CompletableFuture<Void>();
            BeforeActive hook = point -> called.complete(null);
            try (var loops = EventLoops.create(2)) {
                PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var gate = new CompletableFuture<Void>();
                var serverRole = Zmux.core(Role.SERVER);
                var held = Zmux.started(Zmux.startExternal(gated(pair[1], () -> true, gate),
                        ZmuxConfig.builder()
                                .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                                .hooks(Hooks.builder().beforeActive(hook).build()).build(), serverRole, serverRole));
                // The client is not awaited Established: that wait fails once the session ended, and the server's
                // end may reach the client before its caller checks (ZmuxSession.awaitEstablished).
                var role = Zmux.core(Role.CLIENT);
                var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
                var client = Zmux.started(Zmux.startExternal(pair[0], cfg, role, role));
                awaitPeerParams(held);
                end.apply(held);
                awaitState(held, io.zmux.internal.core.SessionState.CLOSING);
                // The parameters' write completes now, the close goes out behind it.
                gate.complete(null);
                try (client) {
                    assertTrue(client.awaitClosed(WAIT).remote(), "the close did not reach the client");
                }
                // Finished on reading the peer's end, not at the ten-minute linger.
                held.awaitClosed(WAIT);
                assertFalse(called.isDone(), "BeforeActive ran after the close");
            }
        } finally {
            io.zmux.internal.diag.Diagnostics.lingerForTests(Duration.ZERO);
        }
    }

    /** Configuration: zero selects the default bound, negative is unbounded. */
    @Test void timeoutConfiguration() {
        try (var loops = EventLoops.create(1)) {
            assertEquals(ZmuxConfig.DEFAULT_BEFORE_ACTIVE_TIMEOUT,
                    ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build().hooks().beforeActiveTimeout().orElseThrow());
            assertEquals(Duration.ofSeconds(10), ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .hooks(Hooks.builder().beforeActiveTimeout(Duration.ZERO).build()).build().hooks().beforeActiveTimeout().orElseThrow());
            assertTrue(ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .hooks(Hooks.builder().beforeActiveTimeout(Duration.ofNanos(-1)).build()).build()
                    .hooks().beforeActiveTimeout().isEmpty());
            assertTrue(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build().hooks().beforeActive().isEmpty());
        }
    }
}
