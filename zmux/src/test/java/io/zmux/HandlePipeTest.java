package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.SessionTestSupport.TestUpgrade;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.internal.core.CoreProbe;
import io.zmux.internal.wire.TransportError;
import java.io.IOException;
import java.time.Duration;
import java.io.InterruptedIOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class HandlePipeTest {
    @Test void cancellationBeforeTheFirstOwnerTurnNeverInvokesTheTransform() throws Exception {
        // HS-01.
        var paused = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                     .limits(ListenerLimits.builder().maxPendingPerSource(2).build()).inboundTransform((io, ctx) -> {
                         calls.incrementAndGet(); return CompletableFuture.completedFuture(io);
                     }).build())) {
            loops.group().next().execute(() -> { paused.countDown(); release.join(); });
            var source = TestAddr.peer("first-turn");
            var counted = new TakeoverTest.Counted();
            try {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                var h = listener.adapter().handle(counted.wrap(MemoryPipe.pair(Framing.BYTE_STREAM)[1]), JoinHint.inBand(source));
                io.zmux.internal.spi.AdapterPorts.setup(h).interrupt();
                release.complete(null);
                assertThrows(InterruptedIOException.class, h::awaitSetup);
                h.closed().get(5, TimeUnit.SECONDS);
                assertEquals(0, calls.get());
                assertEquals(1, counted.writerCloses.get());
                assertEquals(1, counted.readerCloses.get());
                assertEquals(0, listener.queued.get());
                var slot = listener.adapter().reserve(source, null);
                assertNotNull(slot);
                slot.release();
            } finally { release.complete(null); }
        }
    }

    @Test void failedUpgradeCancelsTheActiveTransformBeforeRetirement() throws Exception {
        // HS-05.
        var started = new CountDownLatch(1);
        var transform = new CompletableFuture<PipeIo>();
        var upgrade = new CompletableFuture<Void>();
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).build()).build()).limits(ListenerLimits.builder().noHandshakeTimeout().firstRecordTimeout(Duration.ofMinutes(1)).build())
                     .inboundTransform((io, context) -> { started.countDown(); return transform; }).build())) {
            var counted = new TakeoverTest.Counted();
            var handled = listener.adapter().admitFirst(counted.wrap(MemoryPipe.pair(Framing.BYTE_STREAM)[1]),
                    JoinHint.inBand(null), new TestUpgrade(() -> upgrade, upgrade), null);
            assertTrue(started.await(5, TimeUnit.SECONDS));
            io.zmux.internal.loop.CarrierActionsTest.advanceOpeningLinger(loops.group().next());
            upgrade.completeExceptionally(new IOException("upgrade lost"));
            assertThrows(IOException.class, handled::awaitSetup);
            handled.closed().get(5, TimeUnit.SECONDS);
            assertTrue(transform.isCancelled());
            assertEquals(1, listener.stats().setupFailures());
            var again = listener.adapter().reserve(null, null);
            assertNotNull(again);
            again.release();
            assertEquals(1, counted.readerCloses.get());
            assertEquals(1, counted.writerCloses.get());
        }
    }

    @Test void anAcceptedUpgradeKeepsItsWriteShareUntilRelease() throws Exception {
        var release = new CompletableFuture<Void>();
        try (var loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            // The parameters' write completes only once the client reads them, and the dial starts after the
            // admission: a 2 s first-record bound would close the carrier under a slow dialing thread.
            try (var listener = Zmux.listener(ListenerConfig.builder().session(config).limits(ListenerLimits.builder().noHandshakeTimeout().firstRecordTimeout(Duration.ofMinutes(2)).build()).build())) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var h = listener.adapter().admitFirst(pair[1], JoinHint.inBand(null),
                        new TestUpgrade(() -> CompletableFuture.completedFuture(null), release), null);
                // A slow dialing thread: the listener's clock runs on before the client reads its parameters.
                for (int i = 0; i < 2; i++) loops.group().next().advanceTimersForTests(TimeUnit.SECONDS.toNanos(3)).get(5, TimeUnit.SECONDS);
                var dial = workers.submit(() -> Zmux.start(pair[0], Role.CLIENT, config));
                h.awaitSetup();
                try (var client = dial.get(5, TimeUnit.SECONDS); var server = listener.accept()) {
                    io.zmux.internal.loop.CarrierActionsTest.advanceOpeningLinger(loops.group().next());
                    assertFalse(h.closed().isDone(), "the write is still held");
                    try (var stream = server.openBi(Preamble.EMPTY)) {
                        stream.write(new byte[]{17});
                        stream.finish();
                        try (var peer = client.acceptBi()) { assertArrayEquals(new byte[]{17}, peer.readToEnd(2)); }
                    }
                }
                assertFalse(h.closed().isDone());
                release.complete(null);
                h.closed().get(3, TimeUnit.SECONDS);
            }
        } finally { release.complete(null); }
    }

    @Test void takeoverWaitsForTheAcceptanceHeadAndStallsWithoutAByteTarget() throws Exception {
        // HS-18.
        for (boolean target : new boolean[]{false, true}) {
            var head = new CompletableFuture<Void>();
            var started = new CountDownLatch(1);
            CompletableFuture<Object> served = new CompletableFuture<>();
            var cfg = ListenerConfig.builder().admission(Admission.builder(0, Admission.Decider.immediate(
                    (info, prefix) -> Admission.Decision.takeover("relay").withVariant("relay"))).build());
            if (target) cfg.fallback(t -> { served.complete(t.value()); return null; });
            try (var listener = Zmux.listener(cfg.build())) {
                var p = MemoryPipe.pair(Framing.BYTE_STREAM);
                var h = listener.adapter().handleRequest(p[1], JoinHint.inBand(null), true,
                        t -> { throw new AssertionError("request fallback ran"); },
                        new TestUpgrade(() -> { started.countDown(); return head; }, head));
                if (target) {
                    assertTrue(started.await(5, TimeUnit.SECONDS));
                    assertFalse(served.isDone());
                    assertEquals(0, listener.stats().admission().takeover());
                    assertFalse(h.verdict().isDone());
                    head.complete(null);
                    assertEquals("relay", served.get(5, TimeUnit.SECONDS));
                    assertEquals(AdmissionVerdict.TAKEOVER, h.verdict().get(5, TimeUnit.SECONDS));
                    h.awaitSetup();
                } else {
                    assertEquals(AdmissionVerdict.STALL, h.verdict().get(5, TimeUnit.SECONDS));
                    assertEquals(1, started.getCount());
                    assertThrows(IOException.class, h::awaitSetup);
                }
                assertEquals(new AdmissionStats(0, 0, target ? 1 : 0, target ? 0 : 1, 0, 0, 0, 0, 0), listener.stats().admission());
                assertEquals(java.util.List.of(new Admission.VariantStat("relay", 0, 0, target ? 1 : 0, target ? 0 : 1, 0)), listener.variantStats());
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void returnsWithSessionQueuedAndStillUsable(boolean direct) throws Exception {
        // HS-02.
        try (EventLoops loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var dial = workers.submit(() -> Zmux.start(pair[0], Role.CLIENT, cfg));
                if (direct) listener.handlePipe(pair[1], JoinHint.inBand(null));
                else {
                    var handled = listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    handled.awaitSetup();
                    io.zmux.internal.spi.AdapterPorts.setup(handled).interrupt();
                }
                assertEquals(1, listener.queued.get());
                try (var client = dial.get(5, TimeUnit.SECONDS); var server = listener.accept();
                     var sender = client.openBi(Preamble.EMPTY)) {
                    sender.write(new byte[]{42});
                    sender.finish();
                    try (var receiver = server.acceptBi()) { assertArrayEquals(new byte[]{42}, receiver.readToEnd(2)); }
                    sender.stop(0);
                    server.close(23, "handed off");
                    var end = assertInstanceOf(SessionError.ApplicationClosed.class, client.closed().get(5, TimeUnit.SECONDS));
                    assertTrue(end.remote());
                    assertEquals(23, end.code());
                    assertEquals("handed off", end.reason());
                }
            }
        }
    }

    enum CommittedResult { QUEUED_SESSION, FALLBACK_RETURNED, FALLBACK_FAILED }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(CommittedResult.class)
    void lateInterruptionDeliversTheCommittedSetup(CommittedResult result) throws Exception {
        // HS-02a. Drive the same hub and setup.await() used by handlePipe, with delivery held after commit.
        var committed = new CountDownLatch(1);
        var deliver = new CompletableFuture<Void>();
        var setup = io.zmux.internal.loop.CarrierActionsTest.beforeResultDelivery(() -> {
            committed.countDown();
            deliver.join();
        });
        var failure = new IOException("fallback failed");
        var served = new java.util.concurrent.atomic.AtomicInteger();
        try (var loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = ListenerConfig.builder().session(config);
            if (result != CommittedResult.QUEUED_SESSION) {
                options.admission(Admission.builder(0, Admission.Decider.immediate((i, p) -> Admission.Decision.FALLBACK)).build())
                        .fallback(t -> {
                            served.incrementAndGet();
                            return result == CommittedResult.FALLBACK_FAILED ? CompletableFuture.failedFuture(failure) : null;
                        });
            }
            try (var listener = Zmux.listener(options.build())) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                FutureTask<IOException> receipt = new FutureTask<>(() -> {
                    try { setup.await(); return null; }
                    catch (IOException error) { return error; }
                    finally { assertTrue(Thread.currentThread().isInterrupted()); }
                });
                var caller = Thread.ofVirtual().start(receipt);
                try {
                    Object initialWait = awaitSetupParkOrReturn(caller, null);
                    assertNotNull(initialWait, "caller returned before setup started");
                    setup.receive(pair[1]);
                    listener.hub.external(loops.group().next(), pair[1], JoinHint.inBand(null), false, null,
                            io.zmux.internal.loop.ListenerHub.Entry.Stream.CARRIER, null, setup);
                    var dial = result == CommittedResult.QUEUED_SESSION ? workers.submit(() -> Zmux.start(pair[0], Role.CLIENT, config)) : null;
                    assertTrue(committed.await(5, TimeUnit.SECONDS));
                    assertEquals(dial == null ? 0 : 1, listener.queued.get());
                    assertEquals(dial == null ? 1 : 0, served.get());
                    caller.interrupt();
                    awaitSetupParkOrReturn(caller, initialWait);
                    deliver.complete(null);
                    assertSame(result == CommittedResult.FALLBACK_FAILED ? failure : null, receipt.get(5, TimeUnit.SECONDS));
                    if (dial != null) {
                        try (var client = dial.get(5, TimeUnit.SECONDS); var server = listener.accept();
                             var stream = client.openBi(Preamble.EMPTY)) {
                            stream.write(new byte[]{42});
                            stream.finish();
                            try (var peer = server.acceptBi()) { assertArrayEquals(new byte[]{42}, peer.readToEnd(2)); }
                        }
                    }
                } finally {
                    deliver.complete(null);
                    setup.refused(); // Unblock the waiter even if the fixture failed before handoff.
                }
            }
        }
    }

    /** A new CompletableFuture waiter or an early receipt proves the caller processed the interrupt. */
    private static Object awaitSetupParkOrReturn(Thread caller, Object previous) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (caller.isAlive()) {
            Object blocker = LockSupport.getBlocker(caller);
            if (blocker != null && blocker != previous && caller.getState() == Thread.State.WAITING) return blocker;
            if (System.nanoTime() >= deadline) fail("caller did not park waiting for the setup result");
            Thread.onSpinWait();
        }
        return null;
    }

    @Test void waitingCancellingAndRetiringPipesLeaveNoTerminalObservers() throws Exception {
        // HS-54.
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var clock = new ManualClock();
            var cfg = ListenerEntryTest.config(loops, clock.domain());
            try (var fixture = new SessionTestSupport.Fixture(cfg)) {
                var client = fixture.client;
                var server = fixture.server;
                int baseline = observers(client);
                int dependents = client.driver.closedFuture().getNumberOfDependents();
                var main = client.pipes().getFirst();
                for (int i = 0; i < 16; i++) {
                    var wait = main.closed();
                    assertEquals(baseline + 1, observers(client));
                    assertTrue(wait.cancel(false));
                    assertEquals(baseline, observers(client));
                }
                var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                var incoming = workers.submit(() -> { fixture.listener.handlePipe(io[1], JoinHint.inBand(null)); return true; });
                var pipe = client.addPipe(io[0], PipeOptions.defaults());
                assertTrue(incoming.get(5, TimeUnit.SECONDS));
                var retired = pipe.closed();
                assertEquals(baseline + 1, observers(client));
                // Finish the join's probes before aborting. PIPE_ABANDON may be acknowledged
                // immediately or after the peer's ACK delay, depending on when it sees EOF.
                SessionTestSupport.quiesce(fixture, clock);
                pipe.abort();
                SessionTestSupport.quiesce(fixture, clock);
                clock.advance(Duration.ofNanos((long) server.run(op -> CoreProbe.ackDelay(server.core))));
                retired.get(5, TimeUnit.SECONDS);
                assertEquals(baseline, observers(client));
                assertEquals(dependents, client.driver.closedFuture().getNumberOfDependents());
                assertFalse(server.driver.closedFuture().isDone());
            }
        }
    }

    private static int observers(ZmuxSession session) throws Exception {
        var count = new CompletableFuture<Integer>();
        assertTrue(session.driver.loop().tryExecute(() -> count.complete(io.zmux.internal.core.ObserverFixture.closedWaiters(session.core))));
        return count.get(5, TimeUnit.SECONDS);
    }

    @Test void joinCanBeWithdrawnAfterTakenWhileReplyIsOutstanding() throws Exception {
        // HS-01.
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ListenerEntryTest.config(loops);
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var server = listener.accept()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var reply = new CompletableFuture<io.zmux.carrier.PipeWriter.Completion>();
                var held = new io.zmux.carrier.PipeWriter() {
                    private boolean leading = true;
                    @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                        // The listener's parameters lead the carrier (SPEC.md 13.2 rule 7); the Reply is held.
                        if (leading) { leading = false; pair[1].writer().write(batch, done); return; }
                        reply.complete(done);
                    }
                    @Override public void close() { pair[1].writer().close(); }
                };
                var handle = listener.adapter().handle(PipeIo.of(pair[1].reader(), held), JoinHint.inBand(null));
                var adding = workers.submit(() -> client.addPipe(pair[0], PipeOptions.defaults()));
                var completion = reply.get(5, TimeUnit.SECONDS);
                try {
                    assertTrue(handle.taken().get(5, TimeUnit.SECONDS));
                    io.zmux.internal.spi.AdapterPorts.setup(handle).interrupt();
                    assertThrows(IOException.class, handle::awaitSetup);
                } finally { completion.failed(new IOException("withdrawn")); }
                assertThrows(java.util.concurrent.ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS));
                handle.closed().get(5, TimeUnit.SECONDS);
                assertEquals(1, server.pipes().size());
            }
        }
    }

    @Test void eitherThrowingJoinAuthorizationCallbackReleasesItsSlotAndBothHalves() throws Exception {
        // HS-07.
        for (boolean allow : new boolean[]{true, false}) {
            var called = new CountDownLatch(1);
            try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                AuthorizeJoin authorize = request -> {
                    if (allow) return true;
                    called.countDown();
                    throw new IllegalStateException("authorization");
                };
                var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).multipath(MultipathConfig.builder().pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).authorizeJoin(authorize).steadyAttachments(4).build()).security(SecurityConfig.builder().allowRecordMode((i, m, v) -> { if (!allow) return true; called.countDown(); throw new IllegalStateException("mode"); }).build())
                        .build();
                var rejected = new java.util.concurrent.atomic.AtomicInteger();
                try (var listener = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().maxPendingPerSource(2).build())
                        .onReject(info -> rejected.incrementAndGet()).rejection(RejectInfo.Action.STALL).build()).serve(NetworkTest.any());
                     var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var server = listener.accept()) {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var counted = new TakeoverTest.Counted();
                    var handled = listener.adapter().handle(counted.wrap(pair[1]), JoinHint.inBand(null));
                    var adding = workers.submit(() -> client.addPipe(pair[0], PipeOptions.defaults()));
                    assertTrue(called.await(5, TimeUnit.SECONDS));
                    assertThrows(IOException.class, handled::awaitSetup);
                    handled.closed().get(5, TimeUnit.SECONDS);
                    assertEquals(1, counted.readerCloses.get());
                    assertEquals(1, counted.writerCloses.get());
                    var slot = listener.adapter().reserve(null, null);
                    assertNotNull(slot);
                    slot.release();
                    assertThrows(java.util.concurrent.ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS));
                    assertEquals(1, server.pipes().size());
                    assertEquals(0, rejected.get());
                }
            }
        }
    }

    @Test void refusedReplyWithAStalledWriterIsClosedAtTheJoinDeadline() throws Exception {
        // HS-04.
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var clock = new ManualClock();
            var domain = clock.domain();
            var timeout = Duration.ofMillis(850);
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2)
                            .joinHeadroom(0)
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .timeouts(Timeouts.builder().joinTimeout(timeout).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ListenerEntryTest.config(loops, domain)); var server = listener.accept()) {
                var accepted = MemoryPipe.pair(Framing.BYTE_STREAM);
                var first = listener.adapter().handle(accepted[1], JoinHint.inBand(null));
                client.addPipe(accepted[0], PipeOptions.defaults());
                first.awaitSetup();
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var writing = new CompletableFuture<io.zmux.carrier.PipeWriter.Completion>();
                var writer = new io.zmux.carrier.PipeWriter() {
                    @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) { writing.complete(done); }
                    @Override public void close() {
                        writing.join().failed(new IOException("closed"));
                        pair[1].writer().close();
                    }
                };
                var counted = new TakeoverTest.Counted();
                var handled = listener.adapter().handle(counted.wrap(PipeIo.of(pair[1].reader(), writer)), JoinHint.inBand(null));
                var adding = workers.submit(() -> client.addPipe(pair[0], PipeOptions.defaults()));
                writing.get(5, TimeUnit.SECONDS);
                // The client's join deadline runs from here.
                SessionTestSupport.await(client, () -> client.pipes().size() == 3);
                // The stalled first write can be the listener's initial parameter offer.
                // Until it completes, the client still owns its original join deadline.
                SessionTestSupport.quiesce(client, server, clock);
                clock.advanceInSteps(ZmuxConfig.DEFAULT_JOIN_TIMEOUT.minusNanos(1), () -> SessionTestSupport.quiesce(client, server, clock));
                assertFalse(handled.closed().isDone());
                clock.advance(Duration.ofNanos(1));
                assertThrows(IOException.class, handled::awaitSetup);
                handled.closed().get(4, TimeUnit.SECONDS);
                assertEquals(1, counted.readerCloses.get());
                assertEquals(1, counted.writerCloses.get());
                assertEquals(2, server.pipes().size());
                assertThrows(java.util.concurrent.ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS));
                client.abort(0, "");
                server.abort(0, "");
            }
        }
    }

    @Test void acceptReleasesTheOnlyPendingSlotBeforeBootstrapSetupReturns() throws Exception {
        var reached = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var clock = new ManualClock();
        try (var serving = EventLoops.create(1); var dialing = EventLoops.create(1);
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var serverCfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(serving).clockDomain(clock.domain()).build()).build();
            var clientCfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(dialing).clockDomain(clock.domain()).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.builder().session(serverCfg).limits(ListenerLimits.builder().maxPending(1).build()).build())) {
                var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM);
                var lane = MemoryPipe.pair(Framing.BYTE_STREAM);
                var connection = new Object();
                var hint = JoinHint.inBand(null);
                var setup = listener.hub.reserve(null);
                assertNotNull(setup);
                io.zmux.internal.loop.CarrierActionsTest.beforeResultDelivery(setup, () -> {
                    reached.complete(null);
                    release.join();
                });
                assertTrue(setup.arrive());
                var inbound = bootstrap[1].withCarrierConn(connection);
                setup.receive(inbound);
                listener.hub.external(serving.group().next(), inbound, hint, false, null,
                        io.zmux.internal.loop.ListenerHub.Entry.Stream.CARRIER, null, setup);
                var opening = workers.submit(() -> Zmux.start(bootstrap[0].withCarrierConn(connection)
                        .withCapabilities(caps -> caps.laneOpener(() -> CompletableFuture.completedFuture(lane[0].writer()))), Role.CLIENT, clientCfg));
                try {
                    reached.get(5, TimeUnit.SECONDS);
                    try (var server = listener.accept()) {
                        var handling = listener.adapter().handle(PipeIo.of(lane[1].reader(), PipeIo.NO_WRITER).withCarrierConn(connection), hint);
                        release.complete(null);
                        try (var client = opening.get(5, TimeUnit.SECONDS)) {
                            io.zmux.internal.loop.CarrierActionsTest.openOutputLane(client.driver);
                            handling.awaitSetup();
                            // The listener counts the join after publishing the lane setup result.
                            var joins = new CompletableFuture<Long>();
                            assertTrue(server.driver.loop().tryExecute(() -> joins.complete(listener.stats().joins())));
                            assertEquals(1L, joins.get(5, TimeUnit.SECONDS));
                            assertNotNull(server.pipe(0));
                            client.abort(0, "");
                            server.abort(0, "");
                        }
                    } finally { release.complete(null); }
                } finally { release.complete(null); }
            }
        }
    }

    @SuppressWarnings("try") // Stop the accepting listener while the lane target is paused.
    @Test void closingListenerWithdrawsLaneQueuedOnAnotherSessionsLoop() throws Exception {
        // HS-04, HS-31, HS-52, HS-58.
        try (EventLoops serving = EventLoops.create(1); EventLoops arriving = EventLoops.create(1);
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            // Session time stands still: the reader's acknowledgement delay cannot confirm the lane
            // that is reset below, however long the test thread takes to get there (MULTIPATH.md:
            // a confirmed lane that ends fails its pipe, one not yet confirmed is only refused).
            var clock = new ManualClock();
            var cfg = ListenerEntryTest.config(serving, clock.domain());
            try (var boot = Zmux.listener(ListenerConfig.of(cfg));
                 var lanes = Zmux.listener(ListenerConfig.of(ListenerEntryTest.config(arriving)))) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var lane = MemoryPipe.pair(Framing.BYTE_STREAM);
                var connection = new Object();
                var dialing = workers.submit(() -> Zmux.start(pair[0].withCarrierConn(connection)
                        .withCapabilities(caps -> caps.laneOpener(() -> CompletableFuture.completedFuture(lane[0].writer()))), Role.CLIENT, cfg));
                boot.handlePipe(pair[1].withCarrierConn(connection), JoinHint.inBand(null));
                try (var client = dialing.get(5, TimeUnit.SECONDS); var server = boot.accept()) {
                    var key = server.core.lanes().key();
                    boot.drain("existing lanes continue");
                    for (int i = 0; i <= 2; i++) {
                        var started = new CompletableFuture<PipeReader.Sink>();
                        PipeReader reader = new PipeReader() {
                            @Override public void start(Sink s) { started.complete(s); }
                            @Override public void close() {}
                        };
                        // A foreign listener sees the same key; only boot is allowed to publish this lane.
                        var hub = (i == 0 ? lanes : boot).hub;
                        var handled = hub.reserve(null);
                        assertNotNull(handled);
                        assertTrue(handled.arrive());
                        // An accepted lane must have a matching sender for its PIPE_ACK positions.
                        hub.external(arriving.group().next(), PipeIo.of(i == 1 ? lane[1].reader() : reader, PipeIo.NO_WRITER).withCarrierConn(connection),
                                JoinHint.inBand(null), false, null, io.zmux.internal.loop.ListenerHub.Entry.Stream.CARRIER, null, handled);
                        if (i == 1) {
                            io.zmux.internal.loop.CarrierActionsTest.openOutputLane(client.driver);
                            handled.await();
                            // A slow test thread: the reader's acknowledgement delay has passed before the reset.
                            server.driver.loop().advanceTimersForTests(TimeUnit.SECONDS.toNanos(1)).get(5, TimeUnit.SECONDS);
                            SessionTestSupport.awaitTurns(3, server.driver.loop(), client.driver.loop());
                            io.zmux.internal.loop.CarrierActionsTest.resetInputLane(server.driver, i);
                            handled.closed().get(5, TimeUnit.SECONDS);
                            try (var sender = client.openBi(Preamble.EMPTY)) {
                                sender.write(new byte[]{12});
                                sender.finish();
                                try (var receiver = server.acceptBi(java.time.Duration.ofSeconds(5))) { assertArrayEquals(new byte[]{12}, receiver.readToEnd(2)); }
                            }
                            continue;
                        }
                        var sink = started.get(5, TimeUnit.SECONDS);
                        var resume = new CompletableFuture<Void>();
                        try {
                            if (i == 2) {
                                var paused = new CountDownLatch(1);
                                assertTrue(server.driver.executeCarrier(() -> { paused.countDown(); resume.join(); }));
                                assertTrue(paused.await(5, TimeUnit.SECONDS));
                            }
                            var bytes = java.nio.ByteBuffer.allocate(23).put((byte) 22);
                            io.zmux.internal.wire.FrameEncoder.pipeLane(bytes, key, 0, Math.max(1, i));
                            sink.onLent(bytes.flip(), () -> {});
                            SessionTestSupport.awaitTurns(1, arriving.group().next());
                            if (i == 2) boot.close();
                        } finally { resume.complete(null); }
                        assertThrows(IOException.class, handled::await);
                        handled.closed().get(5, TimeUnit.SECONDS);
                    }
                    var ended = new CountDownLatch(1);
                    io.zmux.adapter.Lanes.handleLane(PipeIo.of(new PipeReader() {
                        @Override public void start(Sink sink) {
                            var b = java.nio.ByteBuffer.allocate(23).put((byte) 22);
                            io.zmux.internal.wire.FrameEncoder.pipeLane(b, key, 0, 3);
                            sink.onLent(b.flip(), () -> {});
                        }
                        @Override public void close() { ended.countDown(); }
                    }, PipeIo.NO_WRITER).withCarrierConn(connection));
                    assertTrue(ended.await(5, TimeUnit.SECONDS), "process-wide lane survived the owning listener's stop");
                    assertEquals(0, lanes.stats().joins());
                    assertEquals(1, boot.stats().joins());
                    client.abort(0, "");
                    server.abort(0, "");
                }
            }
        }
    }

    @Test void readOnlySessionParametersCannotPublishABootstrap() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var listener = Zmux.listener(ListenerConfig.builder().session(ListenerEntryTest.config(loops)).limits(ListenerLimits.builder().maxPendingPerSource(2).build()).build())) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var counted = new TakeoverTest.Counted();
            var dialing = workers.submit(() -> Zmux.start(pair[0], Role.CLIENT, listener.config()));
            try {
                assertThrows(IOException.class, () -> listener.handlePipe(counted.wrap(PipeIo.of(pair[1].reader(), PipeIo.NO_WRITER)), JoinHint.inBand(null)));
                assertEquals(0, listener.queued.get());
                var slot = listener.adapter().reserve(null, null);
                assertNotNull(slot);
                slot.release();
            } finally { pair[1].writer().close(); dialing.cancel(true); }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void exporterFailureOrCancellationReleasesCarrierAndSourceSlot(boolean withdraw) throws Exception {
        // HS-01.
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ListenerEntryTest.config(loops);
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().maxPendingPerSource(2).build()).build();
            try (var listener = Zmux.listener(lc).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var server = listener.accept()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var counted = new TakeoverTest.Counted();
                var called = new CountDownLatch(1);
                var resume = new CompletableFuture<Void>();
                var incoming = counted.wrap(pair[1]).withCapabilities(caps -> caps.exporter((label, context, length) -> {
                    called.countDown();
                    if (withdraw) { resume.join(); return new byte[length]; }
                    throw new IllegalStateException("export failed");
                })).withCapabilities(caps -> caps.carrierSecure(true));
                var hint = JoinHint.inBand(null);
                var handled = listener.adapter().handle(incoming, hint);
                var adding = workers.submit(() -> client.addPipe(pair[0].withCapabilities(caps -> caps.exporter((l, c, n) -> new byte[n]).carrierSecure(true)),
                        PipeOptions.builder().recordMode(RecordMode.BOUND).build()));
                assertTrue(called.await(5, TimeUnit.SECONDS));
                if (withdraw) {
                    io.zmux.internal.spi.AdapterPorts.setup(handled).interrupt();
                    resume.complete(null);
                    assertThrows(InterruptedIOException.class, handled::awaitSetup);
                } else assertThrows(IOException.class, handled::awaitSetup);
                handled.closed().get(5, TimeUnit.SECONDS);
                assertEquals(1, counted.readerCloses.get());
                assertEquals(1, counted.writerCloses.get());
                var slot = listener.adapter().reserve(null, null);
                assertNotNull(slot);
                slot.release();
                assertThrows(java.util.concurrent.ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS));
                assertEquals(1, server.pipes().size());
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void withdrawalBeforeQueuedFallbackSkipsTheHostCall(boolean takeover) throws Exception {
        // HS-12.
        var decision = new CompletableFuture<Admission.Decision>();
        var deciding = new CountDownLatch(1);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        try (EventLoops loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder().session(ListenerEntryTest.config(loops))
                     .admission(Admission.builder(0, (i, p, deadline) -> { deciding.countDown(); return decision; }).build())
                     .fallback(t -> { calls.incrementAndGet(); t.detach(); return null; }).build())) {
            var counted = new TakeoverTest.Counted();
            var handled = listener.adapter().handle(counted.wrap(MemoryPipe.pair(Framing.BYTE_STREAM)[1]), JoinHint.inBand(null));
            assertTrue(deciding.await(5, TimeUnit.SECONDS));
            var paused = new CountDownLatch(1);
            var resume = new CompletableFuture<Void>();
            loops.group().next().execute(() -> { paused.countDown(); resume.join(); });
            try {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                decision.complete(takeover ? Admission.Decision.TAKEOVER : Admission.Decision.FALLBACK);
                io.zmux.internal.spi.AdapterPorts.setup(handled).interrupt();
            } finally { resume.complete(null); }
            assertEquals(AdmissionVerdict.CLOSE, handled.verdict().get(5, TimeUnit.SECONDS));
            assertThrows(InterruptedIOException.class, handled::awaitSetup);
            handled.closed().get(5, TimeUnit.SECONDS);
            assertEquals(0, calls.get());
            assertEquals(1, listener.stats().admission().closed());
            assertEquals(0, listener.stats().admission().takeover());
            assertEquals(0, listener.stats().admission().fallback());
            assertEquals(1, counted.readerCloses.get());
            assertEquals(1, counted.writerCloses.get());
        }
    }

    @Test void interruptionSettlesPendingFallbackWithOrWithoutDetach() throws Exception {
        // HS-02a, HS-12.
        for (boolean detach : new boolean[]{true, false}) {
            var entered = new CompletableFuture<Takeover>();
            var never = new CompletableFuture<Void>();
            try (var workers = Executors.newVirtualThreadPerTaskExecutor(); EventLoops loops = EventLoops.create(1);
                 var listener = Zmux.listener(ListenerConfig.builder().session(ListenerEntryTest.config(loops))
                         .admission(Admission.builder(0, Admission.Decider.immediate((i, p) -> Admission.Decision.FALLBACK)).build())
                         .fallback(t -> { if (detach) t.detach(); entered.complete(t); return never; }).build())) {
                var counted = new TakeoverTest.Counted();
                var handled = listener.adapter().handle(counted.wrap(MemoryPipe.pair(Framing.BYTE_STREAM)[1]), JoinHint.inBand(null));
                var host = entered.get(5, TimeUnit.SECONDS);
                var setup = io.zmux.internal.spi.AdapterPorts.setup(handled);
                var removed = new CountDownLatch(1);
                setup.onFinished(removed::countDown);
                var second = workers.submit(() -> assertThrows(InterruptedIOException.class, handled::awaitSetup));
                var first = workers.submit(() -> {
                    Thread.currentThread().interrupt();
                    return assertThrows(InterruptedIOException.class, handled::awaitSetup);
                });
                first.get(5, TimeUnit.SECONDS);
                second.get(5, TimeUnit.SECONDS);
                assertTrue(removed.await(5, TimeUnit.SECONDS));
                if (detach) {
                    assertEquals(0, counted.readerCloses.get() + counted.writerCloses.get());
                    host.pipe().reader().close();
                    host.pipe().writer().close();
                }
                handled.closed().get(5, TimeUnit.SECONDS);
                assertEquals(1, counted.readerCloses.get());
                assertEquals(1, counted.writerCloses.get());
                assertFalse(never.isDone());
            }
        }
    }

    @SuppressWarnings("try") // Exercise listener close while its owner is already running shutdown hooks.
    @Test void theOwnersShutdownHookAloneClosesARegisteredPendingTransport() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var listener = Zmux.listener(ListenerConfig.of(ListenerEntryTest.config(loops)))) {
            var stopping = new CountDownLatch(1);
            var resume = new CompletableFuture<Void>();
            var owner = loops.group().next();
            owner.execute(() -> owner.onShutdown(() -> { stopping.countDown(); resume.join(); }));
            var started = new CountDownLatch(1);
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var counted = new TakeoverTest.Counted();
            PipeReader reader = new PipeReader() {
                @Override public void start(Sink s) { pair[1].reader().start(s); started.countDown(); }
                @Override public void close() { pair[1].reader().close(); }
            };
            var handled = listener.adapter().handle(counted.wrap(pair[1].withHalves(reader, pair[1].writer())), JoinHint.inBand(null));
            TakeoverTest.reading(pair[0]); // the peer reads the listener's leading parameters
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var ended = new CountDownLatch(1);
            io.zmux.internal.spi.AdapterPorts.setup(handled).onFinished(ended::countDown);
            var closing = workers.submit(loops::close);
            try {
                assertTrue(stopping.await(5, TimeUnit.SECONDS));
                listener.close();
                assertEquals(1, ended.getCount());
            } finally { resume.complete(null); }
            closing.get(5, TimeUnit.SECONDS);
            assertThrows(IOException.class, handled::awaitSetup);
            handled.closed().get(5, TimeUnit.SECONDS);
            assertEquals(1, counted.readerCloses.get());
            assertEquals(1, counted.writerCloses.get());
        }
    }

    @Test void interruptWithdrawsPendingInputAndClosesItOnce() throws Exception {
        // HS-01, HS-02a.
        try (EventLoops loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build()))) {
            var started = new CountDownLatch(1);
            var closes = new java.util.concurrent.atomic.AtomicInteger();
            PipeReader reader = new PipeReader() {
                @Override public void start(Sink sink) { started.countDown(); }
                @Override public void close() { closes.incrementAndGet(); }
            };
            var handle = listener.adapter().handle(PipeIo.of(reader, PipeIo.NO_WRITER), JoinHint.inBand(null));
            var result = new CompletableFuture<Throwable>();
            Thread waiter = Thread.ofVirtual().start(() -> {
                try { handle.awaitSetup(); result.complete(null); }
                catch (IOException e) { result.complete(e); }
            });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            waiter.interrupt();
            assertInstanceOf(InterruptedIOException.class, result.get(5, TimeUnit.SECONDS));
            handle.closed().get(5, TimeUnit.SECONDS);
            assertEquals(1, closes.get());
        }
    }

    @SuppressWarnings("try") // Exercise listener shutdown with the combined handshake pending.
    @Test void pairedTransformIsCancelledByBothRequestsOrListenerClose() throws Exception {
        // HS-43.
        for (boolean stopListener : new boolean[]{false, true}) {
            var entered = new CountDownLatch(1);
            var handshake = new CompletableFuture<PipeIo>();
            try (EventLoops loops = EventLoops.create(2);
                 var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                         .inboundTransform((io, context) -> { entered.countDown(); return handshake; }).build())) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var token = SplitBootstrapTest.token(88);
                var down = listener.adapter().handle(PipeIo.of(PipeIo.NO_READER, pair[1].writer()), JoinHint.pair(token, false, null));
                var up = listener.adapter().handle(PipeIo.of(pair[1].reader(), PipeIo.NO_WRITER), JoinHint.pair(token, true, null));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                io.zmux.internal.spi.AdapterPorts.setup(up).interrupt();
                SessionTestSupport.awaitTurns(1, loops.group().next(), loops.group().next());
                assertFalse(handshake.isCancelled());
                if (stopListener) listener.close(); else io.zmux.internal.spi.AdapterPorts.setup(down).interrupt();
                assertThrows(IOException.class, down::awaitSetup);
                assertThrows(IOException.class, up::awaitSetup);
                assertThrows(java.util.concurrent.CancellationException.class, () -> handshake.get(3, TimeUnit.SECONDS));
                assertEquals(0, listener.queued.get());
                down.closed().get(5, TimeUnit.SECONDS);
                up.closed().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test void detachedFallbackEndsSetupWithItsStage() throws Exception {
        // HS-10.
        try (EventLoops loops = EventLoops.create(1)) {
            var supplied = new CompletableFuture<Takeover>();
            var reply = new CompletableFuture<Void>();
            var config = ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                    .admission(Admission.builder(0, Admission.Decider.immediate((info, prefix) -> Admission.Decision.fallback(null))).build())
                    .fallback(t -> { t.detach(); supplied.complete(t); return reply; }).build();
            try (var listener = Zmux.listener(config)) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var handled = listener.adapter().handle(pair[1], JoinHint.inBand(null));
                var fallback = supplied.get(5, TimeUnit.SECONDS);
                reply.complete(null);
                handled.awaitSetup();
                assertFalse(handled.closed().isDone());
                fallback.pipe().reader().close();
                fallback.pipe().writer().close();
                handled.closed().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @SuppressWarnings("try")
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void asynchronousWriterFlushIsAbortedAtTheLingerBound(boolean acknowledgesRelease) throws Exception {
        // HS-02, HS-50.
        var released = new CompletableFuture<Void>();
        var closing = new CountDownLatch(1);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var pipe = MemoryPipe.pair(Framing.BYTE_STREAM);
        class Flush implements io.zmux.carrier.PipeWriter {
            @Override public void write(io.zmux.carrier.OutboundBatch b, Completion c) { pipe[1].writer().write(b, c); }
            @Override public void close() { closing.countDown(); }
            @Override public void abort(Throwable cause) {
                calls.incrementAndGet();
                pipe[1].writer().abort(cause);
                released.complete(null);
            }
        }
        class Acknowledged extends Flush implements io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
            @Override public CompletableFuture<Void> released() { return released; }
        }
        io.zmux.internal.diag.Diagnostics.lingerForTests(java.time.Duration.ofMillis(50));
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                var opening = workers.submit(() -> Zmux.start(pipe[0], Role.CLIENT, cfg));
                var h = listener.adapter().handle(PipeIo.of(pipe[1].reader(), acknowledgesRelease ? new Acknowledged() : new Flush()), JoinHint.inBand(null));
                h.awaitSetup();
                try (var client = opening.get(5, TimeUnit.SECONDS); var server = listener.accept()) {
                    server.close();
                    assertTrue(closing.await(2, TimeUnit.SECONDS));
                    h.closed().get(1, TimeUnit.SECONDS);
                    assertEquals(1, calls.get());
                }
            }
        } finally { released.complete(null); io.zmux.internal.diag.Diagnostics.lingerForTests(java.time.Duration.ZERO); }
    }

    @Test void physicalLossAfterHelloBeforePlanningReturnsItsSlotOnce() throws Exception {
        var authorized = new CountDownLatch(1);
        var resume = new CompletableFuture<Void>();
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder()
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).authorizeJoin(request -> { authorized.countDown(); resume.join(); return true; }).steadyAttachments(4).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().maxPendingPerSource(2).build()).build()).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var server = listener.accept()) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                var handled = listener.adapter().handle(pair[1], JoinHint.inBand(null));
                var adding = workers.submit(() -> client.addPipe(pair[0], PipeOptions.defaults()));
                try {
                    assertTrue(authorized.await(5, TimeUnit.SECONDS));
                    io.zmux.internal.loop.CarrierActionsTest.loseCarrier(handled);
                } finally { resume.complete(null); }
                assertThrows(IOException.class, handled::awaitSetup);
                handled.closed().get(5, TimeUnit.SECONDS);
                assertThrows(java.util.concurrent.ExecutionException.class, () -> adding.get(5, TimeUnit.SECONDS));
                SessionTestSupport.awaitTurns(1, server.driver.loop());
                assertEquals(1, listener.stats().refused() + listener.stats().rejected());
                var slot = listener.adapter().reserve(null, null);
                assertNotNull(slot);
                slot.release();
            }
        } finally { resume.complete(null); }
    }

    @Test void closingTheAcceptQueueTellsTheClient() throws Exception {
        // HS-35.
        try (var loops = EventLoops.create(2)) {
            var clock = new ManualClock();
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build();
            for (boolean alreadyClosed : new boolean[]{true, false}) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                try (var listener = Zmux.listener(ListenerConfig.of(cfg))) {
                    if (alreadyClosed) listener.closeAccept();
                    // The client reads nothing before the listener's close is on the wire: its parameters
                    // and the close then arrive together, the order a slow dialing thread can also see.
                    // Zmux.open would then fail its wait for establishment, as documented; the close code
                    // is what HS-35 fixes, so the client session is taken before it is established.
                    var held = new HeldInput(pair[0].reader());
                    var role = io.zmux.internal.core.CoreConfig.Role.INITIATOR;
                    var io = pair[0].withHalves(held, pair[0].writer());
                    // Start the reader before admission. A first-record timeout would also fail
                    // awaitSetup, but would never exercise the accept queue.
                    try (var peer = Zmux.started(Zmux.startExternal(io, cfg, role, role))) {
                        var handled = listener.adapter().handle(pair[1], JoinHint.inBand(null));
                        if (alreadyClosed) assertThrows(IOException.class, handled::awaitSetup);
                        else {
                            handled.awaitSetup();
                            listener.closeAccept();
                        }
                        assertEquals(alreadyClosed ? 0 : 1, listener.stats().sessions());
                        var ended = peer.closed().get(5, TimeUnit.SECONDS);
                        if (alreadyClosed) {
                            assertEquals(0, assertInstanceOf(SessionError.TransportClosed.class, ended).code());
                        } else {
                            var closed = assertInstanceOf(SessionError.ApplicationClosed.class, ended);
                            assertEquals(0, closed.code());
                            assertEquals("listener closed", closed.reason());
                        }
                    }
                }
            }
        }
    }

    /** Holds what the carrier delivers until it ends, then hands it on as one chunk followed by the end. */
    static final class HeldInput implements PipeReader {
        private final PipeReader inner;
        private final java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        HeldInput(PipeReader inner) { this.inner = inner; }
        @Override public void start(Sink sink) {
            inner.start(new Sink() {
                @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) {
                    synchronized (bytes) { bytes.writeBytes(chunk.copy()); }
                    chunk.close();
                    consumed.run();
                }
                @Override public void onEnd() { release(); sink.onEnd(); }
                @Override public void onError(Throwable cause) { release(); sink.onError(cause); }
                private void release() {
                    byte[] all;
                    synchronized (bytes) { all = bytes.toByteArray(); }
                    if (all.length > 0) sink.onChunk(io.zmux.Chunk.of(java.nio.ByteBuffer.wrap(all)), () -> {});
                }
            });
        }
        @Override public void close() { inner.close(); }
    }

    @Test void requestEntryRequiresAnAcceptanceHeadOperation() throws Exception {
        // HS-17.
        var methods = java.util.Arrays.stream(io.zmux.adapter.ListenerAdapter.class.getDeclaredMethods())
                .filter(m -> m.getName().equals("handleRequest")).toList();
        assertEquals(1, methods.size());
        assertEquals(io.zmux.adapter.Upgrade.class, methods.getFirst().getParameterTypes()[4]);
        var request = io.zmux.internal.loop.ListenerHub.Entry.Request.class.getRecordComponents();
        assertEquals(io.zmux.adapter.Upgrade.class, request[2].getType());
        // An explicit Java null is still possible in any reference-typed parameter.
        try (var l = Zmux.listener(ListenerConfig.builder().limits(ListenerLimits.builder().maxPendingPerSource(2).build()).fallback(t -> { throw new AssertionError("headless takeover"); })
                .admission(Admission.builder(0, Admission.Decider.immediate((i,p) -> Admission.Decision.TAKEOVER)).build()).build())) {
            for (boolean reserved : new boolean[]{true, false}) {
                var closed = new CountDownLatch(2);
                var closes = new java.util.concurrent.atomic.AtomicInteger();
                var io = PipeIo.of(new PipeReader() {
                    @Override public void start(Sink sink) { fail("invalid request read"); }
                    @Override public void close() { closes.incrementAndGet(); closed.countDown(); }
                }, new io.zmux.carrier.PipeWriter() {
                    @Override public void write(io.zmux.carrier.OutboundBatch b, Completion c) { fail("invalid request wrote"); }
                    @Override public void close() { closes.incrementAndGet(); closed.countDown(); }
                });
                var source = TestAddr.peer("headless");
                var hint = JoinHint.inBand(source);
                if (reserved) {
                    var slot = l.adapter().reserve(source, null);
                    assertNotNull(slot);
                    assertThrows(NullPointerException.class, () -> slot.handleRequest(io, hint, null, null));
                } else assertThrows(NullPointerException.class, () -> l.adapter().handleRequest(io, hint, true, null, null));
                assertTrue(closed.await(3, TimeUnit.SECONDS));
                assertEquals(2, closes.get());
                var again = l.adapter().reserve(source, null);
                assertNotNull(again);
                again.release();
            }
            assertEquals(0, l.stats().admission().handshakeFailed());
            assertEquals(0, l.stats().admission().takeover());
        }
    }

    @Test void admissionHandlesAreBoundToTheirIssuingListener() {
        // HS-58. Only the issuing port constructs and consumes either public capability.
        for (var type : java.util.List.of(io.zmux.adapter.Slot.class, io.zmux.adapter.Handled.class)) {
            assertTrue(java.lang.reflect.Modifier.isFinal(type.getModifiers()));
            assertEquals(0, type.getConstructors().length);
            assertTrue(java.util.Arrays.stream(type.getDeclaredFields()).anyMatch(field ->
                    field.getType() == io.zmux.internal.spi.AdapterPorts.Listener.class
                            && java.lang.reflect.Modifier.isPrivate(field.getModifiers()) && java.lang.reflect.Modifier.isFinal(field.getModifiers())));
            for (var method : type.getMethods()) for (var parameter : method.getParameterTypes()) {
                assertNotEquals(ZmuxListener.class, parameter);
                assertNotEquals(io.zmux.adapter.ListenerAdapter.class, parameter);
                assertNotEquals(io.zmux.internal.spi.AdapterPorts.Listener.class, parameter);
            }
            for (var method : io.zmux.adapter.ListenerAdapter.class.getMethods())
                assertFalse(java.util.Arrays.asList(method.getParameterTypes()).contains(type));
        }
    }

    @Test void shutdownUsesTheSuppliedCodeOnlyForAcceptedSessions() throws Exception {
        // HS-35.
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.of(ZmuxConfig.builder()
                     .runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())).serve(NetworkTest.any());
             var acceptedPeer = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults()); var accepted = listener.accept();
             var queuedPeer = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ZmuxConfig.defaults())) {
            SessionTestSupport.await(loops, () -> listener.queued.get() == 1);
            var done = listener.shutdownAsync(23, "draining");
            var a = assertInstanceOf(SessionError.ApplicationClosed.class, acceptedPeer.closed().get(5, TimeUnit.SECONDS));
            var b = assertInstanceOf(SessionError.TransportClosed.class, queuedPeer.closed().get(5, TimeUnit.SECONDS));
            assertEquals(23, a.code());
            assertEquals("draining", a.reason());
            assertEquals(TransportError.CONNECTION_REFUSED, b.code());
            assertEquals("draining", b.reason());
            assertEquals(2, listener.stats().sessions());
            assertEquals(0, listener.stats().refused());
            assertNotNull(accepted.awaitClosed());
            done.get(5, TimeUnit.SECONDS);
        }
    }

    @Test void throwingFallbackReturnHookCompletesSetupAndRetiresBothHalves() throws Exception {
        // HS-07.
        var failure = new IllegalStateException("host stage cannot register completion");
        var stage = new CompletableFuture<Void>() {
            @Override public CompletableFuture<Void> whenComplete(java.util.function.BiConsumer<? super Void, ? super Throwable> hook) {
                throw failure;
            }
        };
        try (var l = Zmux.listener(ListenerConfig.builder().limits(ListenerLimits.builder().maxPendingPerSource(2).build())
                .admission(Admission.builder(0, Admission.Decider.immediate((i,p) -> Admission.Decision.FALLBACK)).build())
                .fallback(t -> stage).build())) {
            var counted = new TakeoverTest.Counted();
            var source = TestAddr.peer("return-hook");
            var h = l.adapter().handle(counted.wrap(MemoryPipe.pair(Framing.BYTE_STREAM)[1]), JoinHint.inBand(source));
            assertSame(failure, assertThrows(IOException.class, h::awaitSetup).getCause());
            h.closed().get(3, TimeUnit.SECONDS);
            assertEquals(1, counted.readerCloses.get());
            assertEquals(1, counted.writerCloses.get());
            var slot = l.adapter().reserve(source, null);
            assertNotNull(slot);
            slot.release();
        }
    }

    @Test void fallbackReturnIsTheSetupOutcome() throws Exception {
        // HS-07, HS-10, HS-11.
        for (boolean succeeds : new boolean[]{true, false}) {
            var failure = new IOException("host failed");
            try (var loops = EventLoops.create(1);
                 var listener = Zmux.listener(ListenerConfig.builder().session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build())
                         .admission(Admission.builder(0, Admission.Decider.immediate((i, p) -> Admission.Decision.FALLBACK)).build())
                         .fallback(t -> succeeds ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(failure)).build())) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                if (succeeds) listener.handlePipe(pair[1], JoinHint.inBand(null));
                else assertSame(failure, assertThrows(IOException.class, () -> listener.handlePipe(pair[1], JoinHint.inBand(null))));
            }
        }
    }

}
