package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.*;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(45)
class ListenerEndpointTest {
    static ZmuxConfig config(EventLoops loops) { return SessionTestSupport.config(loops,6); }
    static void exchange(ZmuxSession client, ZmuxSession server) throws Exception {
        try (var s = client.openBi(Preamble.EMPTY)) {
            s.write(new byte[] {8,5,2}); s.finish();
            try (var t = server.acceptBi(Duration.ofSeconds(3))) {
                assertArrayEquals(new byte[] {8,5,2},SessionTest.readAll(t)); t.write(new byte[] {4}); t.finish();
            }
            assertArrayEquals(new byte[] {4},SessionTest.readAll(s));
        }
    }
    static void closed(ZmuxSession a, ZmuxSession b) throws Exception {
        a.close(); b.close(); a.awaitClosed(); b.awaitClosed();
    }
    private static io.zmux.internal.loop.ListenerHub hub(ZmuxListener listener) throws Exception {
        var f = ZmuxListener.class.getDeclaredField("hub");
        f.setAccessible(true);
        return (io.zmux.internal.loop.ListenerHub) f.get(listener);
    }
    static int registered(ZmuxListener listener, String name) throws Exception {
        var hub = hub(listener);
        var route = hub.getClass().getDeclaredField(name); route.setAccessible(true);
        synchronized (hub) {
            var value = route.get(hub);
            if (name.equals("registry")) {
                var tickets = value.getClass().getDeclaredField("tickets"); tickets.setAccessible(true);
                value = tickets.get(value);
            }
            return value instanceof java.util.Map<?,?> map ? map.size() : ((java.util.Collection<?>)value).size();
        }
    }
    static void empty(ZmuxListener listener) throws Exception {
        SessionTestSupport.await(listener.config().runtime().eventLoops(), () -> registered(listener,"registrations") == 0 && registered(listener,"registry") == 0
                && registered(listener,"resources") == 0);
    }
    @Test void bothEndpointsJoinTheSameTcpSessionThroughTheirOwnListener() throws Exception {
        try (EventLoops loops = EventLoops.create(4)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any()); var b = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var client = a.open(DialOptions.tcp(b.localAddress()), Role.CLIENT); var server = b.accept(Duration.ofSeconds(3))) {
                assertEquals(16,((byte[])client.run(op -> client.core.locator().clone())).length);
                var fromResponder = server.addPipe(Zmux.dial(a.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                var fromInitiator = client.addPipe(Zmux.dial(b.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                assertEquals(PipeState.Outbound.ACTIVE, fromResponder.state().orElseThrow().outbound()); assertEquals(PipeState.Outbound.ACTIVE, fromInitiator.state().orElseThrow().outbound());
                assertThrows(java.net.SocketTimeoutException.class, () -> a.accept(Duration.ofMillis(20)),"a join must not create a second application session");
                exchange(client,server); exchange(server,client); closed(client,server);
            }
            Leaks.none(loops);
        }
    }
    @Test void initiatedExternalSessionAcceptsJoinsOnEveryFraming() throws Exception {
        try (EventLoops loops = EventLoops.create(4)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)); var b = Zmux.listener(ListenerConfig.of(cfg))) {
                var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM); b.adapter().handle(bootstrap[1], JoinHint.inBand(TestAddr.peer("bootstrap"))).closed();
                try (var client = a.start(bootstrap[0], Role.CLIENT); var server = b.accept(Duration.ofSeconds(3))) {
                    for (Framing framing : Framing.values()) {
                        var pair = MemoryPipe.pair(framing);
                        var lifetime = a.adapter().handle(pair[1],JoinHint.inBand(TestAddr.peer("joined"))).closed();
                        var joined = server.addPipe(pair[0], PipeOptions.defaults());
                        assertEquals(PipeState.Outbound.ACTIVE, joined.state().orElseThrow().outbound());
                        exchange(client,server);
                        joined.abort(); lifetime.toCompletableFuture().get(3,TimeUnit.SECONDS);
                    }
                    closed(client,server);
                }
            }
            Leaks.none(loops);
        }
    }
    @Test void duplicateResolutionRejoinsTheLosersRouteAndSurvivesBootstrapLoss() throws Exception {
        try (EventLoops loops = EventLoops.create(4)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any()); var b = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var a1 = a.open(DialOptions.tcp(b.localAddress()), Role.CLIENT); var b1 = b.accept(Duration.ofSeconds(3));
                 var b2 = b.open(DialOptions.tcp(a.localAddress()), Role.CLIENT); var a2 = a.accept(Duration.ofSeconds(3))) {
                try (var old = b2.openBi(Preamble.EMPTY)) {
                    old.write(new byte[] {7});
                    try (var accepted = a2.acceptBi(Duration.ofSeconds(3))) {
                        var ar = Zmux.resolveDuplicate(a1,a2,DuplicateTest.ids(1,2)); assertSame(a1,ar.survivor());
                        var cancel = new Cancellation();
                        var br = Zmux.resolveDuplicate(b1,b2,DuplicateTest.ids(2,1)
                                .withRejoin(new MemberSpec("", java.util.List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))),
                                        request -> {
                                            var socket = java.nio.channels.SocketChannel.open(a.localAddress());
                                            var pipe = io.zmux.carrier.PipeChannel.pipe(socket, socket, io.zmux.carrier.Framing.BYTE_STREAM, 65536);
                                            return new CarrierOpener.Opened(java.util.List.of(pipe));
                                        }).withCancellation(cancel));
                        assertSame(b1,br.survivor()); assertTrue(br.rejoinStarted());
                        var result = br.rejoin().completion().toCompletableFuture().get(4,TimeUnit.SECONDS);
                        assertNull(result.error()); assertEquals(Attempt.Disposition.CONFIRMED, result.disposition());
                        old.finish(); assertArrayEquals(new byte[] {7},SessionTest.readAll(accepted));
                        accepted.finish(); assertArrayEquals(new byte[0],SessionTest.readAll(old));
                        SessionTestSupport.await(a1, () -> a1.pipes().size() > 1);
                        a1.pipes().stream().filter(p -> p.id().value() == 0).findFirst().orElseThrow().abort();
                        exchange(a1,b1); exchange(b1,a1);
                    }
                }
                closed(a1,b1); closed(a2,b2);
            }
            Leaks.none(loops);
        }
    }
    @Test void tlsEndpointRegistersBeforeParametersAndSupportsReverseJoin() throws Exception {
        try (EventLoops loops = EventLoops.create(4)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server())).build()).serve(NetworkTest.any());
                 var b = Zmux.listener(ListenerConfig.builder().session(cfg).tls(TlsOptions.server(TestTls.server())).build()).serve(NetworkTest.any());
                 var client = a.open(DialOptions.tls(b.localAddress(), TlsOptions.client(TestTls.client(), "localhost")), Role.CLIENT); var server = b.accept(Duration.ofSeconds(3))) {
                var joined = server.addPipe(Zmux.dialTls(a.localAddress(), TlsOptions.client(TestTls.client(), "localhost"), DialOptions.DEFAULT), PipeOptions.defaults());
                assertEquals(PipeState.Outbound.ACTIVE, joined.state().orElseThrow().outbound()); exchange(client,server); closed(client,server);
            }
            Leaks.none(loops);
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void listenerCloseStopsJoiningButKeepsHandedOutSessionsUsable() throws Exception {
        try (EventLoops loops = EventLoops.create(3)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)); var b = Zmux.listener(ListenerConfig.of(cfg))) {
                var pair = MemoryPipe.pair(Framing.BYTE_STREAM); b.adapter().handle(pair[1], JoinHint.inBand(TestAddr.peer("bootstrap"))).closed();
                try (var client = a.start(pair[0], Role.CLIENT); var server = b.accept(Duration.ofSeconds(3))) {
                    assertTrue((Integer)client.run(op -> io.zmux.internal.core.ObserverFixture.closedWaiters(client.core)) > 0);
                    a.close(); exchange(client,server); empty(a);
                    assertEquals(0,(Integer)client.run(op -> io.zmux.internal.core.ObserverFixture.closedWaiters(client.core)));
                    var refused = MemoryPipe.pair(Framing.BYTE_STREAM);
                    a.adapter().handle(refused[1],JoinHint.inBand(TestAddr.peer("late"))).closed().toCompletableFuture().get(3,TimeUnit.SECONDS);
                    refused[0].reader().close(); refused[0].writer().close();
                    assertThrows(ListenerClosedException.class,() -> a.open(DialOptions.tcp(NetworkTest.any()), Role.CLIENT));
                    var unused = MemoryPipe.pair(Framing.BYTE_STREAM);
                    assertThrows(ListenerClosedException.class,() -> a.start(unused[0], Role.CLIENT));
                    unused[1].reader().close(); unused[1].writer().close();
                    closed(client,server);
                }
            }
            Leaks.none(loops);
        }
    }
    @Test void closeWakesBlockedAcceptAndEveryAcceptThenThrows() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var ex = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var listener = Zmux.listener(ListenerConfig.of(config(loops)));
            var blocked = ex.submit(() -> listener.accept());
            var timed = ex.submit(() -> listener.accept(Duration.ofSeconds(30)));
            Thread.sleep(20); listener.close();
            for (var waiter : java.util.List.of(blocked, timed)) {
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> waiter.get(1, TimeUnit.SECONDS));
                assertInstanceOf(ListenerClosedException.class, failure.getCause());
            }
            assertThrows(ListenerClosedException.class, () -> listener.accept(Duration.ZERO));
        }
    }
    @Test void failedExternalStartupRollsBackAllRoutingAndResources() throws Exception {
        var physical = new CompletableFuture<Void>();
        var memory = MemoryBudget.unlimited();
        try (EventLoops loops = EventLoops.create(2);
             var endpoint = Zmux.listener(ListenerConfig.builder().session(config(loops))
                     .memoryBudget(memory).build())) {
            var closed = new CountDownLatch(2);
            var readerCloses = new java.util.concurrent.atomic.AtomicInteger();
            var writerCloses = new java.util.concurrent.atomic.AtomicInteger();
            class Reader implements PipeReader, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
                @Override public void start(Sink sink) { throw new IllegalStateException("start failed"); }
                @Override public void close() { readerCloses.incrementAndGet(); closed.countDown(); }
                @Override public CompletionStage<Void> released() { return physical; }
            }
            class Writer implements PipeWriter, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
                @Override public void write(OutboundBatch data, Completion done) { done.failed(new java.io.IOException("not started")); }
                @Override public void close() { writerCloses.incrementAndGet(); closed.countDown(); }
                @Override public CompletionStage<Void> released() { return physical; }
            }
            try {
                assertThrows(java.io.IOException.class, () -> endpoint.start(PipeIo.of(new Reader(), new Writer()), Role.CLIENT));
                closed.await();
                long held = endpoint.adapter().memoryUsed();
                assertTrue(held > 0, "the carrier still owns its input reservation after close was called");
                memory.setLimit(held);
                var drained = new CompletableFuture<Void>();
                var hub = hub(endpoint);
                hub.beginShutdown("startup failure test");
                hub.onDrained(() -> drained.complete(null));
                physical.complete(null);
                drained.get(30, TimeUnit.SECONDS);
                assertEquals(0, registered(endpoint, "registrations"));
                assertEquals(0, registered(endpoint, "registry"));
                assertEquals(0, registered(endpoint, "resources"));
                // onDrained tracks registrations. CarrierCapacity refunds the reservation separately,
                // after the encoder and history have both drained.
                ListenerEntryTest.await(() -> endpoint.adapter().memoryUsed() == 0);
                assertEquals(0, endpoint.adapter().memoryUsed());
                assertEquals(1, readerCloses.get());
                assertEquals(1, writerCloses.get());
            } finally {
                physical.complete(null);
            }
        }
    }
    @Test void repeatedEndpointSessionsUnregisterWithoutRetainingClosedDrivers() throws Exception {
        try (EventLoops loops = EventLoops.create(3)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)); var b = Zmux.listener(ListenerConfig.of(cfg))) {
                for (int i=0;i<20;i++) {
                    var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM); b.adapter().handle(bootstrap[1], JoinHint.inBand(TestAddr.peer("repeat"))).closed();
                    try (var client = a.start(bootstrap[0], Role.CLIENT); var server = b.accept(Duration.ofSeconds(3))) {
                        assertEquals(1,registered(a,"registry")); assertEquals(1,registered(b,"registry"));
                        closed(client,server);
                    }
                    empty(a); empty(b);
                }
            }
            Leaks.none(loops);
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void closedLoopGroupRejectsBeforeDialAndReturnsExternalTransportOwnership() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var target = new java.net.ServerSocket()) {
            var cfg = config(loops);
            try (var endpoint = Zmux.listener(ListenerConfig.of(cfg))) {
                target.bind(NetworkTest.any()); target.setSoTimeout(100);
                var address = (java.net.InetSocketAddress)target.getLocalSocketAddress(); loops.close();
                assertThrows(IllegalStateException.class,() -> endpoint.open(DialOptions.tcp(address), Role.CLIENT));
                assertThrows(IllegalStateException.class,() -> endpoint.open(DialOptions.tls(address, TlsOptions.client(TestTls.client(), "localhost")), Role.CLIENT));
                assertThrows(IllegalStateException.class,() -> Zmux.start(Zmux.dial(address, DialOptions.from(cfg)), Role.CLIENT, cfg));
                assertThrows(IllegalStateException.class,() -> Zmux.start(Zmux.dialTls(address, TlsOptions.client(TestTls.client(), "localhost"), DialOptions.from(cfg)), Role.CLIENT, cfg));
                assertThrows(java.net.SocketTimeoutException.class,target::accept,"no socket should have been dialled");
                for (int mode=0;mode<3;mode++) {
                    var closes = new java.util.concurrent.atomic.AtomicInteger();
                    PipeReader reader = new PipeReader() { @Override public void start(Sink sink) { fail("reader started"); } @Override public void close() { closes.incrementAndGet(); } };
                    PipeWriter writer = new PipeWriter() {
                        @Override public void write(io.zmux.carrier.OutboundBatch data, Completion done) { fail("writer started"); }
                        @Override public void close() { closes.incrementAndGet(); }
                    };
                    PipeIo carrier = PipeIo.of(reader,writer); int kind = mode;
                    assertThrows(IllegalStateException.class,() -> {
                        if (kind==0) endpoint.start(carrier, Role.CLIENT); else if (kind==1) endpoint.start(carrier, Role.AUTO); else Zmux.start(carrier, Role.CLIENT, cfg);
                    });
                    assertEquals(2,closes.get());
                }
                empty(endpoint);
            }
        }
    }
    @Test void symmetricSessionsAdvertiseRoutesWithoutEnteringTheAcceptQueue() throws Exception {
        try (EventLoops loops = EventLoops.create(3)) {
            var cfg = config(loops);
            try (var a = Zmux.listener(ListenerConfig.of(cfg)); var b = Zmux.listener(ListenerConfig.of(cfg))) {
                var bootstrap = MemoryPipe.pair(Framing.BYTE_STREAM);
                var remote = CompletableFuture.supplyAsync(() -> {
                    try { return b.start(bootstrap[1], Role.AUTO); } catch(java.io.IOException e) { throw new CompletionException(e); }
                }, r -> Thread.ofVirtual().start(r));
                try (var first = a.start(bootstrap[0], Role.AUTO); var second = remote.get(3,TimeUnit.SECONDS)) {
                    first.membership().designateDialer(true); second.membership().designateDialer(false);
                    assertThrows(java.net.SocketTimeoutException.class, () -> a.accept(Duration.ofMillis(10))); assertThrows(java.net.SocketTimeoutException.class, () -> b.accept(Duration.ofMillis(10)));
                    var extra = MemoryPipe.pair(Framing.BYTE_STREAM); a.adapter().handle(extra[1], JoinHint.inBand(TestAddr.peer("joined"))).closed();
                    var joined = second.addPipe(extra[0],PipeOptions.defaults());
                    assertEquals(PipeState.Outbound.ACTIVE, joined.state().orElseThrow().outbound()); exchange(first,second); closed(first,second);
                }
                empty(a); empty(b);
            }
            Leaks.none(loops);
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void inboundCloseReturnsBothHalvesEvenIfReaderCloseFails() throws Exception {
        for (boolean stopped : new boolean[] {false,true}) try (EventLoops loops = EventLoops.create(1)) {
            var cfg = config(loops);
            try (var endpoint = Zmux.listener(ListenerConfig.of(cfg))) {
                if (stopped) loops.close();
                var started = new CompletableFuture<Void>();
                var reads = new java.util.concurrent.atomic.AtomicInteger(); var writes = new java.util.concurrent.atomic.AtomicInteger();
                PipeReader reader = new PipeReader() {
                    @Override public void start(Sink sink) { started.complete(null); }
                    @Override public void close() { reads.incrementAndGet(); throw new IllegalStateException("adapter close failed"); }
                };
                PipeWriter writer = new PipeWriter() {
                    @Override public void write(io.zmux.carrier.OutboundBatch bytes, Completion done) { done.completed(); }
                    @Override public void close() { writes.incrementAndGet(); }
                };
                PipeIo carrier = PipeIo.of(reader, writer);
                var rejected = endpoint.adapter().handle(carrier, JoinHint.inBand(TestAddr.peer("rejected"))).closed().toCompletableFuture();
                if (stopped) {
                    assertThrows(ExecutionException.class, () -> rejected.get(5, TimeUnit.SECONDS));
                    assertFalse(started.isDone());
                } else {
                    started.get(5, TimeUnit.SECONDS);
                    endpoint.close();
                    rejected.get(5, TimeUnit.SECONDS);
                }
                assertEquals(1,reads.get()); assertEquals(1,writes.get()); empty(endpoint);
            }
        }
    }
}

