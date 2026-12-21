package io.zmux.quic;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.CarrierKind;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.MultipathConfig;
import io.zmux.PipeAuth;
import io.zmux.PipeOptions;
import io.zmux.Preamble;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduler;
import io.zmux.Scheduling;
import io.zmux.SessionError;
import io.zmux.ShapingConfig;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxPipe;
import io.zmux.ZmuxReceiveStream;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class QuicTest {
    @BeforeAll static void tls() throws Exception { TestTls.init(); }
    static InetSocketAddress any() { return new InetSocketAddress("127.0.0.1", 0); }
    static byte[] read(ZmuxReceiveStream stream) throws Exception {
        var output = new ByteArrayOutputStream(); ByteBuffer buffer = ByteBuffer.allocate(65536);
        while (stream.read(buffer.clear()) >= 0) { buffer.flip(); output.write(buffer.array(), 0, buffer.remaining()); }
        return output.toByteArray();
    }
    static void transfer(ExecutorService workers, ZmuxSession client, ZmuxSession server, int count, int size) throws Exception {
        var incoming = workers.submit(() -> {
            var jobs = new ArrayList<Future<?>>();
            var accepted = new ArrayList<ZmuxStream>();
            try {
                for (int i=0; i<count; i++) {
                    ZmuxStream stream = server.acceptBi(); accepted.add(stream);
                    jobs.add(workers.submit(() -> {
                        try (stream) {
                            byte[] bytes = read(stream);
                            stream.write(MessageDigest.getInstance("SHA-256").digest(bytes)); stream.finish();
                        }
                        return null;
                    }));
                }
                for (Future<?> job : jobs) job.get(20, TimeUnit.SECONDS);
            } finally {
                for (var job : jobs) if (!job.isDone()) job.cancel(true);
                // A task cancelled before it starts never enters its try-with-resources.
                for (var stream : accepted) stream.close();
            }
            return null;
        });
        var jobs = new ArrayList<Future<?>>();
        try {
            for (int i=0; i<count; i++) {
                int seed = i;
                jobs.add(workers.submit(() -> {
                    byte[] bytes = new byte[size]; new Random(seed).nextBytes(bytes);
                    try (ZmuxStream stream = client.openBi(Preamble.EMPTY)) {
                        stream.write(bytes); stream.finish();
                        assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(bytes), read(stream));
                    }
                    return null;
                }));
            }
            for (Future<?> job : jobs) job.get(20, TimeUnit.SECONDS);
            incoming.get(20, TimeUnit.SECONDS);
        } finally {
            for (var job : jobs) if (!job.isDone()) job.cancel(true);
            if (!incoming.isDone()) incoming.cancel(true);
        }
    }
    @Test void sessionsAndLanesUseRealQuicStreams() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                ZmuxSession client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                ZmuxSession accepted = listener.accept(Duration.ofSeconds(10)); assertNotNull(accepted);
                assertEquals("qmux-02", client.info().applicationProtocol());
                assertTrue(listener.adapter().memoryUsed() >= options.connectionWindow());
                transfer(workers, client, accepted, 16, 256 << 10);
                assertTrue(client.observation().pipeStats().getFirst().lanesOut() > 1, "outbound lanes were not opened");
                var laneStats = client.observation().pipeStats().getFirst();
                assertEquals(laneStats.lanesOut(), laneStats.lanes().size());
                assertEquals(laneStats.bytesSent(), laneStats.lanes().stream().mapToLong(l -> l.positionSent().orElseThrow()).sum(),
                        "the pipe's position is the sum over its lanes");
                transfer(workers, accepted, client, 4, 64 << 10);
                client.close();
                SessionError error = accepted.awaitClosed();
                assertInstanceOf(SessionError.ApplicationClosed.class, error);
                client.awaitClosed();
            }
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }
    /** A lane's records, its PIPE_LANE record included, are records of the pipe: its shaper plans and delays them. */
    @Test void laneRecordsGoThroughThePipesShaper() throws Exception {
        var lanes = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        io.zmux.shaping.ShaperFactory delayAll = p -> new io.zmux.shaping.Shaper() {
            @Override public java.util.Set<io.zmux.shaping.Capability> capabilities() { return java.util.EnumSet.of(io.zmux.shaping.Capability.PLAN); }
            @Override public io.zmux.shaping.RecordCursor beginRecords() {
                return new io.zmux.shaping.RecordCursor() {
                    private long lane;
                    @Override public io.zmux.shaping.RecordPlan sample(io.zmux.shaping.RecordView view) {
                        lane = view.lane();
                        return new io.zmux.shaping.RecordPlan().delayNanos(200_000);
                    }
                    @Override public void finish(int accepted) { if (accepted > 0) lanes.add(lane); }
                };
            }
            @Override public void onEvent(io.zmux.shaping.Event event, io.zmux.shaping.Effects effects) {}
        };
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var ccfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).shaping(ShapingConfig.builder().shaper(delayAll).build()).build();
            // The client delays even its transport parameters. Keep the listener's first-record
            // deadline independent of when the client gets CPU to deliver that first write.
            var clock = new SetupClock();
            var scfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain).build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(scfg));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                ZmuxSession client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(ccfg)).get(10, TimeUnit.SECONDS);
                ZmuxSession accepted = listener.accept(Duration.ofSeconds(10)); assertNotNull(accepted);
                clock.resume();
                transfer(workers, client, accepted, 16, 256 << 10);
                assertTrue(client.observation().pipeStats().getFirst().lanesOut() > 1, "outbound lanes were not opened");
                var laneStats = client.observation().pipeStats().getFirst();
                assertEquals(laneStats.lanesOut(), laneStats.lanes().size());
                assertEquals(laneStats.bytesSent(), laneStats.lanes().stream().mapToLong(l -> l.positionSent().orElseThrow()).sum(),
                        "the pipe's position is the sum over its lanes");
                assertTrue(lanes.stream().anyMatch(l -> l > 0), "records of lanes other than 0 were planned: " + lanes);
                client.close();
                accepted.awaitClosed();
                client.awaitClosed();
            }
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }

    /** Both sides' shaper factories see their QUIC pipes as quic, from the configuration. */
    @Test void quicPipesAreShapedAsQuic() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var seenClient = new CopyOnWriteArrayList<io.zmux.shaping.ShapedPipe>();
            var seenServer = new CopyOnWriteArrayList<io.zmux.shaping.ShapedPipe>();
            var ccfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .shaping(ShapingConfig.builder().shaper(p -> { seenClient.add(p); return null; }).build()).build();
            var clock = new SetupClock();
            var scfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain).build())
                    .shaping(ShapingConfig.builder().shaper(p -> { seenServer.add(p); return null; }).build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(scfg));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                ZmuxSession client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(ccfg)).get(10, TimeUnit.SECONDS);
                ZmuxSession accepted = listener.accept(Duration.ofSeconds(10)); assertNotNull(accepted);
                clock.resume();
                transfer(workers, client, accepted, 1, 1024);
                transfer(workers, accepted, client, 1, 1024);
                assertFalse(seenClient.isEmpty()); assertFalse(seenServer.isEmpty());
                for (var p : seenClient) assertEquals(CarrierKind.QUIC, p.carrier(), p.toString());
                for (var p : seenServer) assertEquals(CarrierKind.QUIC, p.carrier(), p.toString());
                assertEquals(CarrierKind.QUIC, client.pipes().getFirst().stats().orElseThrow().carrier());
                client.close(); accepted.awaitClosed(); client.awaitClosed();
            }
        }
    }

    @Test void joinsOnAnotherConnectionAndSurvivesItsPeerConnectionLoss() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(3).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                    .scheduling(Scheduling.builder().scheduler(Scheduler.SPREAD_ETA).noProbation().build()).build();
            var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                var client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                var accepted = listener.accept(Duration.ofSeconds(10)); assertNotNull(accepted);
                var original = endpoint.connections().getFirst();
                var pipe = endpoint.dialAsync(server.address(), "localhost", client).thenApply(value -> {
                    assertFalse(original.eventLoop().inEventLoop(), "application callback ran on the native event loop");
                    return value;
                }).toCompletableFuture().get(10, TimeUnit.SECONDS);
                ZmuxPipe joined = client.addPipe(pipe, PipeOptions.defaults());
                assertTrue(joined.id().value() > 0); assertEquals(2, client.pipes().size());
                transfer(workers, client, accepted, 8, 256 << 10);
                original.close().sync();
                transfer(workers, client, accepted, 4, 256 << 10);
                client.close(); accepted.close(); client.awaitClosed(); accepted.awaitClosed();
            }
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }
    @Test void invalidHostnameIsRejected() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build(); var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                assertThrows(ExecutionException.class, () -> endpoint.connectAsync(server.address(), "wrong.invalid", ConnectOptions.standalone(config))
                        .toCompletableFuture().get(10, TimeUnit.SECONDS));
            }
        }
    }
    @Test void endpointCloseCompletesPendingConnectAndRejectsNewOperations() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var blackhole = new java.net.DatagramSocket(any())) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var endpoint = new QuicClient(TestTls.client, QuicOptions.defaults());
            try {
                var pending = endpoint.connectAsync((InetSocketAddress) blackhole.getLocalSocketAddress(), "localhost", ConnectOptions.standalone(config));
                endpoint.close();
                assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
                assertThrows(ExecutionException.class, () -> endpoint.connectAsync((InetSocketAddress) blackhole.getLocalSocketAddress(), "localhost", ConnectOptions.standalone(config))
                        .toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertTrue(endpoint.connections().isEmpty());
            } finally { endpoint.close(); }
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void cancellingAConnectAndClosingFromACompletionDoNotBlock() throws Exception {
        try (EventLoops loops = EventLoops.create(1); var blackhole = new java.net.DatagramSocket(any())) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.defaults();
            try (var endpoint = new QuicClient(TestTls.client, options)) {
                var pending = endpoint.connectAsync((InetSocketAddress) blackhole.getLocalSocketAddress(), "localhost", ConnectOptions.standalone(config));
                assertTrue(pending.cancel(false)); assertTrue(pending.isCancelled());
            }
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                CompletableFuture<Void> callback = new CompletableFuture<>();
                endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).whenComplete((session, error) -> {
                    try { if (error != null) throw new CompletionException(error); endpoint.close(); callback.complete(null); }
                    catch (Throwable failure) { callback.completeExceptionally(failure); }
                });
                callback.get(10, TimeUnit.SECONDS);
                ZmuxSession accepted = listener.accept(Duration.ofSeconds(5));
                if (accepted != null) { accepted.close(); accepted.awaitClosed(); }
            }
        }
    }

    @Test void splitKeepsTokenWhileNativeStreamCloseIsQueued() throws Exception {
        try (var loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.defaults();
            var stages = new java.util.concurrent.LinkedBlockingQueue<CompletableFuture<io.zmux.carrier.PipeIo>>();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var splits = Zmux.listener(ListenerConfig.builder().session(config).inboundTransform((io, ctx) -> {
                     var stage = new CompletableFuture<io.zmux.carrier.PipeIo>();
                     stages.add(stage);
                     return stage;
                 }).build());
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options);
                 var client = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                 var accepted = listener.accept(Duration.ofSeconds(5))) {
                assertNotNull(accepted);
                var connection = endpoint.connections().getFirst();
                var owner = connection.pipeline().get(ConnectionCarrier.class);
                String key = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[16]);
                for (int i = 0; i < 2; i++) {
                    var stream = connection.createStream(io.netty.handler.codec.quic.QuicStreamType.UNIDIRECTIONAL,
                            new io.netty.channel.ChannelInitializer<io.netty.handler.codec.quic.QuicStreamChannel>() {
                                @Override protected void initChannel(io.netty.handler.codec.quic.QuicStreamChannel channel) {
                                    channel.pipeline().addLast(new StreamCarrier(channel, owner.host(), false, true));
                                }
                            }).sync().getNow();
                    var down = stream.pipeline().get(StreamCarrier.class).io(owner).withCapabilities(caps -> caps.applicationProtocol(""));
                    var memory = io.zmux.carrier.MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
                    var writer = splits.adapter().handle(down, JoinHint.pair(key, false, null));
                    var reader = splits.adapter().handle(memory[0].withHalves(memory[0].reader(), null), JoinHint.pair(key, true, null));
                    var stage = stages.poll(5, TimeUnit.SECONDS);
                    assertNotNull(stage);
                    var resume = new CompletableFuture<Void>();
                    var paused = new java.util.concurrent.CountDownLatch(1);
                    stream.eventLoop().execute(() -> { paused.countDown(); resume.join(); });
                    try {
                        assertTrue(paused.await(5, TimeUnit.SECONDS));
                        stage.completeExceptionally(new java.io.IOException("refused"));
                        assertThrows(java.io.IOException.class, writer::awaitSetup);
                        var retry = splits.adapter().handle(memory[1].withHalves(null, memory[1].writer()), JoinHint.pair(key, false, null));
                        retry.closed().get(5, TimeUnit.SECONDS);
                        assertThrows(java.io.IOException.class, retry::awaitSetup);
                        assertFalse(reader.closed().isDone());
                        assertFalse(writer.closed().isDone());
                    } finally { resume.complete(null); }
                    writer.closed().get(5, TimeUnit.SECONDS);
                    reader.closed().get(5, TimeUnit.SECONDS);
                    assertTrue(stream.closeFuture().isDone());
                }
                assertEquals(1, client.pipes().size());
            }
        }
    }

    @Test void readerStartingAfterNativeStreamFailureStillReceivesTheFailure() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build(); var options = QuicOptions.defaults();
            try (var listener = Zmux.listener(ListenerConfig.of(config));
                 var server = new QuicServer(any(), TestTls.server, options, listener);
                 var endpoint = new QuicClient(TestTls.client, options)) {
                var session = endpoint.connectAsync(server.address(), "localhost", ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
                var accepted = listener.accept(Duration.ofSeconds(5)); assertNotNull(accepted);
                var connection = endpoint.connections().getFirst();
                var stream = connection.createStream(io.netty.handler.codec.quic.QuicStreamType.BIDIRECTIONAL,
                        new io.netty.channel.ChannelInitializer<io.netty.handler.codec.quic.QuicStreamChannel>() {
                            @Override protected void initChannel(io.netty.handler.codec.quic.QuicStreamChannel channel) {
                                channel.pipeline().addLast(new StreamCarrier(channel, connection.pipeline().get(ConnectionCarrier.class).host(), true, true));
                            }
                        }).sync().getNow();
                var pipeIo = stream.pipeline().get(StreamCarrier.class).io(connection.pipeline().get(ConnectionCarrier.class));
                stream.close().sync();
                CompletableFuture<Throwable> failure = new CompletableFuture<>();
                pipeIo.reader().start(new io.zmux.carrier.PipeReader.Sink() {
                    @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { Runnable release = () -> { chunk.close(); consumed.run(); }; release.run(); failure.completeExceptionally(new AssertionError("unexpected data")); }
                    @Override public void onEnd() { failure.completeExceptionally(new AssertionError("failure mistaken for FIN")); }
                    @Override public void onError(Throwable error) { failure.complete(error); }
                });
                assertInstanceOf(java.io.IOException.class, failure.get(5, TimeUnit.SECONDS));
                session.close(); accepted.close(); session.awaitClosed(); accepted.awaitClosed();
            }
            assertEquals(0, io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops));
        }
    }

}
