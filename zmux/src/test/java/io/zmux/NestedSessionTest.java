package io.zmux;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.PipeIo;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(40)
class NestedSessionTest {
    static Pair tcp(ZmuxConfig config) throws Exception {
        try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(NetworkTest.any())) {
            ZmuxSession client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config);
            return new Pair(client, listener.accept(Duration.ofSeconds(5)));
        }
    }
    /** Views that the application keeps of one outer stream take the whole loan allowance. */
    @Test void heldViewsOfAnotherStreamDoNotStopANestedSession() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var budget = MemoryBudget.unlimited();
            var config = ZmuxConfig.builder().memoryBudget(budget).runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var outer = Pair.memory(config)) {
                var accepting = workers.submit(() -> Zmux.start(Zmux.streamPipe(outer.server().acceptBi()), Role.SERVER, config));
                try (var client = Zmux.start(outer.client().openPipeStream(Preamble.EMPTY), Role.CLIENT, config);
                     var server = accepting.get(5, TimeUnit.SECONDS); var sending = client.openBi(Preamble.EMPTY)) {
                    sending.write(new byte[] {1});
                    var receiving = server.acceptBi();
                    var other = outer.client().openUni(Preamble.EMPTY);
                    other.write(new byte[512 << 10]);
                    var source = outer.server().acceptUni();
                    budget.setLimit(0);
                    var held = new java.util.ArrayList<Chunk>();
                    assertThrows(ChunkBudgetException.class, () -> { while (true) held.add(source.readChunk(1)); });
                    byte[] payload = new byte[1 << 20];
                    new Random(13).nextBytes(payload);
                    var writing = workers.submit(() -> { sending.write(payload); sending.finish(); return null; });
                    assertEquals(1, receiving.read(new byte[1], 0, 1));
                    assertArrayEquals(payload, receiving.inputStream().readAllBytes());
                    writing.get(10, TimeUnit.SECONDS);
                    assertEquals(1, source.read(new byte[1], 0, 1), "a copying read goes on as well");
                    held.forEach(Chunk::close);
                }
            }
        }
    }

    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void nestedSessionsUseOwnedBuffersAndPreserveOuterOwnership() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            for (boolean tcp : new boolean[] {false, true}) try (var outer = tcp ? tcp(config) : Pair.memory(config)) {
                var accepting = workers.submit(() -> {
                    ZmuxStream stream = outer.server().acceptBi();
                    assertTrue(stream.preamble().isPipeCarrier());
                    return Zmux.start(Zmux.streamPipe(stream), Role.SERVER, config);
                });
                var carrier = outer.client().openPipeStream(Preamble.EMPTY);
                try (var client = Zmux.start(carrier, Role.CLIENT, config);
                     var server = accepting.get(5, TimeUnit.SECONDS)) {
                    assertSame(outer.client().driver.loop(), client.driver.loop());
                    assertSame(outer.server().driver.loop(), server.driver.loop());
                    byte[] payload = new byte[2 << 20]; new Random(12).nextBytes(payload);
                    var reader = workers.submit(() -> {
                        try (var stream = server.acceptBi()) {
                            for (Chunk chunk; (chunk = stream.readChunk(65536)) != null;) stream.writeChunk(chunk);
                            stream.finish();
                        }
                        return null;
                    });
                    try (var stream = client.openBi(Preamble.EMPTY)) {
                        var writing = workers.submit(() -> { stream.writeChunk(Chunk.of(ByteBuffer.wrap(payload))); stream.finish(); return null; });
                        ByteArrayOutputStream received = new ByteArrayOutputStream();
                        for (Chunk chunk; (chunk = stream.readChunk(65536)) != null;) {
                            try (Chunk owned = chunk) { received.writeBytes(owned.copy()); }
                        }
                        writing.get(10, TimeUnit.SECONDS); assertArrayEquals(payload, received.toByteArray());
                    }
                    reader.get(10, TimeUnit.SECONDS);
                    client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
                }
                // Closing the inner session does not close its outer session.
                try (var stream = outer.client().openBi(Preamble.EMPTY)) {
                    stream.write(new byte[] {7}); stream.finish();
                    try (var peer = outer.server().acceptBi(Duration.ofSeconds(5)); Chunk chunk = peer.readChunk(1)) {
                        chunk.withBuffer(data -> assertEquals(7, data.get()));
                    }
                }
            }
            Leaks.none(loops);
        }
    }
    @Test void openPipeStreamCarriesOpenInfoAndApplicationTlvs() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var outer = Pair.memory(config)) {
                var accepted = new CompletableFuture<ZmuxStream>();
                var accepting = workers.submit(() -> {
                    ZmuxStream stream = outer.server().acceptBi(Duration.ofSeconds(5));
                    accepted.complete(stream);
                    return Zmux.start(Zmux.streamPipe(stream), Role.SERVER, config);
                });
                var tlv = new Preamble.Tlv(0x1001, new byte[] {9, 8});
                var carrier = outer.client().openPipeStream(Preamble.builder().openInfo("dst:7".getBytes(UTF_8)).tlv(tlv).build());
                try (var unused = Zmux.start(carrier, Role.CLIENT, config); var unused2 = accepting.get(5, TimeUnit.SECONDS)) {
                    Preamble p = accepted.get().preamble();
                    assertTrue(p.isPipeCarrier());
                    assertArrayEquals("dst:7".getBytes(UTF_8), p.openInfo());
                    assertEquals(1, p.tlvs().size());
                    assertEquals(0x1001, p.tlvs().getFirst().type());
                    assertArrayEquals(new byte[] {9, 8}, p.tlvs().getFirst().value());
                }
            }
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void nestedLanesShareAnOuterCreditLeaseAndDoNotWait() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2)
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).maxIncomingStreams(6).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, config);
                 var server = listener.accept(Duration.ofSeconds(5))) {
                PipeIo first = client.openPipeStream(Preamble.EMPTY);
                assertThrows(ExecutionException.class, () -> first.capabilities().laneOpener().open()
                        .toCompletableFuture().get(2, TimeUnit.SECONDS)); // A single TCP path gains no independence.
                client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                {
                    PipeIo second = client.openPipeStream(Preamble.EMPTY);
                    var cancelled = new CompletableFuture<Void>();
                    client.driver.executeCarrier(() -> {
                        for (int i = 0; i < 16; i++) first.capabilities().laneOpener().open().toCompletableFuture().cancel(true);
                        cancelled.complete(null);
                    });
                    cancelled.get(2, TimeUnit.SECONDS);
                    // Successfully opened but discarded before any frame also returns its lease.
                    for (int i = 0; i < 16; i++) {
                        var unused = first.capabilities().laneOpener().open().toCompletableFuture().get(2, TimeUnit.SECONDS);
                        unused.abort(new IOException("discarded before attach"));
                    }
                    var lane1 = first.capabilities().laneOpener().open().toCompletableFuture().get(2, TimeUnit.SECONDS);
                    var lane2 = second.capabilities().laneOpener().open().toCompletableFuture().get(2, TimeUnit.SECONDS);
                    var lane3 = first.capabilities().laneOpener().open().toCompletableFuture().get(2, TimeUnit.SECONDS);
                    assertSame(client.driver, first.carrierConn()); // a lane shares its pipe's connection
                    // Six initial bidirectional credits leave three shared nested lane leases.
                    assertThrows(ExecutionException.class, () -> second.capabilities().laneOpener().open()
                            .toCompletableFuture().get(2, TimeUnit.SECONDS));
                    lane1.close(); lane2.close(); lane3.close();
                    first.reader().close(); first.writer().close(); second.reader().close(); second.writer().close();
                }
                client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
            }
            Leaks.none(loops);
        }
    }

    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void nestedLanesCarryIndependentStreamsOverMultipathOuterSession() throws Exception {
        try (EventLoops loops = EventLoops.create(3); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var outerConfig = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build();
            var innerConfig = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().maxLanes(4).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(outerConfig)).serve(NetworkTest.any());
                 var outerClient = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, outerConfig);
                 var outerServer = listener.accept(Duration.ofSeconds(5));
                 var innerListener = Zmux.listener(ListenerConfig.of(innerConfig))) {
                outerClient.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                var routing = workers.submit(() -> {
                    try {
                        while (true) innerListener.adapter().handle(Zmux.streamPipe(outerServer.acceptBi()), JoinHint.inBand(TestAddr.peer("nested"))).closed();
                    } catch (IOException expected) { return null; }
                });
                try (var client = Zmux.start(outerClient.openPipeStream(Preamble.EMPTY), Role.CLIENT, innerConfig);
                     var server = innerListener.accept(Duration.ofSeconds(5))) {
                    client.observation().ping();
                    long ackDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (client.observation().pipeStats().getFirst().bytesAcked().orElse(0) == 0 && System.nanoTime() < ackDeadline) Thread.sleep(10);
                    assertTrue(client.observation().pipeStats().getFirst().bytesAcked().orElse(0) > 0, "lane 0 must be acknowledged before requesting lanes");
                    // Keep several directions live at once, to request lanes after lane 0 is acknowledged.
                    var streams = new java.util.ArrayList<ZmuxStream>();
                    var peers = new java.util.ArrayList<ZmuxStream>();
                    for (int i = 0; i < 8; i++) {
                        var stream = client.openBi(Preamble.EMPTY);
                        try { stream.write(new byte[] {(byte)i}); }
                        catch (IOException e) { throw new AssertionError("outer=" + outerClient.error() + "/" + outerServer.error()
                                + " inner=" + client.error() + "/" + server.error(), e); }
                        streams.add(stream);
                        var peer = server.acceptBi(Duration.ofSeconds(5));
                        ByteBuffer b = ByteBuffer.allocate(1); assertEquals(1, peer.read(b)); peers.add(peer);
                    }
                    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (client.pipes().getFirst().stats().orElseThrow().lanesOut() < 2 && System.nanoTime() < until) Thread.sleep(10);
                    assertTrue(client.pipes().getFirst().stats().orElseThrow().lanesOut() > 1);
                    for (int i = 0; i < streams.size(); i++) {
                        streams.get(i).write(new byte[] {42}); streams.get(i).finish();
                        assertArrayEquals(new byte[] {42}, SessionTest.readAll(peers.get(i)));
                        streams.get(i).close(); peers.get(i).close();
                    }
                    client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
                }
                outerServer.close(); outerClient.close(); routing.get(5, TimeUnit.SECONDS);
                outerServer.awaitClosed(); outerClient.awaitClosed();
            }
            Leaks.none(loops);
        }
    }

    @Test void addingAPipeThroughTheSameSessionIsRejectedWithoutBreakingTheSession() throws Exception {
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()).build();
            try (var outer = Pair.memory(config)) {
                var carrier = outer.client().openPipeStream(Preamble.EMPTY);
                assertThrows(PipeRefusedException.class, () -> outer.client().addPipe(carrier, PipeOptions.defaults()));
                assertNotNull(outer.client().observation().ping());
            }
            Leaks.none(loops);
        }
    }
}
