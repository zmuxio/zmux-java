package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A timer that fires late (the loop was busy, the process suspended, the clock jumped) judges after the input that
 * arrived meanwhile is applied: a verdict about the peer's silence never blames a peer whose records are already in
 * the receive buffer.
 */
@Timeout(60)
class LateTimerInputTest {
    @Test void aLateIdleTimerSeesTheRecordAlreadyInTheSocket() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        Duration idle = Duration.ofSeconds(10);
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listen(NetworkTest.any(), ListenerConfig.builder()
                     .session(ZmuxConfig.builder().eventLoops(serverLoops).build()).build())) {
            var accepted = listener.acceptAsync();
            var cfg = ZmuxConfig.builder().eventLoops(clientLoops).clockDomain(clock.domain()).maxIdleTimeout(idle).build();
            try (var client = Zmux.connect(listener.localAddress(), cfg);
                 var server = accepted.get(20, TimeUnit.SECONDS)) {
                var stream = server.openStream();
                stream.write(ByteBuffer.allocate(1));
                var inbound = client.acceptStream();
                assertEquals(1, inbound.read(ByteBuffer.allocate(1)));
                // The client's loop stalls, as a suspended process does, while one large record reaches its socket:
                // more than the first read after a quiet spell takes.
                var held = new CountDownLatch(1);
                var stalled = new CompletableFuture<Void>();
                client.driver.loop().execute(() -> {
                    stalled.complete(null);
                    try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                });
                stalled.get(20, TimeUnit.SECONDS);
                long written = server.stats().bytesWritten();
                int size = 32 << 10;
                stream.write(ByteBuffer.allocate(size));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (server.stats().bytesWritten() < written + size) {
                    assertTrue(System.nanoTime() < deadline, "the server did not write the record");
                    Thread.onSpinWait();
                }
                // The idle deadline passed while the loop stood still; it fires when the loop resumes.
                clock.advance(idle.plusSeconds(1));
                held.countDown();
                CloseLingerTest.afterRound(client);
                CloseLingerTest.afterRound(client);
                assertFalse(client.closed().isDone(), () -> "closed by a timer that ran before the arrived record: " + client.closed().join());
                var rest = ByteBuffer.allocate(size);
                while (rest.hasRemaining()) assertTrue(inbound.read(rest) > 0);
            }
        }
    }

    @Test void aLateAcceptTimeoutSeesTheStreamAlreadyInTheSocket() throws Exception {
        try (var clientLoops = EventLoops.create(1); var serverLoops = EventLoops.create(1);
             var listener = Zmux.listen(NetworkTest.any(), ListenerConfig.builder()
                     .session(ZmuxConfig.builder().eventLoops(serverLoops).build()).build())) {
            var accepted = listener.acceptAsync();
            try (var client = Zmux.connect(listener.localAddress(), ZmuxConfig.builder().eventLoops(clientLoops).build());
                 var server = accepted.get(20, TimeUnit.SECONDS)) {
                Duration timeout = Duration.ofMillis(50);
                long acceptStarted = System.nanoTime();
                var accepting = CompletableFuture.supplyAsync(() -> {
                    try { return client.acceptStream(timeout); }
                    catch (java.io.IOException e) { throw new java.util.concurrent.CompletionException(e); }
                }, r -> Thread.ofVirtual().start(r));
                // The client's loop stalls past the accept's deadline while a stream opened with one large record
                // reaches its socket: more than the first read after a quiet spell takes.
                var held = new CountDownLatch(1);
                var stalled = new CompletableFuture<Void>();
                client.driver.loop().execute(() -> {
                    stalled.complete(null);
                    try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                });
                stalled.get(20, TimeUnit.SECONDS);
                long written = server.stats().bytesWritten();
                int size = 32 << 10;
                server.openStream().write(ByteBuffer.allocate(size));
                long guard = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (server.stats().bytesWritten() < written + size) {
                    assertTrue(System.nanoTime() < guard, "the server did not write the record");
                    Thread.onSpinWait();
                }
                // Held until the accept's deadline has certainly passed: its expiry can only be judged late.
                long past = acceptStarted + timeout.toNanos() + TimeUnit.MILLISECONDS.toNanos(5);
                while (System.nanoTime() < past) Thread.onSpinWait();
                held.countDown();
                assertNotNull(accepting.get(20, TimeUnit.SECONDS), "the accept timed out with the stream in the socket");
            }
        }
    }
}
