package io.zmux.http;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.Role;
import io.zmux.SessionClosedException;
import io.zmux.SessionError;
import io.zmux.Zmux;
import io.zmux.ZmuxSession;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Close delivery over WebSocket: a coded close delivers the data written before it, then the code. */
@Timeout(60)
class WebSocketCloseTest {
    private static final class ClientClock implements io.zmux.ClockDomain.Source {
        private final io.zmux.ClockDomain system = io.zmux.ClockDomain.system();
        private volatile long paused = Long.MAX_VALUE;

        void pause() { paused = system.now(); }
        @Override public long nanoTime() { return Math.min(system.now(), paused); }
        @Override public java.time.Instant wallTime() { return java.time.Instant.now(); }
        @Override public Runnable schedule(long delay, Runnable task) {
            return paused == Long.MAX_VALUE ? system.schedule(system.now() + delay, task) : () -> {};
        }
    }

    private static void closeDelivers(ZmuxSession client, ZmuxSession server, long code, String reason, ClientClock clock) throws Exception {
        byte[] data = new byte[1 << 20];
        new java.util.Random(code).nextBytes(data);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var st = client.openBi(io.zmux.Preamble.EMPTY);
            st.write(data);
            var second = client.openBi(io.zmux.Preamble.EMPTY);
            second.write(new byte[] {1, 2, 3});
            var in = server.acceptBi(Duration.ofSeconds(5));
            assertNotNull(in);
            Future<byte[]> read = workers.submit(() -> {
                var got = new java.io.ByteArrayOutputStream();
                byte[] b = new byte[1 << 16];
                try {
                    for (int n; (n = in.read(b, 0, b.length)) > 0; ) got.write(b, 0, n);
                } catch (IOException ended) { /* The session's end. */ }
                return got.toByteArray();
            });
            // Synchronize the carrier handoff before checking its ordering against the coded close.
            st.flush();
            // Hold the client linger only after normal timers have driven the transfer.
            clock.pause();
            if (code == 0 && reason.isEmpty()) client.close(); else client.close(code, reason);
            var mine = assertInstanceOf(SessionError.ApplicationClosed.class, client.closed().get(30, TimeUnit.SECONDS));
            assertEquals(new SessionError.ApplicationClosed(code, reason, true), server.closed().get(30, TimeUnit.SECONDS));
            assertEquals(code, mine.code());
            assertFalse(mine.remote());
            var e = assertThrows(SessionClosedException.class, () -> second.write(new byte[] {4}));
            assertEquals(mine, e.error());
            assertTrue(Arrays.equals(data, read.get(5, TimeUnit.SECONDS)), "the peer read the whole 1 MiB in order");
        }
    }

    @Test void aCodedCloseOverWebSocketDeliversTheDataThenTheCode() throws Exception {
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(), false, null); var c = f.client(b -> b)) {
            for (long code : new long[] {0x2a, 0}) {
                var p = c.dial(WebSocketTest.ws(f.base), HttpDialOptions.webSocket(Map.of(), List.of()));
                var clock = new ClientClock();
                var runtime = f.config.runtime().toBuilder().clockDomain(new io.zmux.ClockDomain(clock)).build();
                var client = Zmux.start(p, Role.CLIENT, io.zmux.ZmuxConfig.builder().runtime(runtime).build());
                closeDelivers(client, f.listener.accept(Duration.ofSeconds(5)), code, code == 0 ? "" : "bye", clock);
            }
        }
    }
}
