package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.JoinHint;
import io.zmux.Role;
import io.zmux.SessionClosedException;
import io.zmux.SessionError;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.wire.TransportError;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A failure of this side while a new session takes its carrier over: somebody closes the carrier, once. */
@Timeout(30)
class SessionStartTest {
    /** How the client's session ends when the server's fails to start; the failure is in the transfer itself, or before it. */
    private static SessionError failing(boolean transfer) throws Exception {
        var bug = new IllegalStateException("bug");
        var loop = new EventLoop("session-start", true, BufferPool.DEFAULT_IDLE_BYTES);
        var abandoned = new LinkedBlockingQueue<Throwable>();
        var hub = new ListenerHub(new TestOwner() {
            @Override public SessionPlan plan() {
                var plan = super.plan();
                if (!transfer) return plan;
                var hooks = new DriverHooks(null, null, null, null, null, null, new DriverHooks.JoinPolicy() {
                    @Override public io.zmux.BeforeActive beforeActive() { throw bug; }
                }, null, null);
                return new SessionPlan() {
                    @Override public ZmuxConfig config() { return plan.config(); }
                    @Override public CoreConfig settings() { return plan.settings(); }
                    @Override public CoreConfig funded(CoreConfig settings) { return settings; }
                    @Override public DriverHooks hooks() { return hooks; }
                };
            }
            @Override public void started(SessionRuntime d, String protocol, SessionBootstrap boot) {
                if (!transfer) throw bug;
            }
            @Override public void abandoned(io.zmux.CarrierIdentity identity, Throwable cause) { abandoned.add(cause); }
        }, null, new byte[0], io.zmux.ListenerLimits.defaults());
        try {
            var closed = new CompletableFuture<Void>();
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var writer = pair[1].writer();
            var setup = PairingShutdownTest.reserved(hub);
            hub.external(loop, PipeIo.of(pair[1].reader(), new PipeWriter() {
                @Override public void write(OutboundBatch batch, Completion done) { writer.write(batch, done); }
                @Override public void close() {
                    assertTrue(closed.complete(null), "closed once");
                    writer.close();
                }
            }), JoinHint.inBand(null), false, null, ListenerHub.Entry.Stream.CARRIER, null, setup);
            SessionError why;
            try (var c = Zmux.start(pair[0], Role.CLIENT, ZmuxConfig.defaults())) { why = c.awaitClosed(Duration.ofSeconds(10)); }
            catch (SessionClosedException ended) { why = ended.error(); }
            closed.get(10, TimeUnit.SECONDS);
            setup.closed().get(10, TimeUnit.SECONDS);
            assertSame(bug, abandoned.poll(10, TimeUnit.SECONDS));
            assertTrue(abandoned.isEmpty());
            assertEquals(1, hub.counts().rejectedCount());
            assertEquals(0, hub.counts().sessions());
            assertTrue(hub.registered().isEmpty());
            return why;
        } finally {
            hub.close();
            loop.close();
        }
    }

    @Test void aFailureBeforeTheTransferIsToldToTheClient() throws Exception {
        assertEquals(TransportError.INTERNAL_ERROR, assertInstanceOf(SessionError.TransportClosed.class, failing(false)).code());
    }

    @Test void aFailureOfTheTransferClosesTheCarrier() throws Exception { assertNotNull(failing(true)); }
}
