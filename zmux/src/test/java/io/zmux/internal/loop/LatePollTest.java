package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.PipeState;
import io.zmux.internal.core.Batch;
import io.zmux.internal.core.BatchFixture;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.SessionError;
import io.zmux.internal.core.Time;
import java.nio.ByteBuffer;
import java.time.Duration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LatePollTest {
    private static final class Queued extends WriteReadyTest.Out {
        ByteBuffer pending;
        int reads;

        Queued(WriteReadyTest.Host host) { super(host); }

        @Override public void readPending() {
            reads++;
            var input = pending;
            pending = null;
            if (input != null) WriteReadyTest.deliver(this, input);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void acknowledgementOnAnotherPipeAtTheStallVerdict(boolean arrived) throws Exception {
        var fixture = BatchFixture.beforeReinjection();
        var host = new WriteReadyTest.Host();
        var core = fixture.session();
        var hooks = host.hooks();
        host.clock.jump(Duration.ofNanos(fixture.now()));
        var primary = new CarrierSetup().own(() -> new Queued(host));
        var backup = new CarrierSetup().own(() -> new Queued(host));
        var driver = new SessionRuntime(host, core, hooks);
        try {
            driver.carriers().attach(primary, 0, 0, null);
            driver.carriers().attach(backup, 2, 0, null);
            core.setPipeLiveness(0, 0, Time.SECOND, -1, Double.NaN);
            driver.markDirty();
            host.endRound();
            long due = host.timerNow() + 250 * Time.MILLISECOND;
            driver.capacityDeadline(due, () -> {});
            driver.capacityDeadline(due, () -> {});
            if (arrived) backup.pending = WriteReadyTest.acknowledgement(host, core, 0);
            host.clock.jump(Duration.ofMillis(250));
            host.runTimers(host.timerNow());
            host.endRound();
            assertEquals(1, backup.reads);
            assertEquals(arrived ? PipeState.Outbound.ACTIVE : PipeState.Outbound.SUSPECT,
                    core.pipeStats(0, host.timerNow(), host.timerNow()).outbound());
        } finally {
            driver.failInternalNow(new java.io.IOException("test owner stopped"));
            host.runShutdownHooks();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void peerParametersAtTheHandshakeVerdict(boolean arrived) {
        var host = new WriteReadyTest.Host();
        var carrier = new CarrierSetup().own(() -> new Queued(host));
        var config = CoreConfig.builder().role(CoreConfig.Role.INITIATOR).handshakeTimeout(Time.SECOND);
        var core = new Session(config.build(), 0);
        var driver = new SessionRuntime(host, core, host.hooks());
        try {
            CarrierActionsTest.attach(driver, carrier);
            host.endRound();
            var peer = new Session(CoreConfig.builder().role(CoreConfig.Role.RESPONDER).build(), 0);
            peer.attachBootstrap(carrier.info().carrier(), carrier.info().carrier());
            var hello = new Batch();
            assertTrue(peer.pollTransmit(0, 0, hello, Session.DEFAULT_BATCH, 0));
            host.clock.jump(Duration.ofNanos(Time.SECOND - 1));
            host.runTimers(host.timerNow());
            assertEquals(0, carrier.reads);
            if (arrived) carrier.pending = ByteBuffer.wrap(BatchFixture.flat(hello));
            hello.discard();
            host.clock.jump(Duration.ofNanos(1));
            host.runTimers(host.timerNow());
            host.endRound();
            assertEquals(1, carrier.reads);
            if (arrived) assertTrue(core.established());
            else assertEquals(SessionError.Kind.HANDSHAKE_TIMEOUT, core.error().kind());
        } finally {
            driver.failInternalNow(new java.io.IOException("test owner stopped"));
            host.runShutdownHooks();
        }
    }
}
