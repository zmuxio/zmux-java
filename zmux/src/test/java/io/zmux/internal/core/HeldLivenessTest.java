package io.zmux.internal.core;

import io.zmux.internal.join.Mode;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.CapacityLimits;
import io.zmux.internal.wire.TransportError;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HeldLivenessTest {
    private static void hold(Session s, long id) throws CoreException {
        s.setPipe(id, Tiers.PipeSettings.builder().hold(true).build());
    }

    @Test void lossOfTheLastServingPipeSendsNoViablePathOnTheHeldPipe() throws Exception {
        var s = HeldFixture.session(false, Time.SECOND);
        var backup = HeldFixture.addBidi(s, 2);
        var primary = s.pipes().get(0);
        assertTrue(s.mp().health.otherActive(primary));
        hold(s, backup.id);
        assertFalse(s.mp().health.otherActive(primary), "a held alternative does not shorten the last-pipe stall timeout");
        assertEquals(SessionState.ACTIVE, s.state());
        s.pipeEnded(0, 0, false, false, null, 0);
        assertEquals(SessionError.Kind.PIPES_LOST, s.error().kind());
        var sent = HeldFixture.drain(s, backup.id);
        assertTrue(sent.stream().anyMatch(f -> "CONNECTION_CLOSE".equals(f.get("type"))
                && (long) f.get("code") == TransportError.NO_VIABLE_PATH), sent::toString);
    }

    @Test void losingTheServingPipeSuspendsWhileTheHeldPipeContinuesProbing() throws Exception {
        var s = HeldFixture.session(true, 0);
        var backup = HeldFixture.addBidi(s, 2);
        s.setPipeLiveness(backup.id, 10 * Time.SECOND, 0, 0, 0);
        hold(s, backup.id);
        s.pipeEnded(0, 0, false, false, null, 0);
        assertTrue(backup.liveOut());
        assertTrue(backup.liveIn());
        assertEquals(SessionState.SUSPENDED, s.state());
        s.mp().resume.checkResumed();
        assertEquals(SessionState.SUSPENDED, s.state());
        HeldFixture.drain(s, backup.id);
        s.handleTimeout(CoreConfig.DEFAULT_STANDBY_PROBE);
        assertTrue(HeldFixture.drain(s, backup.id).contains(Map.of("type", "PIPE_PING")));
        assertEquals(SessionState.SUSPENDED, s.state());
    }

    @Test void anIdleHeldAttachmentProbesEveryConfiguredIntervalEvenWithAnOutstandingProbe() throws Exception {
        long cadence = 2 * Time.SECOND;
        var s = HeldFixture.session(true, cadence);
        s.setPipeLiveness(0, 10 * Time.SECOND, 0, 0, 0);
        hold(s, 0);
        assertEquals(SessionState.SUSPENDED, s.state());
        HeldFixture.drain(s, 0);
        var ping = Map.of("type", "PIPE_PING");
        for (long due : new long[] {cadence, 2 * cadence}) {
            s.handleTimeout(due - 1);
            assertFalse(HeldFixture.drain(s, 0).contains(ping));
            s.handleTimeout(due);
            assertTrue(HeldFixture.drain(s, 0).contains(ping));
        }
    }

    @Test void aDrainedHeldPipeCannotBlockAnotherPipesDueProbe() throws Exception {
        var s = HeldFixture.session(true, Time.SECOND);
        var backup = HeldFixture.addBidi(s, 2);
        var primary = s.pipes().get(0);
        var health = s.mp().health;
        hold(s, backup.id);
        s.setNow(2 * Time.SECOND);
        for (int i = 0; i < 7; i++) {
            CoreProbe.ping(s, primary.id);
            assertTrue(HeldFixture.drain(s, primary.id).contains(Map.of("type", "PIPE_PING")));
        }
        health.requestPing(backup, s.now());
        health.requestPing(primary, s.now() + 1);
        assertFalse(health.pingAllowed(primary, s.now() + 1));
        Poke.set(backup.mp().health, "out", Attach.OUT_DRAINING);
        Poke.set(backup.mp().health, "abandonSent", true);
        Poke.set(backup.mp().health, "abandonRecv", true);
        assertTrue(health.pingAllowed(primary, s.now() + 1));
    }

    @Test void aFullSuspendedJoinerCanDisplaceALiveHeldAttachment() throws Exception {
        var s = HeldFixture.session(true, Time.SECOND);
        s.setSessionPolicy(new CoreSessionPolicy(1, CapacityLimits.defaults().withSteadyAttachments(1).withJoinHeadroom(0)), false);
        var opts = Joins.JoinOptions.builder().mode(Mode.SEALED).dir(2).in(TraceRunner.INFO).out(TraceRunner.INFO).build();
        var old = s.pipes().get(s.addPipe(opts));
        old.mp().endHandshake();
        s.mp().health.activated(old);
        s.mp().health.opened(old);
        hold(s, old.id);
        hold(s, 0);
        assertEquals(SessionState.SUSPENDED, s.state());
        assertTrue(s.joinReady(), "recovery can use the slot occupied by a held member");
        assertEquals(s.mp().joins.localLimit(), s.mp().joins.ownAttachments());
        long replacement = s.addPipe(opts);
        assertTrue(replacement >= 0, "a join for the missing direction proceeds immediately");
        assertTrue(old.mp().retired());
        assertTrue(s.pipes().get(replacement).mp().joining());
        assertEquals(SessionState.SUSPENDED, s.state(), "only a proven replacement ends suspension");
    }
}
