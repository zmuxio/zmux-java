package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.PipeStats;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.PipeStatus;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class HoldSourcesTest {
    @Test void newestPeerRequestOwnsItsHoldDespiteLocalSettings() throws Exception {
        Session s = HeldFixture.session(false, Time.SECOND);
        Pipe p = HeldFixture.addBidi(s, 2);
        var localHold = Tiers.PipeSettings.builder().hold(true).build();
        var release = Tiers.PipeSettings.builder().hold(false).build();
        status(s, p, 1, PipeStatus.AVAILABLE, 7);
        status(s, p, 3, PipeStatus.HELD, 123);
        status(s, p, 2, PipeStatus.STANDBY, 5);
        assertEquals(7, p.mp().tier.peerPrio());
        s.setPipe(p.id, Tiers.PipeSettings.builder().sendStandby(false).sendPriority(0L).hold(false).build());
        assertEquals(0, p.mp().tier.statusSeq());
        assertFalse(s.pipeStats(p.id, 0, 0).eligible());
        s.setPipe(p.id, localHold);
        s.setPipe(p.id, localHold);
        assertEquals(1, p.mp().tier.statusSeq());
        assertEquals(PipeStatus.HELD, p.mp().tier.statusQ().getFirst()[1]);
        s.setPipe(p.id, Tiers.PipeSettings.builder().recvPriority(12L).recvStandby(true).build());
        assertEquals(1, p.mp().tier.statusSeq(), "underlying requests remain local during the hold");
        s.setPipe(p.id, release);
        s.setPipe(p.id, release);
        assertEquals(2, p.mp().tier.statusSeq());
        assertArrayEquals(new long[]{2, PipeStatus.STANDBY, 12}, p.mp().tier.statusQ().getLast());
        assertTrue(p.held());
        status(s, p, 4, PipeStatus.AVAILABLE, 9);
        assertFalse(p.held());
        assertEquals(9, p.mp().tier.peerPrio());
        var stats = s.pipeStats(p.id, s.now(), s.now());
        assertFalse(stats.inProbation());
        assertTrue(stats.eligible(), "usable on the owner's next decision without advancing time");

        List<List<Boolean>> changes = new ArrayList<>();
        for (Event e; (e = s.outbox().pollEvent()) != null;) {
            if (e.kind() == Event.Kind.PIPE_HOLD) changes.add(List.of(e.holdLocal(), e.holdPeer()));
        }
        assertEquals(List.of(List.of(false, true), List.of(true, true), List.of(false, true), List.of(false, false)), changes);
    }

    @Test void releaseOnTheLastAttachmentResumesBothOwnersAtTheSameClockInstant() throws Exception {
        var ends = HeldFixture.pair(true, Time.SECOND);
        Session host = ends[0], peer = ends[1];
        long now = host.now();
        for (boolean hold : new boolean[]{true, false}) {
            SessionState expected = hold ? SessionState.SUSPENDED : SessionState.ACTIVE;
            host.setPipe(0, Tiers.PipeSettings.builder().hold(hold).build());
            assertEquals(expected, host.state());
            assertEquals(!hold, peer.pipeHeld(0));
            var sent = HeldFixture.transfer(host, 0, peer);
            var statuses = sent.stream().filter(f -> "PIPE_STATUS".equals(f.get("type"))).toList();
            assertEquals(1, statuses.size(), sent::toString);
            assertEquals(hold ? "held" : "available", statuses.getFirst().get("status"));
            assertEquals(expected, peer.state());
            assertEquals(hold, peer.pipeHeld(0));
            var peerStats = peer.pipeStats(0, now, now);
            assertEquals(hold ? PipeStats.SettingSource.DEFAULT : PipeStats.SettingSource.PEER, peerStats.sendPrioritySource());
            assertEquals(hold, peerStats.peerRequest() == null);
            assertEquals(now, host.now());
            assertEquals(now, peer.now());
        }
        assertTrue(peer.pipeStats(0, now, now).eligible());
    }

    @Test void singleDirectionHoldsUseOnlyExistingOutboundDirections() throws Exception {
        Session s = HeldFixture.session(false, Time.SECOND);
        Pipe up = PipeTargetTest.appendOut(s, true, Attach.OUT_ACTIVE, Attach.IN_NONE);
        var down = new Pipe(4, new Pipe.InDir(new Pipe.InLane(0, false, false)), null,
                new Attach(true, 1, 0, 0, 0, -1, Double.NaN, Attach.OUT_NONE, Attach.IN_OPEN, false, s.now()), null);
        s.pipes.add(down);
        Pipe bootstrap = s.pipes.get(0);

        for (boolean hold : new boolean[]{true, false}) {
            var change = Tiers.PipeSettings.builder().hold(hold).build();
            s.setPipe(up.id, change);
            s.setPipe(up.id, change);
            assertEquals(hold, up.held());
            assertTrue(up.mp().tier.statusQ().isEmpty());
            assertEquals(0, up.mp().tier.statusSeq());
            s.setPipe(down.id, change);
            assertEquals(hold, down.held());
            assertTrue(s.mp().tiers.statusReady(down, bootstrap));
            assertEquals(hold ? PipeStatus.HELD : PipeStatus.AVAILABLE, down.mp().tier.statusQ().getLast()[1]);
        }
        List<Boolean> transitions = new ArrayList<>();
        for (Event e; (e = s.outbox().pollEvent()) != null;) {
            if (e.kind() == Event.Kind.PIPE_HOLD && e.pipe() == up.id) transitions.add(e.holdLocal() || e.holdPeer());
        }
        assertEquals(List.of(true, false), transitions);
    }

    private static void status(Session s, Pipe p, long seq, int status, long priority) throws Exception {
        Frame f = new Frame();
        f.pipeId = p.id;
        f.seq = seq;
        f.status = status;
        f.priority = priority;
        s.mp().tiers.onPipeStatus(f);
    }
}
