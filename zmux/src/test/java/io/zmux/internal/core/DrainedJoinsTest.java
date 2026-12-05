package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.CapacityLimits;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DrainedJoinsTest {
    private static Pipe localMember(Session s, long id, int out) throws Exception {
        var member = s.newMember("c", Action.DIR_IN | Action.DIR_OUT, 1);
        var attachment = new Attach(true, 2, 0, 0, 0, -1, Double.NaN, out, Attach.IN_OPEN, false, s.now());
        var pipe = new Pipe(id, new Pipe.InDir(new Pipe.InLane(0, false, false)), new Pipe.OutDir(TraceRunner.INFO), attachment, null);
        pipe.member(member);
        s.pipes.add(pipe);
        return pipe;
    }

    /** A drained member's failed local attachment already left the steady count: retiring it returns no further slot. */
    @Test void aFailedDrainedAttachmentReturnsNoSlot() throws Exception {
        var s = CounterSemanticsTest.established(c -> c.sessionPolicy(
                new CoreSessionPolicy(CapacityLimits.defaults().withSteadyAttachments(3).withJoinHeadroom(2))));
        var a = localMember(s, 11, Attach.OUT_FAILED);
        localMember(s, 12, Attach.OUT_ACTIVE);
        assertTrue(s.pipes().get(0).mp().joinerLocal, "the bootstrap attachment is local and holds the first steady slot");
        var drain = Set.of(a.member().id());
        assertEquals(1, s.replacementJoinRoom(drain));
        assertNull(s.reserveJoins(2, drain, Action.DIR_IN | Action.DIR_OUT, null), "a batch of 2 exceeds the steady quota");
        assertNotNull(s.reserveJoins(1, drain, Action.DIR_IN | Action.DIR_OUT, null));
    }
}
