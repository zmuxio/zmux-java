package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.Directions;
import io.zmux.PipeId;
import io.zmux.internal.buffer.ReadBuf;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class HeldArrivalCapacityTest {
    /** H-8: bytes assembled before the hold arrive afterwards, including the opening preamble. */
    @Test void inFlightStreamIsDeliveredAndAcknowledgedOnTheServingPipe() throws Exception {
        var session = HeldFixture.session(false, 0);
        var pipe = HeldFixture.addBidi(session, 2);
        var wire = new TraceFrames.Encoder((id, lane) -> 0L);
        byte[] first = wire.records(List.of(List.of(Map.of("type", "PADDING", "count", 2),
                Map.of("type", "STREAM", "id", 0L, "data", "002a", "fin", true))));
        session.setPipe(pipe.id, Tiers.PipeSettings.builder().hold(true).build());
        long count = session.statsSnapshot().heldArrivals();
        var bytes = ByteBuffer.wrap(first);
        var owner = new ReadBuf(bytes, null);
        try {
            assertEquals(first.length, session.receive(pipe.id, 0, owner, bytes, 0, first.length, session.now()));
        } finally {
            owner.unref();
        }
        var stream = session.streams.acceptStream(true);
        assertNotNull(stream);
        var payload = ByteBuffer.allocate(1);
        var read = session.recv.read(stream, payload);
        assertEquals(1, read.n());
        assertTrue(read.fin());
        assertEquals(42, payload.get(0));
        assertEquals(count + 3, session.statsSnapshot().heldArrivals());
        session.handleTimeout(25 * Time.MILLISECOND);
        var frames = HeldFixture.drain(session, 0);
        assertTrue(frames.stream().filter(frame -> "PIPE_ACK".equals(frame.get("type")))
                .flatMap(frame -> TraceFrames.list(frame.get("entries")).stream()).map(TraceFrames::map)
                .anyMatch(entry -> TraceFrames.getU(entry, "pipe") == pipe.id
                        && TraceFrames.getU(entry, "position") == first.length), frames::toString);
        assertNull(session.error());
    }

    /** U-H-coverage: the healthy attachment occupies a slot but supplies neither service direction. */
    @Test void heldMemberRefreshesRecoveryDemandAndMayDrainWithoutReplacementCoverage() throws Exception {
        var session = HeldFixture.session(true, 0);
        var pipe = session.pipes.get(0);
        session.attributeMembers(session.checkAttributions(List.of(new SessionCapacity.Attribution("initial", new SessionCapacity.CandidateIdentity(
                "initial", pipe.carrier(), pipe.variant(), List.of(Directions.BOTH)), List.of(PipeId.BOOTSTRAP), false)), List.of(), List.of()));
        var updates = new ArrayList<SessionCapacity.MemberHealth>();
        session.memberFeedback(updates::add);
        var before = session.capacity();
        session.setPipe(0, Tiers.PipeSettings.builder().hold(true).build());
        var after = session.capacity();
        assertTrue(after.observed() > before.observed());
        assertEquals(before.peerAttachments(), after.peerAttachments());
        assertEquals(Directions.NONE, after.covered());
        assertEquals(Directions.NONE, after.stable());
        var member = after.members().getFirst();
        // Complete looks through the hold: a warm attachment is not broken.
        assertTrue(member.complete());
        assertTrue(member.paths().getFirst().held());
        assertTrue(member.paths().getFirst().health().send().serves());
        var group = session.pipeGroup(new long[] {pipe.id});
        assertTrue(group.alive());
        assertFalse(group.usable());
        assertFalse(group.settled());
        assertEquals(Directions.NONE, updates.getLast().covered());
        assertFalse(updates.getLast().failed());
        assertTrue(session.drainMembers(Set.of(member.id()), 0, after.policyRevision(), null));
    }

    @Test void pipeCloseCanDrainTheOnlyHeldAttachment() throws Exception {
        var session = HeldFixture.session(true, 0);
        session.setPipe(0, Tiers.PipeSettings.builder().hold(true).build());
        assertTrue(session.drainPipe(0));
    }
}
