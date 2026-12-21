package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityLimits;
import io.zmux.CarrierKind;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.MemberId;
import io.zmux.PipeOptions;
import io.zmux.SessionTestSupport;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Which short group a controller pass starts: the groups in rotation order, a group whose starts are all gated passing
 * on to the next one in the same pass, and the rotation moving past a group only once a change for it began.
 */
@Timeout(60)
class GroupRotationTest {
    private static SessionTarget.Group group(String id, int count) {
        return new SessionTarget.Group(id, List.of(SessionTarget.Quota.builder("q").count(count).directions(Directions.BOTH)
                .candidates(List.of(id)).build()), SessionTarget.Rotation.NONE, 1);
    }

    private static Candidate candidate(String id, SessionTestSupport.Fixture fixture,
                                                         BlockingQueue<String> seen, boolean fails) {
        var opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
        return Candidate.builder(id, CarrierKind.STREAMING, request -> {
                    seen.add(id);
                    if (fails) throw new IOException("refused");
                    return opener.open(request);
                }).canStart(false).layout(List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))).build();
    }

    /** A short group whose start is gated does not hold back another short group: the pass goes on to it at once. */
    @Test void aGatedGroupPassesToTheNextShortGroup() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var seen = new LinkedBlockingQueue<String>();
            var a = candidate("a", fixture, seen, false);
            var b = candidate("b", fixture, seen, false);
            try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(a, b)).build())) {
                // ga comes first in the rotation and is gated for an hour; gb is short too.
                controller.retryAfter(controller.candidate("a"), Duration.ofHours(1));
                try (var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group("a", 1), group("b", 1))).build(), ManageOptions.DEFAULT)) {
                    assertNotNull(control);
                    assertEquals("b", seen.poll(10, TimeUnit.SECONDS), "the pass waited for the gated group");
                    assertNull(seen.poll(200, TimeUnit.MILLISECONDS), "the gated group started");
                }
            }
        }
    }

    /** After a failed start the next group is tried at once: the rotation moved past the group whose change began. */
    @Test void aFailedStartMovesTheRotationOnToTheNextGroup() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var seen = new LinkedBlockingQueue<String>();
            var a = candidate("a", fixture, seen, true);
            var b = candidate("b", fixture, seen, false);
            try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(a, b)).build());
                 var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(group("a", 1), group("b", 1))).build(), ManageOptions.DEFAULT)) {
                assertNotNull(control);
                assertEquals("a", seen.poll(10, TimeUnit.SECONDS));
                assertEquals("b", seen.poll(10, TimeUnit.SECONDS), "the failed group held the pass");
            }
        }
    }

    /**
     * A short group whose replacement finds no room for its attachments does not hold back one that fits: with a join
     * headroom of one, a candidate of two attachments has no place and a candidate of one has. How the first group's
     * quota picks its candidate makes no difference.
     */
    @ParameterizedTest(name = "affinity: {0}")
    @ValueSource(booleans = {false, true})
    void aGroupWithoutJoinRoomPassesToTheNextShortGroup(boolean affinity) throws Exception {
        var limits = CapacityLimits.defaults().withSteadyAttachments(4).withJoinHeadroom(1);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4).multipath(SessionTestSupport.paths(4).steadyAttachments(limits.steadyAttachments()).joinHeadroom(limits.joinHeadroom()).localCarriers(limits.localCarriers()).pendingPeerJoins(limits.pendingPeerJoins()).stabilityHold(Duration.ZERO).build()).build())) {
            var seen = new LinkedBlockingQueue<String>();
            var opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
            var pair = Candidate.builder("a", CarrierKind.STREAMING, request -> {
                        seen.add("a");
                        return opener.open(request);
                    }).canStart(false).layout(List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                            new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()))).build();
            var single = candidate("b", fixture, seen, false);
            var quota = SessionTarget.Quota.builder("q").count(1).directions(Directions.BOTH).candidates(List.of("a"));
            if (affinity) quota.affinity(QuotaAffinity.defaults());
            var first = new SessionTarget.Group("a", List.of(quota.build()), SessionTarget.Rotation.NONE, 1);
            try (var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(pair, single)).build());
                 var control = controller.manage(fixture.client, SessionTarget.builder(1).groups(List.of(first, group("b", 1))).build(), ManageOptions.DEFAULT)) {
                var full = SessionTestSupport.observe(control, now -> now.blocked() == SessionControl.Blocking.NONE
                        && now.attempts().isEmpty() && now.capacity().localAttachments() == 4);
                assertEquals("a", seen.poll());
                assertEquals("b", seen.poll());
                var old = new java.util.LinkedHashSet<MemberId>();
                for (var member : full.capacity().members()) if (!member.candidate().isEmpty()) old.add(member.id());
                assertEquals(2, old.size());
                control.setTarget(SessionTarget.builder(2).groups(List.of(first, group("b", 1))).replace(List.of(new SessionTarget.Replacement("move", old, 0, List.of()))).build());
                assertEquals("b", seen.poll(10, TimeUnit.SECONDS), "the pass stopped at the group without room");
            }
        }
    }
}
