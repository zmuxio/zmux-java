package io.zmux.control;

import static io.zmux.SessionTestSupport.awaitCapacity;
import static io.zmux.SessionTestSupport.observe;
import static io.zmux.control.MemberClaimTest.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.CapacityChange;
import io.zmux.CapacityChangeException;
import io.zmux.CapacitySnapshot;
import io.zmux.ChangeRequest;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.MemberSpec;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.PipeUpdate;
import io.zmux.SessionTestSupport;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Members the host keeps or takes back, and candidates without an opener, with real sessions and controllers. */
@Timeout(60)
class MemberKeepTest {
    private static final String BETTER = "better", HOST = "host";
    private static final Duration AGE = Duration.ofSeconds(1);

    private static MemberClaim keep(String candidate, PipeId... pipes) { return new MemberClaim(candidate, List.of(pipes), true); }

    private static SessionTarget.Quota.Builder quota(String id, int count, String... candidates) {
        return SessionTarget.Quota.builder(id).count(count).candidates(List.of(candidates));
    }

    private static SessionTarget quotas(long revision, SessionTarget.Rotation rotation, SessionTarget.Quota... quotas) {
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("group", List.of(quotas), rotation, 1))).build();
    }

    private static SessionTarget quotas(long revision, SessionTarget.Quota... quotas) {
        return quotas(revision, SessionTarget.Rotation.NONE, quotas);
    }

    private static SessionTarget aging(long revision) {
        return quotas(revision, new SessionTarget.Rotation(AGE, 0, 0), quota("quota", 1, ROUTE).build());
    }

    private static boolean kept(Rig rig, PipeId pipe) throws IOException {
        return Rig.kept(rig.session.membership().capacity(), pipe);
    }

    private static void update(Rig rig, PipeId pipe, PipeUpdate update) throws IOException {
        rig.session.pipes().stream().filter(p -> p.id().equals(pipe)).findFirst().orElseThrow().update(update);
    }

    private static void breakPipe(io.zmux.carrier.PipeIo io) {
        io.writer().abort(new IOException("carrier lost"));
        io.reader().close();
    }

    @Test void aSurplusDrainsManagedMembersFirst() throws Exception {
        try (var rig = new Rig()) {
            var second = rig.add();
            var last = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 3),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, second), keep(ROUTE, last)))) {
                assertEquals(List.of(false, false, true), control.snapshot().capacity().members().stream()
                        .map(CapacitySnapshot.Member::kept).toList());
                control.setTarget(target(2, ROUTE, 2));
                awaitCapacity(rig.session, view -> view.members().stream().filter(m -> !m.draining()).count() == 2);
                assertTrue(kept(rig, last));
                control.setTarget(target(3, ROUTE, 1));
                awaitCapacity(rig.session, view -> view.members().stream().filter(m -> !m.draining()).count() == 1);
                assertTrue(kept(rig, last));
                assertEquals(0, rig.opens.get());
            }
        }
    }

    @Test void keptMembersBeyondTheTargetStayWithoutADial() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 1),
                    claims(keep(ROUTE, PipeId.BOOTSTRAP), keep(ROUTE, added)))) {
                settle(control, target(2, ROUTE, 1));
                settle(control, target(3, ROUTE, 0));
                settle(control, target(4, SPLIT, 0));
                assertTrue(kept(rig, added) && kept(rig, PipeId.BOOTSTRAP));
                assertEquals(0, rig.opens.get());
                // Managed again, neither has a place left.
                control.claim(claim(ROUTE, added));
                awaitCapacity(rig.session, view -> !Rig.kept(view, added));
                assertTrue(kept(rig, PipeId.BOOTSTRAP));
            }
        }
    }

    /** Two quotas compete for the members: every kept one gets a place, and the managed one is the surplus. */
    @Test void keptMembersMoveAmongTheQuotasToFillAsManyAsTheyCan() throws Exception {
        try (var rig = new Rig()) {
            var route = rig.add();
            var other = rig.add();
            var controller = rig.controller(rig.candidate(ROUTE, KIND, "", List.of(DUPLEX)), rig.candidate(BETTER, KIND, "", List.of(DUPLEX)));
            try (var control = controller.manage(rig.session, quotas(1, quota("a", 1, ROUTE, BETTER).build(), quota("b", 1, ROUTE).build()),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), keep(ROUTE, route), keep(BETTER, other)))) {
                awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP));
                observe(control, view -> view.blocked() == SessionControl.Blocking.NONE && view.attempts().isEmpty());
                assertTrue(kept(rig, route) && kept(rig, other));
                assertEquals(0, rig.opens.get());
            }
        }
    }

    @Test void rotationSparesAKeptMemberUntilItIsManagedAgain() throws Exception {
        try (var rig = new Rig()) {
            try (var control = rig.controller(rig.dialing(ROUTE)).manage(rig.session, aging(1), claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                // Deliver bootstrap records and their ACKs at their own deadlines as the member ages.
                SessionTestSupport.quiesce(rig.fixture, rig.clock);
                rig.clock.advanceInSteps(AGE.multipliedBy(2), () -> SessionTestSupport.quiesce(rig.fixture, rig.clock));
                settle(control, aging(2));
                assertEquals(0, rig.opens.get());
                control.claim(claim(ROUTE, PipeId.BOOTSTRAP));
                awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                assertTrue(rig.opens.get() > 0);
            }
        }
    }

    @Test void anUpgradeSparesAKeptMemberUntilItIsManagedAgain() throws Exception {
        try (var rig = new Rig()) {
            var controller = new SessionController(SessionController.Options.builder("upgrade-" + java.util.UUID.randomUUID(),
                    List.of(rig.dialing(ROUTE), rig.dialing(BETTER))).cache(rig.cache).clockDomain(rig.domain).choice(SessionController.Choice.D160).build());
            rig.controllers.add(controller);
            for (int i = 0; i < 3; i++) {
                rig.cache.report(BETTER, KIND, "", CarrierCache.Outcome.USABLE);
                rig.cache.report(ROUTE, KIND, "", CarrierCache.Outcome.FAILED);
            }
            try (var control = controller.manage(rig.session, quotas(1, quota("quota", 1, ROUTE, BETTER).build()),
                    claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                settle(control, quotas(2, quota("quota", 1, ROUTE, BETTER).build()));
                assertEquals(0, rig.opens.get());
                control.claim(claim(ROUTE, PipeId.BOOTSTRAP));
                awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                assertEquals(1, rig.opens.get());
            }
        }
    }

    @Test void affinityConvergesManagedMembersOnly() throws Exception {
        try (var rig = new Rig()) {
            var route = rig.add();
            var mixed = rig.add();
            var quota = quota("quota", 3, ROUTE, BETTER).affinity(QuotaAffinity.neverReturn()).build();
            try (var control = rig.controller(rig.dialing(ROUTE), rig.dialing(BETTER)).manage(rig.session, quotas(1, quota),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, route), keep(BETTER, mixed)))) {
                settle(control, quotas(2, quota));
                assertEquals(ROUTE, control.snapshot().anchors().getFirst().anchor().orElseThrow());
                assertEquals(0, rig.opens.get());
                control.claim(claim(BETTER, mixed));
                awaitCapacity(rig.session, view -> !Rig.kept(view, mixed), rig::tick);
                assertEquals(1, rig.opens.get());
            }
        }
    }

    /** The better candidate may take the anchor, but the only member to replace is kept: no start and no repeated pass. */
    @Test void anAffinityReturnWaitsForAMemberItMayDrain() throws Exception {
        try (var rig = new Rig()) {
            for (int i = 0; i < 3; i++) rig.cache.report(BETTER, KIND, "", CarrierCache.Outcome.USABLE);
            var quota = quota("quota", 1, ROUTE, BETTER).affinity(QuotaAffinity.returnHold(Duration.ZERO)).build();
            try (var control = rig.controller(rig.dialing(BETTER), rig.dialing(ROUTE)).manage(rig.session, quotas(1, quota),
                    claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                settle(control, quotas(2, quota));
                assertIdle(rig, control, SessionControl.Blocking.NONE);
                assertEquals(0, rig.opens.get());
                control.claim(claim(ROUTE, PipeId.BOOTSTRAP));
                awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                assertEquals(1, rig.opens.get());
            }
        }
    }

    private static void stabilize(Rig rig, PipeId pipe) throws Exception {
        Ports.ACCESS.run(rig.session, op -> {
            Ports.ACCESS.driver(rig.session).core().observeStability(pipe.value());
            return null;
        });
        awaitCapacity(rig.session, view -> view.members().stream().filter(m -> m.pipes().contains(pipe))
                .allMatch(m -> m.stable() == m.expected()), rig::tick);
    }

    /** A better member claimed later stands by until it settles, then takes the primary role. */
    @Test void aBetterStandbyBecomesPrimaryOnceItSettles() throws Exception {
        try (var rig = new Rig()) {
            var quota = quota("quota", 2, BETTER, ROUTE).primaryPercent(50).build();
            var controller = rig.controller(rig.candidate(BETTER, KIND, "", List.of(DUPLEX)), rig.candidate(ROUTE, KIND, "", List.of(DUPLEX)));
            var pipe = rig.add();
            var incumbent = rig.member(pipe).id();
            try (var control = controller.manage(rig.session, quotas(1, quota("quota", 1, BETTER, ROUTE).primaryPercent(50).build()),
                    claims(keep(ROUTE, pipe)))) {
                observe(control, view -> !view.roles().isEmpty()
                        && view.roles().getFirst().primary().equals(List.of(incumbent)));
                control.claim(keep(BETTER, PipeId.BOOTSTRAP));
                control.setTarget(quotas(2, quota));
                var id = rig.member(PipeId.BOOTSTRAP).id();
                observe(control, view -> view.targetRevision() == 2 && view.roles().getFirst().primary().equals(List.of(id)), rig::tick);
            }
        }
    }

    @Test void theSlotOfABrokenKeptMemberIsFilledAgain() throws Exception {
        try (var rig = new Rig()) {
            var io = rig.carrier();
            var added = rig.add(PipeOptions.Direction.BIDIRECTIONAL, false, io);
            var quota = quota("quota", 2, ROUTE, BETTER).build();
            try (var control = rig.controller(rig.dialing(ROUTE), rig.dialing(BETTER)).manage(rig.session, quotas(1, quota),
                    claims(keep(ROUTE, PipeId.BOOTSTRAP), keep(ROUTE, added)))) {
                settle(control, quotas(2, quota));
                assertEquals(0, rig.opens.get());
                breakPipe(io);
                awaitCapacity(rig.session, view -> !Rig.kept(view, added)
                        && view.members().stream().filter(m -> m.complete() && !m.candidate().isEmpty()).count() == 2, rig::tick);
                assertEquals(1, rig.opens.get());
            }
        }
    }

    @Test void aReplacementIntentRetiresAKeptMemberOnceItsSuccessorServes() throws Exception {
        try (var rig = new Rig()) {
            try (var control = rig.controller(rig.dialing(ROUTE)).manage(rig.session, target(1, ROUTE, 1), claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                var intent = new SessionTarget.Replacement("move", Set.of(rig.member(PipeId.BOOTSTRAP).id()), 0, List.of());
                control.setTarget(SessionTarget.builder(2).groups(target(2, ROUTE, 1).groups()).replace(List.of(intent)).build());
                var drained = awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                assertTrue(drained.members().stream().anyMatch(m -> m.complete() && !m.kept() && m.candidate().equals(ROUTE)));
                assertEquals(1, rig.opens.get());
            }
        }
    }

    @Test void anUnclaimedMemberIsTheHostsAgain() throws Exception {
        try (var rig = new Rig()) {
            var preferred = quota("quota", 1, ROUTE).preferences(java.util.Map.of(ROUTE, new SessionTarget.Preferences(
                    new SessionTarget.PathPreference(3, false, 7), new SessionTarget.PathPreference(3, false, 1)))).build();
            var rotation = new SessionTarget.Rotation(Duration.ZERO, 1, 0);
            try (var control = rig.controller(rig.dialing(ROUTE)).manage(rig.session, quotas(1, preferred), claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                settle(control, quotas(2, preferred));
                assertEquals(7, weight(rig));
                var before = rig.member(PipeId.BOOTSTRAP);
                control.unclaim(before.id());
                var member = rig.member(PipeId.BOOTSTRAP);
                assertEquals(List.of(before.id(), "", false, before.joinedAt(), before.pipes()),
                        List.of(member.id(), member.candidate(), member.kept(), member.joinedAt(), member.pipes()));
                assertEquals(7, weight(rig), "the settings in force stay");
                awaitCapacity(rig.session, view -> view.members().stream().anyMatch(m -> m.complete() && m.candidate().equals(ROUTE)), rig::tick);
                assertEquals(1, rig.opens.get());
                assertEquals(0, rig.cache.retryMetrics(ROUTE, KIND, "").faults());
                control.unclaim(before.id());

                // The host's own settings yield to the quota's once it is claimed again.
                update(rig, PipeId.BOOTSTRAP, PipeUpdate.builder().weight(2).build());
                control.setTarget(quotas(3, rotation, preferred));
                control.unclaim(before.id());
                assertEquals(2, weight(rig));
                assertFalse(rig.member(PipeId.BOOTSTRAP).rotationDue());
                control.claim(keep(ROUTE, PipeId.BOOTSTRAP));
                SessionTestSupport.await(rig.session, () -> weight(rig) == 7);
                assertTrue(kept(rig, PipeId.BOOTSTRAP));

                assertEquals(CapacityChangeException.Reason.UNKNOWN_MEMBER,
                        assertThrows(CapacityChangeException.class, () -> control.unclaim(new MemberId(4000))).reason());
                control.release();
                assertThrows(SessionController.StaleBindingException.class, () -> control.unclaim(before.id()));
            }
        }
    }

    private static long weight(Rig rig) throws IOException {
        return rig.session.pipes().stream().filter(p -> p.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().stats().orElseThrow().weight();
    }

    /** The controller's own replacement of the member gives way; the host's does not. */
    @ParameterizedTest @ValueSource(booleans = {true, false})
    void keepingOrUnclaimingWithdrawsTheControllersOwnReplacement(boolean keep) throws Exception {
        try (var rig = new Rig()) {
            rig.clock.advance(AGE);
            var added = rig.add();
            try (var control = rig.controller().manage(rig.session, quotas(1, new SessionTarget.Rotation(AGE, 0, 0),
                    quota("quota", 2, ROUTE).build()), claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                rig.entered.get(30, TimeUnit.SECONDS);
                var id = rig.member(PipeId.BOOTSTRAP).id();
                assertFalse(Ports.ACCESS.driver(rig.session).core().drainClaimAvailable(Set.of(id)));
                if (keep) control.claim(keep(ROUTE, PipeId.BOOTSTRAP));
                else control.unclaim(id);
                assertTrue(kept(rig, PipeId.BOOTSTRAP));
                assertEquals(keep, rig.member(PipeId.BOOTSTRAP).kept());
                assertTrue(Ports.ACCESS.driver(rig.session).core().drainClaimAvailable(Set.of(id)));

                try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of(rig.member(added).id()))) {
                    var before = rig.member(added);
                    for (var refused : List.<org.junit.jupiter.api.function.Executable>of(() -> control.claim(keep(ROUTE, added)),
                            () -> control.unclaim(before.id()))) {
                        assertEquals(CapacityChangeException.Reason.BLOCKED_CAPACITY, assertThrows(CapacityChangeException.class, refused).reason());
                    }
                    assertEquals(before.candidate(), rig.member(added).candidate());
                    assertFalse(rig.member(added).kept());
                    control.claim(claim(ROUTE, added));
                    change.cancel();
                    change.done().get(30, TimeUnit.SECONDS);
                }
                control.claim(keep(ROUTE, added));
            }
        }
    }

    /** A binding that replaces another, or follows its release, sets and clears keep of a member already attributed. */
    @Test void aBindingChangesKeepOfAnAttributedMember() throws Exception {
        try (var rig = new Rig()) {
            var first = rig.controller().manage(rig.session, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)));
            var second = rig.controller().takeOver(first, target(1, ROUTE, 1), claims(keep(ROUTE, PipeId.BOOTSTRAP)));
            assertTrue(rig.member(PipeId.BOOTSTRAP).kept());
            var third = rig.controller().takeOver(second, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)));
            assertFalse(rig.member(PipeId.BOOTSTRAP).kept());
            third.release();
            rig.controller().manage(rig.session, target(1, ROUTE, 1), claims(keep(ROUTE, PipeId.BOOTSTRAP))).release();
            assertTrue(rig.member(PipeId.BOOTSTRAP).kept());
            rig.controller().manage(rig.session, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP))).release();
            assertFalse(rig.member(PipeId.BOOTSTRAP).kept());
        }
    }

    /** Only the change that drains the member is withdrawn, not another one of the binding that drains nothing. */
    @ParameterizedTest @ValueSource(booleans = {true, false})
    void keepingOrUnclaimingLeavesAChangeWithoutADrain(boolean keep) throws Exception {
        try (var rig = new Rig()) {
            rig.clock.advance(AGE);
            var controller = rig.controller();
            try (var control = controller.manage(rig.session, aging(1), claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                rig.entered.get(30, TimeUnit.SECONDS);
                var id = rig.member(PipeId.BOOTSTRAP).id();
                var view = rig.session.membership().capacity();
                var request = ChangeRequest.builder(view.policyRevision(), view.observed(), Duration.ofSeconds(30))
                        .add(List.of(new MemberSpec(ROUTE, List.of(DUPLEX)))).build();
                try (var adding = Transaction.begin(rig.session, request, controller.new Owner(), null, false, () -> 0,
                        control.fence(), null).change()) {
                    if (keep) control.claim(keep(ROUTE, PipeId.BOOTSTRAP));
                    else control.unclaim(id);
                    assertTrue(Ports.ACCESS.driver(rig.session).core().drainClaimAvailable(Set.of(id)));
                    assertFalse(adding.terminated());
                }
            }
        }
    }

    /** A plan made before the member was kept or returned cannot drain it any more. */
    @Test void anOlderPlanCannotDrainAKeptMember() throws Exception {
        try (var rig = new Rig()) {
            var controller = rig.controller();
            try (var control = controller.manage(rig.session, target(1, ROUTE, 1), claims(keep(ROUTE, PipeId.BOOTSTRAP)))) {
                var view = rig.session.membership().capacity();
                var request = ChangeRequest.builder(view.policyRevision(), view.observed(), Duration.ofSeconds(30))
                        .drain(Set.of(rig.member(PipeId.BOOTSTRAP).id())).build();
                assertThrows(CapacityChangeException.class, () -> Transaction.begin(rig.session, request, controller.new Owner(), null,
                        false, () -> 0, control.fence(), null));
            }
        }
    }

    @Test void onlyARepeatedClaimSucceedsOnADrainingMember() throws Exception {
        try (var rig = new Rig()) {
            rig.add();
            var controller = rig.controller();
            try (var control = controller.manage(rig.session, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                var id = rig.member(PipeId.BOOTSTRAP).id();
                Ports.ACCESS.run(rig.session, op -> {
                    var core = Ports.ACCESS.driver(rig.session).core();
                    assertTrue(core.drainPipe(PipeId.BOOTSTRAP.value()));
                    assertThrows(IllegalArgumentException.class, () -> core.checkReturn(id, List.of()));
                    assertThrows(IllegalArgumentException.class, () -> controller.check(rig.session,
                            List.of(keep(ROUTE, PipeId.BOOTSTRAP)), null, List.of(), List.of()));
                    assertDoesNotThrow(() -> controller.check(rig.session, List.of(claim(ROUTE, PipeId.BOOTSTRAP)), null, List.of(), List.of()));
                    return null;
                });
                control.release();
            }
        }
    }

    @Test void keepOutlivesTheBinding() throws Exception {
        try (var rig = new Rig()) {
            rig.clock.advance(AGE.multipliedBy(2));
            rig.controller().manage(rig.session, aging(1), claims(keep(ROUTE, PipeId.BOOTSTRAP))).release();
            var again = rig.controller().manage(rig.session, aging(1));
            settle(again, aging(2));
            try (var taken = rig.controller().takeOver(again, aging(1))) {
                settle(taken, aging(2));
                assertTrue(rig.member(PipeId.BOOTSTRAP).kept());
                assertEquals(0, rig.opens.get());
            }
        }
    }

    @Test void nothingIsEverStartedForAClaimOnlyCandidate() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> Candidate.claimOnly(HOST, KIND).canStart(true).build());
        assertEquals(1, Candidate.claimOnly(HOST, KIND).layout(List.of()).build().attachments().size());
        try (var rig = new Rig()) {
            var only = rig.controller(Candidate.claimOnly(HOST, KIND).build());
            assertThrows(IOException.class, () -> only.open(SessionTestSupport.configBuilder(rig.loops, 8)
                    .runtime(io.zmux.RuntimeConfig.builder().eventLoops(rig.loops).clockDomain(rig.domain).build()).build(), target(1, HOST, 1)));
            try (var control = only.manage(rig.session, target(1, HOST, 2), claims(claim(HOST, PipeId.BOOTSTRAP)))) {
                assertIdle(rig, control, SessionControl.Blocking.NO_ELIGIBLE_CANDIDATE);
                // With a direction missing, the recovery has no candidate either.
                rig.add(PipeOptions.Direction.RECEIVE_ONLY);
                rig.session.pipes().stream().filter(p -> p.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
                observe(control, view -> view.capacity().covered() == io.zmux.Directions.RECEIVE);
                assertIdle(rig, control, SessionControl.Blocking.NO_ELIGIBLE_CANDIDATE);
            }
        }
    }

    /** The planner sleeps in this state without a retry time. */
    private static void assertIdle(Rig rig, SessionControl control, SessionControl.Blocking blocked) throws Exception {
        var view = observe(control, v -> v.blocked() == blocked);
        assertNull(view.nextRetry());
        int published = 0;
        for (int i = 0; i < 200; i++) {
            rig.session.membership().capacity();
            if (control.snapshot() != view) published++;
            view = control.snapshot();
        }
        assertTrue(published < 20, "the planner repeats its pass without a change: " + published);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aClaimOnlyMemberFillsAQuotaUntilItEnds(boolean affinity) throws Exception {
        try (var rig = new Rig()) {
            var io = rig.carrier();
            var added = rig.add(PipeOptions.Direction.BIDIRECTIONAL, false, io);
            var builder = quota("quota", 1, HOST, ROUTE);
            if (affinity) builder.affinity(QuotaAffinity.returnHold(Duration.ZERO));
            var quota = builder.build();
            try (var control = rig.controller(Candidate.claimOnly(HOST, KIND).build(), rig.dialing(ROUTE))
                    .manage(rig.session, quotas(1, quota), claims(claim(HOST, added)))) {
                settle(control, quotas(2, quota));
                assertEquals(0, rig.opens.get());
                breakPipe(io);
                awaitCapacity(rig.session, view -> view.members().stream().anyMatch(m -> m.complete() && m.candidate().equals(ROUTE)), rig::tick);
                observe(control, view -> view.blocked() == SessionControl.Blocking.NONE && view.attempts().isEmpty());
                settle(control, quotas(3, quota));
                assertEquals(1, rig.opens.get());
                if (affinity) assertEquals(ROUTE, control.snapshot().anchors().getFirst().anchor().orElseThrow());
            }
        }
    }

    /** Opens the member of the host's own change. */
    private static PipeId hostMember(Rig rig, CapacityChange change) throws Exception {
        var attempt = change.startMember(0, SessionTestSupport.memoryOpener(rig.fixture.listener, (spec, io) -> io.withCarrier(KIND)))
                .completion();
        SessionTestSupport.awaitWithAcks(rig.clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), attempt,
                ready -> ready.get(30, TimeUnit.SECONDS));
        return attempt.get().pipes().getFirst();
    }

    /** Commits the host's change once its member is stable. */
    private static void commit(Rig rig, CapacityChange change, PipeId added) throws Exception {
        var status = change.commit().status();
        while (status == CapacityChange.Status.WAITING_STABILITY) {
            stabilize(rig, added);
            status = change.commit().status();
        }
        assertEquals(CapacityChange.Status.COMMITTED, status);
    }

    @Test void aHostChangeOutlivesTargetsAndBindings() throws Exception {
        try (var rig = new Rig()) {
            var old = rig.add();
            var first = rig.controller().manage(rig.session, target(1, ROUTE, 0));
            try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of(rig.member(old).id()))) {
                first.setTarget(target(2, ROUTE, 0));
                var second = rig.controller().takeOver(first, target(1, ROUTE, 0));
                second.release();
                assertFalse(change.done().isDone());
                commit(rig, change, hostMember(rig, change));
                assertFalse(kept(rig, old));
            }
        }
    }

    /** The newcomer is beyond the quota until the host's change commits: the controller leaves all three alone. */
    @Test void aHostReplacesAMemberOfAFullQuota() throws Exception {
        try (var rig = new Rig()) {
            var old = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 2),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, old)));
                 var change = SessionTestSupport.change(rig.session, new MemberSpec(ROUTE, List.of(DUPLEX)), Set.of(rig.member(old).id()))) {
                var added = hostMember(rig, change);
                settle(control, target(2, ROUTE, 2));
                assertTrue(kept(rig, PipeId.BOOTSTRAP) && kept(rig, old) && kept(rig, added));
                commit(rig, change, added);
                settle(control, target(3, ROUTE, 2));
                assertTrue(kept(rig, PipeId.BOOTSTRAP) && kept(rig, added));
                assertFalse(kept(rig, old));
                assertEquals(0, rig.opens.get());
            }
        }
    }

    /** Neither a surplus nor an age limit drains during the host's change; its end alone wakes the planner. */
    @ParameterizedTest @ValueSource(booleans = {true, false})
    void theControllersOwnDrainsWaitForTheHostsChange(boolean surplus) throws Exception {
        try (var rig = new Rig()) {
            rig.clock.advance(AGE.multipliedBy(2));
            var added = rig.add();
            try (var control = rig.controller(rig.dialing(ROUTE)).manage(rig.session, target(1, ROUTE, 2),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                var view = rig.session.membership().capacity();
                try (var change = rig.session.membership().beginChange(ChangeRequest.builder(view.policyRevision(), view.observed(),
                        Duration.ofSeconds(30)).drain(Set.of(rig.member(added).id())).build())) {
                    settle(control, surplus ? target(2, ROUTE, 1)
                            : quotas(2, new SessionTarget.Rotation(AGE, 0, 0), quota("quota", 2, ROUTE).build()));
                    assertTrue(kept(rig, PipeId.BOOTSTRAP) && kept(rig, added));
                    assertEquals(0, rig.opens.get());
                    change.cancel();
                }
                if (surplus) awaitCapacity(rig.session, v -> v.members().stream().filter(m -> !m.draining()).count() == 1);
                else awaitCapacity(rig.session, v -> !Rig.kept(v, PipeId.BOOTSTRAP) || !Rig.kept(v, added), rig::tick);
            }
        }
    }

    /** A replacement the controller began first brings its own successor and commits; so does an intent of the target. */
    @ParameterizedTest @ValueSource(booleans = {true, false})
    void aReplacementUnderWayCommitsDuringTheHostsChange(boolean intent) throws Exception {
        try (var rig = new Rig()) {
            rig.clock.advance(AGE.multipliedBy(2));
            var other = rig.add();
            var entered = new java.util.concurrent.CompletableFuture<Void>();
            var go = new java.util.concurrent.CompletableFuture<Void>();
            var opener = SessionTestSupport.memoryOpener(rig.fixture.listener, (spec, io) -> io);
            var route = Candidate.builder(ROUTE, KIND, request -> {
                entered.complete(null);
                go.join();
                return opener.open(request);
            }).build();
            var id = rig.member(PipeId.BOOTSTRAP).id();
            var target = intent ? SessionTarget.builder(1).groups(target(1, ROUTE, 1).groups())
                    .replace(List.of(new SessionTarget.Replacement("move", Set.of(id), 0, List.of()))).build() : aging(1);
            try (var control = rig.controller(route).manage(rig.session, target, claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                entered.get(30, TimeUnit.SECONDS);
                try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of(rig.member(other).id()))) {
                    go.complete(null);
                    awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                    observe(control, view -> view.attempts().isEmpty());
                    assertFalse(change.done().isDone());
                    assertTrue(kept(rig, other));
                }
            } finally {
                go.complete(null);
            }
        }
    }

    @Test void anIntentReplacesAMemberDuringTheHostsChange() throws Exception {
        try (var rig = new Rig()) {
            var other = rig.add();
            try (var control = rig.controller(rig.dialing(ROUTE)).manage(rig.session, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)));
                 var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of(rig.member(other).id()))) {
                var intent = new SessionTarget.Replacement("move", Set.of(rig.member(PipeId.BOOTSTRAP).id()), 0, List.of());
                control.setTarget(SessionTarget.builder(2).groups(target(2, ROUTE, 1).groups()).replace(List.of(intent)).build());
                awaitCapacity(rig.session, view -> !Rig.kept(view, PipeId.BOOTSTRAP), rig::tick);
                assertFalse(change.done().isDone());
                assertEquals(1, rig.opens.get());
            }
        }
    }

    /** A plan made before a change of the host began, or while one ended, is no longer the controller's choice. */
    @Test void anOlderPlanCannotDrainAcrossAHostChange() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 2),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                settle(control, target(2, ROUTE, 2));
                var id = rig.member(PipeId.BOOTSTRAP).id();
                Ports.ACCESS.run(rig.session, op -> {
                    var core = Ports.ACCESS.driver(rig.session).core();
                    var capacity = Ports.ACCESS.capacity(rig.session);
                    // Within this owner turn the planner cannot make another pass.
                    assertTrue(control.fence().mayDrain(capacity, Set.of(id)));
                    core.hostChangeBegan();
                    assertFalse(control.fence().mayDrain(capacity, Set.of(id)));
                    core.hostChangeEnded();
                    assertFalse(control.fence().mayDrain(capacity, Set.of(id)));
                    return null;
                });
            }
        }
    }

    @Test void aHeldMemberKeepsItsSlot() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 2),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                update(rig, added, PipeUpdate.builder().hold(true).build());
                settle(control, target(2, ROUTE, 2));
                assertEquals(1, rig.member(added).heldAttachments());
                assertEquals(0, rig.opens.get());
            }
        }
    }
}
