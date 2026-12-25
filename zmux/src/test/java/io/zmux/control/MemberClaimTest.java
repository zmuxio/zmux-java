package io.zmux.control;

import static io.zmux.SessionTestSupport.awaitCapacity;
import static io.zmux.SessionTestSupport.observe;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.AttachmentSpec;
import io.zmux.CapacityChangeException;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.Liveness;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.MemberSpec;
import io.zmux.NoEligibleCandidateException;
import io.zmux.PipeGoneException;
import io.zmux.PipeId;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduling;
import io.zmux.SessionTestSupport;
import io.zmux.ZmuxSession;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Attribution of pipes the controller did not open, with real sessions and controllers. */
@Timeout(60)
class MemberClaimTest {
    static final CarrierKind KIND = CarrierKind.STREAMING;
    static final String ROUTE = "route", SPLIT = "split", OTHER = "other", QUIC = "quic", VARIANT = "variant";
    static final AttachmentSpec DUPLEX = spec(Directions.BOTH);
    static final Duration RESET = Duration.ofMillis(10);

    /** Nothing probes an idle pipe on its own: what waits for its evidence has to ask for it. */
    static final Scheduling QUIET = Scheduling.builder().noProbation()
            .liveness(Liveness.builder().noKeepAlivePeriod().noProbeInterval().noStandbyProbe().build()).build();

    /** A session on a manual clock whose controllers share one cache and count every opener they start. */
    static final class Rig implements AutoCloseable {
        final ManualClock clock = new ManualClock();
        final io.zmux.ClockDomain domain = clock.domain();
        final CarrierCache cache = new CarrierCache(CarrierCache.Config.DEFAULT.withHealthReset(RESET), domain);
        final EventLoops loops = EventLoops.create(2);
        final SessionTestSupport.Fixture fixture;
        final ZmuxSession session;
        final List<SessionController> controllers = new ArrayList<>();
        final AtomicInteger opens = new AtomicInteger();
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> finish = new CompletableFuture<>();

        Rig() throws Exception {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            pair[0] = pair[0].withCarrier(KIND);
            pair[1] = pair[1].withCarrier(KIND);
            try {
                fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 8)
                        .multipath(SessionTestSupport.paths(8).resumeTimeout(Duration.ofMinutes(2)).build())
                        .scheduling(QUIET)
                        .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build(), pair);
            } catch (Exception | Error failure) {
                loops.close();
                throw failure;
            }
            session = fixture.client;
        }

        /** The opener never yields a carrier: a start only shows that the controller found a member missing. */
        Candidate candidate(String id, CarrierKind kind, String variant, List<AttachmentSpec> layout) {
            return Candidate.builder(id, kind, request -> {
                opens.incrementAndGet();
                entered.complete(null);
                finish.join();
                return new CarrierOpener.Opened(List.of(), new IOException("no carrier"));
            }).variant(variant).layout(layout).build();
        }

        /** A candidate whose opener joins real carriers. */
        Candidate dialing(String id) {
            var opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io);
            return Candidate.builder(id, KIND, request -> {
                opens.incrementAndGet();
                return opener.open(request);
            }).build();
        }

        /** Lets the clock run by one ACK delay, for ACKs, probes and settling. */
        void tick() { clock.advance(Duration.ofNanos(ManualClock.ACK_DELAY_NANOS)); }

        SessionController controller() {
            return controller(
                    candidate(ROUTE, KIND, "", List.of(DUPLEX)),
                    candidate(SPLIT, KIND, "", List.of(spec(Directions.SEND), spec(Directions.RECEIVE))),
                    candidate(OTHER, KIND, "", List.of()),
                    candidate(QUIC, CarrierKind.QUIC, "", List.of(DUPLEX)),
                    candidate(VARIANT, KIND, "other", List.of(DUPLEX)));
        }

        SessionController controller(Candidate... candidates) {
            var controller = new SessionController(SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidates))
                    .cache(cache).clockDomain(domain).build());
            controllers.add(controller);
            return controller;
        }

        /** Lets the host add a pipe of its own. */
        PipeId add(PipeOptions.Direction direction) throws Exception { return add(direction, false, carrier()); }

        PipeId add() throws Exception { return add(PipeOptions.Direction.BIDIRECTIONAL); }

        PipeId add(PipeOptions.Direction direction, boolean hold, PipeIo io) throws Exception {
            var options = PipeOptions.builder().direction(direction).hold(hold).build();
            var joined = CompletableFuture.supplyAsync(() -> {
                try { return session.addPipe(io, options).id(); }
                catch (IOException failure) { throw new java.io.UncheckedIOException(failure); }
            }, task -> Thread.ofVirtual().start(task));
            SessionTestSupport.awaitWithAcks(clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), joined,
                    ready -> ready.get(30, TimeUnit.SECONDS));
            return joined.get();
        }

        /** A carrier the listener takes. */
        PipeIo carrier() {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
            return pair[0].withCarrier(KIND);
        }

        CapacitySnapshot.Member member(PipeId pipe) throws IOException {
            return session.membership().capacity().members().stream().filter(m -> m.pipes().contains(pipe)).findFirst().orElseThrow();
        }

        /** Whether the pipe still belongs to a member that nothing drains. */
        static boolean kept(CapacitySnapshot capacity, PipeId pipe) {
            return capacity.members().stream().anyMatch(m -> m.pipes().contains(pipe) && !m.draining());
        }

        @Override public void close() throws IOException {
            finish.complete(null);
            for (var controller : controllers) controller.close();
            session.abort(0, "");
            fixture.server.abort(0, "");
            fixture.listener.close();
            // A retired pipe is released with its session, whose close notification lingers on the clock.
            try {
                for (var controller : controllers) {
                    SessionTestSupport.awaitWithAcks(clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), controller.done(),
                            ready -> ready.get(30, TimeUnit.SECONDS));
                }
            } catch (Exception failure) {
                throw new IllegalStateException("a controller did not end", failure);
            }
            loops.close();
        }
    }

    static AttachmentSpec spec(Directions directions) { return new AttachmentSpec(directions, PipeOptions.defaults()); }

    static MemberClaim claim(String candidate, PipeId... pipes) { return new MemberClaim(candidate, List.of(pipes)); }

    static ManageOptions claims(MemberClaim... claims) {
        var options = ManageOptions.builder();
        for (var claim : claims) options.claim(claim);
        return options.build();
    }

    static SessionTarget target(long revision, String candidate, int count) {
        var quota = SessionTarget.Quota.builder("quota").count(count).candidates(List.of(candidate)).build();
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("group", List.of(quota),
                SessionTarget.Rotation.NONE, 1))).build();
    }

    /** Publishes a target and waits until the planner finds nothing left to do for it. */
    static void settle(SessionControl control, SessionTarget target) throws Exception {
        control.setTarget(target);
        observe(control, view -> view.targetRevision() == target.revision()
                && view.blocked() == SessionControl.Blocking.NONE && view.attempts().isEmpty()
                && view.capacity().members().stream().noneMatch(CapacitySnapshot.Member::draining));
    }

    private record Membership(MemberId id, String candidate, List<PipeId> pipes, Directions expected, long joinedAt) {}

    private static List<Membership> membership(ZmuxSession session) throws IOException {
        return session.membership().capacity().members().stream()
                .map(m -> new Membership(m.id(), m.candidate(), m.pipes(), m.expected(), m.joinedAt())).toList();
    }

    @Test void claimsAtTheBindingFillTheQuotaAndItsExcessDrains() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            try (var control = rig.controller().manage(rig.session, target(1, ROUTE, 2),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                assertEquals(List.of(ROUTE, ROUTE), control.snapshot().capacity().members().stream()
                        .map(CapacitySnapshot.Member::candidate).toList(), "the first plan already counts the claims");
                settle(control, target(2, ROUTE, 2));
                control.setTarget(target(3, ROUTE, 1));
                awaitCapacity(rig.session, view -> view.members().stream().filter(m -> !m.draining()).count() == 1);
                assertEquals(0, rig.opens.get());
            }
        }
    }

    @Test void aLaterClaimWakesThePlannerAndDrainsWithItsCandidate() throws Exception {
        try (var rig = new Rig(); var control = rig.controller().manage(rig.session, target(1, ROUTE, 0))) {
            control.setDialAfter(ROUTE, Long.MAX_VALUE);
            control.setTarget(target(2, ROUTE, 1));
            observe(control, view -> view.blocked() == SessionControl.Blocking.DIAL_AFTER);
            var added = rig.add();
            var unclaimed = rig.add();
            control.claim(claim(ROUTE, added));
            // Nothing but the claim changes after the dial was held back.
            observe(control, view -> view.blocked() == SessionControl.Blocking.NONE);
            assertEquals(ROUTE, rig.member(added).candidate());

            control.setTarget(target(3, ROUTE, 0));
            var drained = awaitCapacity(rig.session, view -> !Rig.kept(view, added));
            assertTrue(Rig.kept(drained, unclaimed), "an unclaimed pipe stays the host's own");
            settle(control, target(4, ROUTE, 0));
            assertTrue(Rig.kept(rig.session.membership().capacity(), unclaimed));
            assertEquals("", rig.member(unclaimed).candidate());
            assertEquals(0, rig.opens.get());
        }
    }

    @Test void aSplitClaimBecomesTheOldestMemberAndRetiresTheOtherIdsWithoutAFault() throws Exception {
        try (var rig = new Rig(); var control = rig.controller().manage(rig.session, target(1, SPLIT, 0))) {
            var send = rig.add(PipeOptions.Direction.SEND_ONLY);
            rig.clock.advance(Duration.ofMillis(5));
            var receive = rig.add(PipeOptions.Direction.RECEIVE_ONLY);
            var first = rig.member(send);
            var second = rig.member(receive);
            assertTrue(first.joinedAt() < second.joinedAt());
            // The claim's order has no meaning. Quota 1 needs the merged member; a split start would be held back.
            control.setDialAfter(SPLIT, Long.MAX_VALUE);
            control.setTarget(target(2, SPLIT, 1));
            observe(control, view -> view.blocked() == SessionControl.Blocking.DIAL_AFTER);
            control.claim(claim(SPLIT, receive, send));
            observe(control, view -> view.targetRevision() == 2 && view.blocked() == SessionControl.Blocking.NONE);

            var member = rig.member(receive);
            assertEquals(new Membership(first.id(), SPLIT, List.of(send, receive), Directions.BOTH, first.joinedAt()),
                    new Membership(member.id(), member.candidate(), member.pipes(), member.expected(), member.joinedAt()));
            assertTrue(member.complete());
            assertEquals(2, member.paths().size());
            assertEquals(first.id(), rig.session.membership().memberOf(send).orElseThrow());
            assertEquals(first.id(), rig.session.membership().memberOf(receive).orElseThrow());
            assertTrue(rig.session.membership().capacity().members().stream().noneMatch(m -> m.id().equals(second.id())));

            control.setTarget(target(3, SPLIT, 0));
            awaitCapacity(rig.session, view -> !Rig.kept(view, send) && !Rig.kept(view, receive));
            assertEquals(0, rig.cache.retryMetrics(SPLIT, KIND, "").faults());
            assertEquals(0, rig.opens.get());
        }
    }

    @Test void aClaimedMemberReportsItsFaultToTheCandidate() throws Exception {
        try (var rig = new Rig(); var control = rig.controller().manage(rig.session, target(1, ROUTE, 0))) {
            var io = rig.carrier();
            var added = rig.add(PipeOptions.Direction.BIDIRECTIONAL, false, io);
            control.setDialAfter(ROUTE, Long.MAX_VALUE);
            control.setTarget(target(2, ROUTE, 1));
            control.claim(claim(ROUTE, added));
            io.writer().abort(new IOException("carrier lost"));
            io.reader().close();
            SessionTestSupport.await(rig.session, () -> rig.cache.retryMetrics(ROUTE, KIND, "").faults() == 1);
        }
    }

    /** A held pipe is confirmed; it fills a quota like a held member the controller opened. */
    @Test void aHeldPipeIsClaimable() throws Exception {
        try (var rig = new Rig(); var control = rig.controller().manage(rig.session, target(1, ROUTE, 0))) {
            var held = rig.add(PipeOptions.Direction.BIDIRECTIONAL, true, rig.carrier());
            control.setDialAfter(ROUTE, Long.MAX_VALUE);
            control.setTarget(target(2, ROUTE, 1));
            observe(control, view -> view.blocked() == SessionControl.Blocking.DIAL_AFTER);
            control.claim(claim(ROUTE, held));
            observe(control, view -> view.targetRevision() == 2 && view.blocked() == SessionControl.Blocking.NONE);
            var member = rig.member(held);
            assertTrue(member.complete());
            assertEquals(Directions.NONE, member.covered());
            rig.cache.report(ROUTE, KIND, "", CarrierCache.Outcome.FAILED);
            rig.clock.advance(RESET);
            assertEquals(1, rig.cache.score(ROUTE, KIND, "").cooldownLevel(), "it is watched, but not healthy yet");
        }
    }

    @Test void everyRefusalLeavesTheMembersAndTheBindingAsTheyWere() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            var send = rig.add(PipeOptions.Direction.SEND_ONLY);
            var pair = memberOfTwo(rig);
            var controller = rig.controller();
            // Its Hello gets no Reply.
            var silent = MemoryPipe.pair(Framing.BYTE_STREAM)[0].withCarrier(KIND);
            var before = rig.session.pipes().stream().map(io.zmux.ZmuxPipe::id).toList();
            Thread.ofVirtual().start(() -> assertThrows(IOException.class, () -> rig.session.addPipe(silent)));
            SessionTestSupport.await(rig.session, () -> rig.session.pipes().size() > before.size());
            var joining = rig.session.pipes().stream().map(io.zmux.ZmuxPipe::id).filter(id -> !before.contains(id)).findFirst().orElseThrow();

            refuseEverywhere(rig, controller, NoEligibleCandidateException.class, claim("missing", added));
            refuseEverywhere(rig, controller, PipeGoneException.class, claim(ROUTE, new PipeId(4000)));
            var invalid = IllegalArgumentException.class;
            refuseEverywhere(rig, controller, invalid, claim(QUIC, added));
            refuseEverywhere(rig, controller, invalid, claim(VARIANT, added));
            refuseEverywhere(rig, controller, invalid, claim(ROUTE, send));
            refuseEverywhere(rig, controller, invalid, claim(ROUTE, PipeId.BOOTSTRAP, added));
            refuseEverywhere(rig, controller, invalid, claim(SPLIT, send));
            refuseEverywhere(rig, controller, invalid, claim(OTHER, send));
            refuseEverywhere(rig, controller, invalid, claim(ROUTE, joining));
            refuseEverywhere(rig, controller, invalid, claim(ROUTE, added, added));
            refuseEverywhere(rig, controller, invalid, claim(ROUTE, pair.getFirst()));
            assertThrows(invalid, () -> claim(ROUTE));

            try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of(rig.member(added).id()))) {
                refuseEverywhere(rig, controller, CapacityChangeException.class, claim(ROUTE, added));
                change.cancel();
                change.done().get(30, TimeUnit.SECONDS);
            }
            try (var control = controller.manage(rig.session, target(1, ROUTE, 0))) {
                control.setDialAfter(ROUTE, Long.MAX_VALUE);
                control.setTarget(target(2, ROUTE, 1));
                control.claim(claim(ROUTE, added));
                assertThrows(invalid, () -> control.claim(claim(OTHER, added)));
                assertEquals(ROUTE, rig.member(added).candidate());
                assertThrows(invalid, () -> checkDraining(rig, controller, PipeId.BOOTSTRAP));
                // Nothing changes for a member of the candidate already, whatever its state.
                checkDraining(rig, controller, added);
            }
        }
    }

    /** Checks a claim on a pipe in the owner turn that starts its drain, so that it cannot retire in between. */
    private static void checkDraining(Rig rig, SessionController controller, PipeId pipe) throws IOException {
        Ports.ACCESS.run(rig.session, op -> {
            assertTrue(Ports.ACCESS.driver(rig.session).core().drainPipe(pipe.value()));
            try { controller.check(rig.session, List.of(claim(ROUTE, pipe)), null, List.of(), List.of()); }
            catch (IllegalArgumentException | io.zmux.ZmuxException refused) { return refused; }
            return null;
        });
    }

    /** One unattributed member of two duplex pipes, opened by the host's own capacity change. */
    private static List<PipeId> memberOfTwo(Rig rig) throws Exception {
        try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX, DUPLEX)), Set.of())) {
            var attempt = change.startMember(0, SessionTestSupport.memoryOpener(rig.fixture.listener, (spec, io) -> io.withCarrier(KIND)))
                    .completion();
            SessionTestSupport.awaitWithAcks(rig.clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), attempt,
                    ready -> ready.get(30, TimeUnit.SECONDS));
            assertNull(attempt.get().error());
            change.commit();
            return attempt.get().pipes();
        }
    }

    /** Refused at the binding, which stays absent, and on a live one, which stays usable. */
    private static void refuseEverywhere(Rig rig, SessionController controller, Class<? extends Exception> type, MemberClaim claim)
            throws Exception {
        var before = membership(rig.session);
        assertThrows(type, () -> controller.manage(rig.session, target(1, ROUTE, 0), claims(claim)));
        assertNull(Ports.ACCESS.binding(rig.session).control.get());
        assertEquals(before, membership(rig.session));
        try (var control = controller.manage(rig.session, target(1, ROUTE, 0))) {
            assertThrows(type, () -> control.claim(claim));
            assertEquals(before, membership(rig.session));
            settle(control, target(2, ROUTE, 0));
        }
        assertEquals(before, membership(rig.session));
    }

    @Test void onlyPipeZeroIsClaimableAmongThePipesThePeerStarted() throws Exception {
        try (var rig = new Rig()) {
            var joined = rig.add();
            var server = rig.fixture.server;
            var controller = rig.controller();
            awaitCapacity(server, view -> Rig.kept(view, joined));
            assertThrows(IllegalArgumentException.class, () -> controller.manage(server, target(1, ROUTE, 0), claims(claim(ROUTE, joined))));
            try (var control = controller.manage(server, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                assertThrows(IllegalArgumentException.class, () -> control.claim(claim(ROUTE, joined)));
                assertEquals(List.of(ROUTE, ""), membership(server).stream().map(Membership::candidate).toList());
            }
        }
    }

    @Test void oneRefusedClaimOfABatchAppliesNone() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            var controller = rig.controller();
            var before = membership(rig.session);
            for (var last : List.of(claim("missing", added), claim(QUIC, added), claim(ROUTE, PipeId.BOOTSTRAP))) {
                assertThrows(Exception.class, () -> controller.manage(rig.session, target(1, ROUTE, 1),
                        claims(claim(ROUTE, PipeId.BOOTSTRAP), last)));
                assertEquals(before, membership(rig.session));
            }
            try (var control = controller.manage(rig.session, target(1, ROUTE, 2), claims(claim(ROUTE, PipeId.BOOTSTRAP), claim(ROUTE, added)))) {
                settle(control, target(2, ROUTE, 2));
                assertEquals(0, rig.opens.get());
            }
        }
    }

    @Test void aTakeoverAppliesItsClaimsOrLeavesTheBinding() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            var next = rig.controller();
            var original = rig.controller().manage(rig.session, target(1, ROUTE, 1), claims(claim(ROUTE, PipeId.BOOTSTRAP)));
            var before = membership(rig.session);
            assertThrows(IllegalArgumentException.class, () -> next.takeOver(original, target(1, ROUTE, 2),
                    claims(claim(ROUTE, added), claim(QUIC, PipeId.BOOTSTRAP))));
            assertEquals(before, membership(rig.session));
            settle(original, target(2, ROUTE, 1));

            try (var control = next.takeOver(original, target(1, ROUTE, 2), claims(claim(ROUTE, added)))) {
                settle(control, target(2, ROUTE, 2));
                assertEquals(0, rig.opens.get());
                assertThrows(SessionController.StaleBindingException.class, () -> original.claim(claim(ROUTE, added)));
            }
        }
    }

    /** The drain of the replaced binding's unfinished change ends with that binding, so it refuses no claim of the takeover. */
    @Test void aTakeoverMayClaimWhatThePreviousBindingWasAboutToDrain() throws Exception {
        try (var rig = new Rig()) {
            var added = rig.add();
            var next = rig.controller();
            var replace = new SessionTarget.Replacement("move", Set.of(rig.member(added).id()), 0, List.of());
            var original = rig.controller().manage(rig.session, SessionTarget.builder(1).groups(target(1, ROUTE, 2).groups())
                    .replace(List.of(replace)).build(), claims(claim(ROUTE, PipeId.BOOTSTRAP)));
            rig.entered.get(30, TimeUnit.SECONDS);
            var before = membership(rig.session);
            assertThrows(CapacityChangeException.class, () -> original.claim(claim(ROUTE, added)));
            assertEquals(before, membership(rig.session));
            try (var control = next.takeOver(original, target(1, ROUTE, 2), claims(claim(ROUTE, added)))) {
                settle(control, target(2, ROUTE, 2));
                assertTrue(Rig.kept(rig.session.membership().capacity(), added));
                assertEquals(1, rig.opens.get());
            }
        }
    }

    /** Until its change commits, a member that the change added may still be rolled back. */
    @Test void aMemberOfAnUnfinishedChangeIsClaimableOnceItCommitted() throws Exception {
        try (var rig = new Rig(); var control = rig.controller().manage(rig.session, target(1, ROUTE, 0))) {
            try (var change = SessionTestSupport.change(rig.session, new MemberSpec("", List.of(DUPLEX)), Set.of())) {
                var attempt = change.startMember(0, SessionTestSupport.memoryOpener(rig.fixture.listener, (spec, io) -> io.withCarrier(KIND)))
                        .completion();
                SessionTestSupport.awaitWithAcks(rig.clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), attempt,
                        ready -> ready.get(30, TimeUnit.SECONDS));
                var pipe = attempt.get().pipes().getFirst();
                var before = membership(rig.session);
                var refused = assertThrows(CapacityChangeException.class, () -> control.claim(claim(ROUTE, pipe)));
                assertEquals(CapacityChangeException.Reason.BLOCKED_CAPACITY, refused.reason());
                assertEquals(before, membership(rig.session));
                assertEquals(io.zmux.CapacityChange.Status.COMMITTED, change.commit().status());
                control.setDialAfter(ROUTE, Long.MAX_VALUE);
                control.setTarget(target(2, ROUTE, 1));
                control.claim(claim(ROUTE, pipe));
                assertEquals(ROUTE, rig.member(pipe).candidate());
            }
        }
    }

    /** Holding a stable member ends its healthy time at once, also right after the binding and on a receive-only pipe. */
    @ParameterizedTest @ValueSource(strings = {ROUTE, SPLIT})
    void aHoldAfterTheBindingEndsTheHealthyTime(String candidate) throws Exception {
        try (var rig = new Rig()) {
            boolean split = candidate.equals(SPLIT);
            var held = rig.add(split ? PipeOptions.Direction.RECEIVE_ONLY : PipeOptions.Direction.BIDIRECTIONAL);
            var claim = split ? claim(SPLIT, rig.add(PipeOptions.Direction.SEND_ONLY), held) : claim(ROUTE, held);
            // Stable before the binding, so that no later edge reports it.
            Ports.ACCESS.run(rig.session, op -> {
                for (var id : claim.pipes()) Ports.ACCESS.driver(rig.session).core().observeStability(id.value());
                return null;
            });
            Runnable acks = () -> rig.clock.advance(Duration.ofNanos(ManualClock.ACK_DELAY_NANOS));
            awaitCapacity(rig.session, view -> view.members().stream().filter(m -> claim.pipes().containsAll(m.pipes()))
                    .allMatch(m -> m.stable() == m.expected()), acks);
            rig.cache.report(candidate, KIND, "", CarrierCache.Outcome.FAILED);
            try (var control = rig.controller().manage(rig.session, target(1, candidate, 1), claims(claim))) {
                var pipe = rig.session.pipes().stream().filter(p -> p.id().equals(held)).findFirst().orElseThrow();
                pipe.update(io.zmux.PipeUpdate.builder().hold(true).build());
                rig.clock.advance(RESET);
                assertEquals(1, rig.cache.score(candidate, KIND, "").cooldownLevel(), "a held member is not healthy");
                pipe.update(io.zmux.PipeUpdate.builder().hold(false).build());
                awaitCapacity(rig.session, view -> rig.cache.score(candidate, KIND, "").cooldownLevel() == 0, acks);
                control.release();
            }
        }
    }

    /** Rotation counts the bytes from the claim on, but the age from the time the pipe joined. */
    @Test void rotationCountsBytesFromTheClaimAndAgeFromTheJoin() throws Exception {
        int limit = 32 << 10;
        try (var rig = new Rig()) {
            transfer(rig, 2 * limit);
            try (var control = rig.controller().manage(rig.session, rotating(1, new SessionTarget.Rotation(Duration.ZERO, limit, 0)),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                settle(control, rotating(2, new SessionTarget.Rotation(Duration.ZERO, limit, 0)));
                assertEquals(0, rig.opens.get(), "bytes before the claim do not count");
                transfer(rig, limit);
                rig.entered.get(30, TimeUnit.SECONDS);
            }
        }
        try (var rig = new Rig()) {
            rig.clock.advance(Duration.ofMillis(50));
            try (var control = rig.controller().manage(rig.session, rotating(1, new SessionTarget.Rotation(Duration.ofMillis(20), 0, 0)),
                    claims(claim(ROUTE, PipeId.BOOTSTRAP)))) {
                rig.entered.get(30, TimeUnit.SECONDS);
                control.release();
            }
        }
    }

    private static SessionTarget rotating(long revision, SessionTarget.Rotation rotation) {
        var group = target(revision, ROUTE, 1).groups().getFirst();
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group(group.id(), group.quotas(), rotation, 1))).build();
    }

    /** Sends {@code bytes} on a stream of its own, with the clock running for its ACKs and pacing. */
    private static void transfer(Rig rig, int bytes) throws Exception {
        var received = CompletableFuture.supplyAsync(() -> {
            try {
                var out = rig.session.openUni();
                out.write(new byte[bytes]);
                out.finish();
                return rig.fixture.server.acceptUni(Duration.ofSeconds(30)).readToEnd(bytes).length;
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }, task -> Thread.ofVirtual().start(task));
        SessionTestSupport.awaitWithAcks(rig.clock, Duration.ofNanos(ManualClock.ACK_DELAY_NANOS), received,
                ready -> ready.get(30, TimeUnit.SECONDS));
        assertEquals(bytes, received.get());
    }

    @Test void repeatingAClaimSucceedsUnchangedAndAReleasedHandleIsStale() throws Exception {
        try (var rig = new Rig()) {
            var send = rig.add(PipeOptions.Direction.SEND_ONLY);
            var receive = rig.add(PipeOptions.Direction.RECEIVE_ONLY);
            var both = claim(SPLIT, send, receive);
            var control = rig.controller().manage(rig.session, target(1, SPLIT, 1), claims(both));
            var before = membership(rig.session);
            control.claim(both);
            assertThrows(IllegalArgumentException.class, () -> control.claim(claim(SPLIT, send)));
            assertEquals(before, membership(rig.session));
            control.release();
            assertThrows(SessionController.StaleBindingException.class, () -> control.claim(both));
            try (var again = rig.controller().manage(rig.session, target(1, SPLIT, 1), claims(both))) {
                assertEquals(before, membership(rig.session));
                settle(again, target(2, SPLIT, 1));
            }
            assertEquals(0, rig.opens.get());
        }
    }

    /** The same directions in another order are another registration. */
    @Test void aMemberAttributedUnderAnotherRegistrationIsAStaleDecision() throws Exception {
        try (var rig = new Rig()) {
            var both = claim(SPLIT, rig.add(PipeOptions.Direction.SEND_ONLY), rig.add(PipeOptions.Direction.RECEIVE_ONLY));
            var other = rig.controller(rig.candidate(SPLIT, KIND, "", List.of(spec(Directions.RECEIVE), spec(Directions.SEND))));
            try (var control = rig.controller().manage(rig.session, target(1, SPLIT, 1), claims(both))) {
                var before = membership(rig.session);
                assertThrows(SessionController.StaleDecisionException.class, () -> Ports.ACCESS.run(rig.session, op -> {
                    try { other.check(rig.session, List.of(both), null, List.of(), List.of()); }
                    catch (SessionController.StaleDecisionException | io.zmux.ZmuxException refused) { return refused; }
                    return null;
                }));
                assertEquals(before, membership(rig.session));
                control.claim(both);
            }
        }
    }

    @Test void claimsAreImmutableValues() {
        var pipes = new ArrayList<>(List.of(PipeId.BOOTSTRAP));
        var claim = new MemberClaim(ROUTE, pipes);
        pipes.clear();
        assertEquals(claim(ROUTE, PipeId.BOOTSTRAP), claim);
        var builder = ManageOptions.builder().claim(claim);
        var options = builder.build();
        builder.claim(claim);
        assertEquals(List.of(claim), options.claims());
        assertEquals(List.of(), ManageOptions.DEFAULT.claims());
    }
}
