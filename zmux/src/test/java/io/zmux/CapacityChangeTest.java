package io.zmux;

import io.zmux.control.Candidate;
import io.zmux.control.ManageOptions;
import io.zmux.control.SessionControl;
import io.zmux.control.SessionController;
import io.zmux.control.SessionTarget;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.hosttest.HostContract;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public final class CapacityChangeTest {
    private CapacityChangeTest() {}

    /** A confirmed member whose attachment fails ends a growth or replacement batch at once. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(60)
    void aConfirmedMemberThatLostItsAttachmentEndsTheBatch(boolean replacement) throws Exception {
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).multipath(SessionTestSupport.paths(3).steadyAttachments(3).stabilityHold(Duration.ofHours(1)).build()).build())) {
            var initial = fixture.client.membership().capacity();
            var base = initial.members().getFirst().id();
            var spec = new MemberSpec("replacement", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            var request = ChangeRequest.builder(initial.policyRevision(), initial.observed(), Duration.ofHours(1)).add(List.of(spec)).drain(replacement ? Set.of(base) : Set.of()).build();
            try (var change = fixture.client.membership().beginChange(request)) {
                Attempt attempt = change.startMember(0, args -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                });
                var result = attempt.completion().get(30, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(), () -> String.valueOf(result.error()));
                if (replacement) assertEquals(CapacityChange.Status.WAITING_STABILITY, change.commit().status());
                var pipe = fixture.client.pipes().stream().filter(p -> p.id().equals(result.pipes().getFirst())).findFirst().orElseThrow();
                pipe.abort();
                SessionTestSupport.await(fixture.client, () -> SessionTestSupport.isInactive(pipe));
                // The hold has an hour left: only the lost attachment ends the batch.
                assertEquals(CapacityChange.Status.ATTEMPT_FAILED, change.commit().status());
            }
        }
    }

    /** A drained member that left the session before the commit is already retired: the replacement stays. */
    @Test
    @Timeout(60)
    void aReplacementCommitsWhenItsDrainedMemberAlreadyLeft() throws Exception {
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 3).multipath(SessionTestSupport.paths(3).steadyAttachments(3).stabilityHold(Duration.ofHours(1)).build()).build())) {
            var initial = fixture.client.membership().capacity();
            var old = initial.members().getFirst();
            var spec = new MemberSpec("replacement", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            var request = ChangeRequest.builder(initial.policyRevision(), initial.observed(), Duration.ofHours(1)).add(List.of(spec)).drain(Set.of(old.id())).build();
            try (var change = fixture.client.membership().beginChange(request)) {
                Attempt attempt = change.startMember(0, args -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                });
                var result = attempt.completion().get(30, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(), () -> String.valueOf(result.error()));
                // The hold has an hour left: while the old member is present the commit waits for stability.
                assertEquals(CapacityChange.Status.WAITING_STABILITY, change.commit().status());
                for (var id : old.pipes()) {
                    fixture.client.pipes().stream().filter(p -> p.id().equals(id)).findFirst().orElseThrow().abort();
                }
                SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.members().stream().noneMatch(m -> m.id().equals(old.id())));
                var committed = change.commit();
                assertEquals(CapacityChange.Status.COMMITTED, committed.status());
                assertEquals(Set.of(), committed.draining());
                var replacement = committed.capacity().members().stream().filter(m -> m.pipes().containsAll(result.pipes())).findFirst().orElseThrow();
                assertFalse(replacement.draining());
                assertTrue(replacement.complete());
            }
        }
    }

    public static void execute(Map<String, Object> scenario) throws Exception {
        var hold = ManualClock.micros(HostContract.object(scenario.get("setup")).get("settle_us"));
        var clock = ManualClock.eagerHost();
        try (var loops = EventLoops.create(2);
             var fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 6)
                     .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                     .multipath(SessionTestSupport.paths(6).steadyAttachments(6)
                             .stabilityHold(hold).build()).build())) {
            var open = SessionTestSupport.memoryOpener(fixture.listener, (unused, carrier) -> carrier);
            var split = new MemberSpec("old", List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                    new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults())));
            var initial = fixture.client.membership().capacity();
            var add = ChangeRequest.builder(initial.policyRevision(), initial.observed(), Duration.ofSeconds(30)).add(List.of(split)).build();
            Attempt.Result old;
            try (var change = fixture.client.membership().beginChange(add)) {
                old = change.startMember(0, open).completion().get(10, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, old.disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
            }
            var send = fixture.client.pipes().stream().filter(p -> p.id().equals(old.pipes().getFirst())).findFirst().orElseThrow();
            var receive = fixture.client.pipes().stream().filter(p -> p.id().equals(old.pipes().getLast())).findFirst().orElseThrow();
            var opened = new CompletableFuture<Void>();
            var confirm = new CompletableFuture<Void>();
            var duplex = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
            var candidate = Candidate.builder("replacement", CarrierKind.STREAMING, args -> {
                        opened.complete(null);
                        confirm.join();
                        return open.open(args);
                    }).canStart(false).layout(duplex).build();
            var quota = SessionTarget.Quota.builder("replacement").count(1).directions(Directions.BOTH)
                    .candidates(List.of(candidate.id())).build();
            var group = new SessionTarget.Group("pool", List.of(quota), SessionTarget.Rotation.NONE, 1);
            var target = SessionTarget.builder(1).groups(List.of(group)).replace(List.of(new SessionTarget.Replacement("retire-old", Set.of(old.member()), 0, List.of()))).build();
            try (var controller = new SessionController(SessionController.Options.builder("stale-retirement", List.of(candidate))
                    .clockDomain(clock.domain()).build())) {
                SessionControl control = null;
                SessionControl.Snapshot progress = null;
                long retiredAt = 0;
                try {
                    for (var item : HostContract.list(scenario.get("steps"))) {
                        var step = HostContract.object(item);
                        String operation = HostContract.string(step.get("op"));
                        String action = HostContract.string(step.getOrDefault("action", ""));
                        String receiver = HostContract.string(step.getOrDefault("target", ""));
                        switch (operation + "/" + receiver + "/" + action) {
                            case "carrier/old/drop_send" -> {
                                send.abort();
                                SessionTestSupport.awaitCapacity(fixture.client, capacity -> capacity.members().stream()
                                        .anyMatch(m -> m.id().equals(old.member()) && !m.complete() && m.covered() == Directions.RECEIVE));
                            }
                            case "call/pool/replace" -> {
                                assertEquals("old", HostContract.object(step.get("args")).get("member"));
                                assertNull(control, "replacement intent already installed");
                                control = controller.manage(fixture.client, target, ManageOptions.DEFAULT);
                            }
                            case "carrier/replacement/confirm" -> {
                                opened.get(10, TimeUnit.SECONDS);
                                assertTrue(confirm.complete(null), "opener already released");
                                progress = SessionTestSupport.observe(control, view -> view.blocked() == SessionControl.Blocking.STABILITY);
                            }
                            case "carrier/old/drop_receive" -> {
                                receive.abort();
                                retiredAt = awaitRetirement(fixture.client, old.member(), clock);
                            }
                            case "barrier//quiesce" -> progress = SessionTestSupport.observe(control, view ->
                                    view.blocked() == SessionControl.Blocking.NONE
                                            && view.capacity().members().stream().noneMatch(m -> m.id().equals(old.member()))
                                            && view.capacity().members().stream().anyMatch(m -> m.complete() && m.candidate().equals(candidate.id())));
                            case "expect/pool/" -> {
                                assertNotNull(progress, "no controller observation");
                                var replacement = progress.replacements().stream().filter(r -> r.member().equals(old.member()))
                                        .findFirst().orElseThrow();
                                var reason = replacement.reason();
                                var blocked = progress.blocked();
                                boolean drained = reason == SessionControl.ReplacementReason.DRAINING
                                        || reason == SessionControl.ReplacementReason.RETIRED
                                        || reason == SessionControl.ReplacementReason.AWAITING_COVERAGE;
                                HostContract.compare(HostContract.object(step.get("values")), Map.of(
                                        "blocked_reason", blocked == SessionControl.Blocking.STABILITY ? "settle_pending"
                                                : blocked.name().toLowerCase(java.util.Locale.ROOT),
                                        "clock_advanced_after_retirement_us", (clock.now() - retiredAt) / 1_000,
                                        "stale_retirement", replacement.state() == SessionControl.ReplacementOutcome.ABANDONED
                                                && reason == SessionControl.ReplacementReason.GONE,
                                        "old_drains", drained ? 1 : 0));
                            }
                            default -> fail("unknown stale-retirement action " + step);
                        }
                    }
                } finally {
                    confirm.cancel(false);
                    if (control != null) control.close();
                }
            }
        }
    }

    private static long awaitRetirement(ZmuxSession session, MemberId old, ManualClock clock) throws Exception {
        java.util.function.Predicate<CapacitySnapshot> retired = capacity -> capacity.members().stream()
                .noneMatch(member -> member.id().equals(old));
        long ackDeadline = clock.now() + 2 * ManualClock.ACK_DELAY_NANOS;
        // Deliver the transport's delayed ACKs for retirement. Check on the owner before moving the clock
        // so a late ACK cannot move time after the old member is already gone.
        SessionTestSupport.awaitCapacity(session, retired, () -> assertDoesNotThrow(() -> session.run(op -> {
            if (!retired.test(session.capacityOnOwner())) clock.advanceWithin(ackDeadline - clock.now());
            return null;
        })));
        return clock.now();
    }

    @Test @Timeout(60) void aSplitMemberConsumesTwoAttachmentsButSharesOnePhysicalConnection() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 3))) {
            var initial = fixture.client.membership().capacity();
            var spec = new MemberSpec("split", List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
                    new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults())));
            var request = ChangeRequest.builder(initial.policyRevision(), initial.observed(), Duration.ofSeconds(45)).add(List.of(spec)).build();
            var observed = fixture.client.membership().capacityChanged(initial.observed());
            try (var change = fixture.client.membership().beginChange(request)) {
                // Progress on the bootstrap pipe can also advance the observation revision.
                var snapshot = observed.get(30, TimeUnit.SECONDS);
                while (snapshot.reserved() != 2) {
                    snapshot = fixture.client.membership().capacityChanged(snapshot.observed()).get(30, TimeUnit.SECONDS);
                }
                var opening = new java.util.concurrent.CompletableFuture<Void>();
                Object physical = new Object();
                Attempt attempt = change.startMember(0, args -> {
                    opening.join();
                    var opened = new ArrayList<PipeIo>();
                    for (int i = 0; i < args.layout().size(); i++) {
                        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                        fixture.listener.adapter().handle(pair[1].withCarrierConn(physical), JoinHint.inBand(null));
                        opened.add(pair[0].withCarrierConn(physical));
                    }
                    return new CarrierOpener.Opened(opened);
                });
                try {
                    assertTrue(attempt.completion().cancel(false));
                    assertEquals(CapacityChange.Status.WAITING_CONFIRMATION, change.commit().status());
                } finally {
                    opening.complete(null);
                }
                var result = attempt.completion().get(30, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(), () -> String.valueOf(result.error()));
                assertEquals(2, result.pipes().size());
                var committed = change.commit();
                assertEquals(CapacityChange.Status.COMMITTED, committed.status());
                var capacity = committed.capacity();
                assertEquals(3, capacity.localAttachments());
                assertEquals(0, capacity.reserved());
                assertEquals(2, capacity.localCarriers());
                var member = capacity.members().stream().filter(m -> m.id().equals(result.member())).findFirst().orElseThrow();
                assertEquals(result.pipes(), member.pipes());
                assertEquals(Directions.BOTH, member.covered());
            }
        }
    }

    /** A held member is complete (its hold is looked through), so its change commits; it serves and carries nothing. */
    @Test @Timeout(60) void aChangeAddingAHeldMemberCommitsWithoutServing() throws Exception {
        var clock = new ManualClock();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 3).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build()).build())) {
            SessionTestSupport.quiesce(fixture, clock);
            var initial = fixture.client.membership().capacity();
            var spec = new MemberSpec("held", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.builder().hold(true).build())));
            var request = ChangeRequest.builder(initial.policyRevision(), initial.observed(), Duration.ofSeconds(45)).add(List.of(spec)).build();
            try (var change = fixture.client.membership().beginChange(request)) {
                Attempt attempt = change.startMember(0, args -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                });
                var result = attempt.completion().get(30, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.CONFIRMED, result.disposition(), () -> String.valueOf(result.error()));
                var committed = change.commit();
                assertEquals(CapacityChange.Status.COMMITTED, committed.status());
                var capacity = committed.capacity();
                var member = capacity.members().stream().filter(m -> m.id().equals(result.member())).findFirst().orElseThrow();
                assertTrue(member.complete());
                assertEquals(1, member.heldAttachments());
                assertEquals(Directions.NONE, member.covered());
                assertEquals(initial.covered(), capacity.covered());
                assertEquals(initial.stable(), capacity.stable());
                var held = fixture.client.pipes().stream().filter(p -> p.id().equals(result.pipes().getFirst())).findFirst().orElseThrow();
                assertTrue(held.held());
                // Drain the join exchange before measuring the held pipe.
                SessionTestSupport.quiesce(fixture, clock);
                long before = held.stats().orElseThrow().bytesSent();
                var incoming = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                    try { return SessionTest.readAll(fixture.server.acceptBi()); } catch (Exception e) { throw new RuntimeException(e); }
                });
                byte[] data = new byte[256 << 10];
                var stream = fixture.client.openBi(Preamble.EMPTY);
                stream.write(data);
                stream.finish();
                SessionTestSupport.quiesce(fixture, clock);
                // Service pacing and delayed ACKs in order, allowing one held-pipe probe interval.
                clock.advanceInSteps(Liveness.DEFAULT_STANDBY_PROBE, () -> SessionTestSupport.quiesce(fixture, clock));
                assertEquals(data.length, incoming.get(30, TimeUnit.SECONDS).length);
                SessionTestSupport.quiesce(fixture, clock);
                assertTrue(held.stats().orElseThrow().bytesSent() - before < 4096);
                assertTrue(held.held());
                assertEquals(initial.covered(), fixture.client.membership().capacity().covered());
            }
        }
    }
}
