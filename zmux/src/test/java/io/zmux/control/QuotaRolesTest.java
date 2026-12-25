package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.MemberId;
import io.zmux.PipeOptions;
import io.zmux.PipeStats;
import io.zmux.SessionTestSupport;
import io.zmux.ZmuxSession;

import static io.zmux.hosttest.HostContract.integer;
import static io.zmux.hosttest.HostContract.list;
import static io.zmux.hosttest.HostContract.object;
import static io.zmux.hosttest.HostContract.require;
import static io.zmux.hosttest.HostContract.string;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.testutil.Watchdog;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The quota primary ratio: the shared vectors against the role evaluation and the controller ranking and upgrade
 * gate it reads, and the managed path that applies the roles to the pipes.
 */
public final class QuotaRolesTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());
    // The cache's score of a carrier it has no entry for.
    private static final CarrierCache.Score UNSCORED = score(.125, .125, 0);

    private QuotaRolesTest() {}

    private static CarrierCache.Score score(double score, double upgrade, long attempts) {
        return new CarrierCache.Score(score, upgrade, attempts, 0, 0, Duration.ZERO, Optional.empty(), Duration.ZERO, 0,
                .5, .5, Optional.empty(), Optional.empty());
    }

    /** Replays one case; every expectation is consumed. */
    public static void execute(Map<String, Object> test) {
        var setup = object(test.get("setup"));
        var choice = "d160".equals(setup.get("choice")) ? SessionController.Choice.D160 : SessionController.Choice.STATIC;
        double ratio = ((Number) setup.get("upgrade_ratio")).doubleValue();
        int percent = (int) integer(setup.get("primary_percent"));
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        var candidates = new ArrayList<Candidate>();
        var ids = new ArrayList<String>();
        for (var item : list(setup.get("candidates"))) {
            var c = object(item);
            String id = string(c.get("id"));
            ids.add(id);
            candidates.add(Candidate.builder(id, CarrierKind.QUIC, unused).tier(integer(c.get("tier"))).standby((Boolean) c.get("standby")).canStart(false).layout(List.of(DUPLEX)).build());
        }
        var scores = new HashMap<String, CarrierCache.Score>();
        var retry = new HashSet<String>();
        var degraded = new HashSet<String>();
        Set<MemberId> primaries = Set.of();
        // The roles of the last evaluation, and whether it flipped one.
        var roles = new HashMap<MemberId, Boolean>();
        boolean changed = false;
        var members = new ArrayList<MemberId>();
        var options = SessionController.Options.builder("quota-roles-" + UUID.randomUUID(), candidates).choice(choice).upgradeRatio(ratio).build();
        try (var controller = new SessionController(options)) {
            int expectations = 0;
            for (var item : list(test.get("steps"))) {
                var step = object(item);
                var args = step.get("args") == null ? Map.<String, Object>of() : object(step.get("args"));
                String op = string(step.get("op")) + " " + string(step.get("target")) + " " + step.get("action");
                switch (op) {
                    case "call quota set_primary_percent" -> percent = (int) integer(args.get("percent"));
                    case "call quota evaluate" -> {
                        var inputs = new ArrayList<PrimaryRoles.Member>();
                        members.clear();
                        for (var m : list(args.get("members"))) {
                            var member = object(m);
                            var id = new MemberId(integer(member.get("id")));
                            members.add(id);
                            inputs.add(new PrimaryRoles.Member(id, string(member.get("candidate")), (Boolean) member.get("settled"),
                                    Boolean.TRUE.equals(member.get("held")), primaries.contains(id)));
                        }
                        java.util.function.Function<Candidate, CarrierCache.Score> scored =
                                c -> scores.getOrDefault(c.id(), UNSCORED);
                        var ranking = new PrimaryRoles.Ranking(controller.ranked(ids, false, Set.of(), Set.of(), scored),
                                choice == SessionController.Choice.D160,
                                (x, y) -> SessionController.upgradeGate(choice, ratio, scored.apply(x), scored.apply(y)),
                                c -> retry.contains(c.id()), degraded::contains);
                        primaries = PrimaryRoles.primaries(percent, ranking, inputs, new HashSet<>());
                        // A flip: a known member's role changed, or a member new to a ratio quota became primary.
                        changed = false;
                        var next = new HashMap<MemberId, Boolean>();
                        for (var id : members) {
                            boolean primary = primaries.contains(id);
                            Boolean was = roles.get(id);
                            changed |= was != null ? was != primary : primary && percent != 0;
                            next.put(id, primary);
                        }
                        roles.clear();
                        roles.putAll(next);
                    }
                    default -> {
                        if (string(step.get("op")).equals("carrier") && "score".equals(step.get("action"))) {
                            String id = string(step.get("target"));
                            scores.put(id, score(((Number) args.get("score")).doubleValue(), ((Number) args.get("upgrade_score")).doubleValue(),
                                    integer(args.get("attempts"))));
                            if ((Boolean) args.get("retry")) retry.add(id);
                            else retry.remove(id);
                        } else if (string(step.get("op")).equals("carrier") && "degrade".equals(step.get("action"))) {
                            String id = string(step.get("target"));
                            if ((Boolean) args.get("degraded")) degraded.add(id);
                            else degraded.remove(id);
                        } else if (op.startsWith("expect roles")) {
                            var values = new LinkedHashMap<>(object(step.get("values")));
                            var primary = new ArrayList<Long>();
                            var standby = new ArrayList<Long>();
                            for (var id : members) (primaries.contains(id) ? primary : standby).add(id.value());
                            primary.sort(null);
                            standby.sort(null);
                            assertEquals(longs(values.remove("primary")), primary, test.get("id") + ": primary");
                            assertEquals(longs(values.remove("standby")), standby, test.get("id") + ": standby");
                            assertEquals(values.remove("capacity_changed"), changed, test.get("id") + ": capacity_changed");
                            require(values.isEmpty(), test.get("id") + ": unconsumed expectations " + values.keySet());
                            expectations++;
                        } else {
                            throw new IllegalArgumentException("Java has no quota-roles adapter for " + op);
                        }
                    }
                }
            }
            require(expectations > 0, test.get("id") + ": no expectation");
        }
    }

    private static List<Long> longs(Object values) {
        return list(values).stream().map(v -> ((Number) v).longValue()).toList();
    }

    @Test void percentOutsideRangeIsRejected() {
        var builder = SessionTarget.Quota.builder("q");
        assertThrows(IllegalArgumentException.class, () -> builder.primaryPercent(101));
        assertThrows(IllegalArgumentException.class, () -> builder.primaryPercent(-1));
        assertThrows(IllegalArgumentException.class, () -> new SessionTarget.Quota("q", 1, Directions.BOTH, List.of("x"), Map.of(),
                Optional.empty(), 101));
        assertEquals(100, builder.primaryPercent(100).build().primaryPercent());
    }

    private static SessionTarget target(long revision, int percent) {
        var quota = SessionTarget.Quota.builder("q").count(3).candidates(List.of("x", "y")).primaryPercent(percent).build();
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
    }

    /** The managed binding applies the roles to the members' pipes and a new percent rewrites them in place. */
    @Test @Timeout(60) void managedPercentAppliesStandbyAndChangesInPlace() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            CarrierOpener opener = request -> {
                var io = MemoryPipe.pair(Framing.BYTE_STREAM);
                fixture.listener.adapter().handle(io[1], JoinHint.inBand(null));
                return new CarrierOpener.Opened(List.of(io[0]));
            };
            var candidates = List.of(Candidate.builder("x", CarrierKind.QUIC, opener).canStart(false).layout(List.of(DUPLEX)).build(),
                    Candidate.builder("y", CarrierKind.QUIC, opener).canStart(false).layout(List.of(DUPLEX)).build());
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), candidates)
                    .limits(SessionController.Limits.DEFAULT.withMaximumOpeners(2).withAttemptTimeout(Duration.ofSeconds(45))).build();
            try (var controller = new SessionController(options); var control = controller.manage(fixture.client, target(1, 67), ManageOptions.DEFAULT)) {
                var snapshot = await(control, s -> roles(s, 2, 1));
                var members = Set.copyOf(snapshot.roles().getFirst().primary());
                members = union(members, snapshot.roles().getFirst().standby());
                assertEquals(1, standbyPipes(fixture.client, snapshot), "one member's pipe is standby");

                assertEquals(1, peerStandbyPipes(fixture.server, snapshot, 1), "the peer received one receive-standby request");

                // A flip without a membership change notifies capacity watchers.
                long before = fixture.client.membership().capacity().observed();
                long notified = control.roleNotifications();
                control.setTarget(target(2, 34));
                snapshot = await(control, s -> s.targetRevision() == 2 && roles(s, 1, 2));
                assertTrue(fixture.client.membership().capacity().observed() > before, "a role flip is a capacity change");
                assertEquals(notified + 1, control.roleNotifications(), "one application with flips notifies once");
                assertEquals(members, union(Set.copyOf(snapshot.roles().getFirst().primary()), snapshot.roles().getFirst().standby()),
                        "the percent changes roles in place, without new members");
                assertEquals(2, standbyPipes(fixture.client, snapshot));
                assertEquals(2, peerStandbyPipes(fixture.server, snapshot, 2), "a role change overwrites the earlier request");

                // The same roles applied again notify nothing.
                long steady = control.roleNotifications();
                control.setTarget(target(3, 34));
                await(control, s -> s.targetRevision() == 3 && roles(s, 1, 2));
                assertEquals(steady, control.roleNotifications(), "unchanged roles notify nothing");

                control.setTarget(target(4, 0));
                snapshot = await(control, s -> s.targetRevision() == 4 && s.roles().isEmpty());
                assertEquals(0, standbyPipes(fixture.client, snapshot), "zero returns every member to its candidate's preferences");
                assertEquals(members, matched(snapshot));
                assertEquals(0, peerStandbyPipes(fixture.server, snapshot, 0));
                control.release();
                control.done().get(30, TimeUnit.SECONDS);
            }
        }
    }

    private static Set<MemberId> union(Set<MemberId> a, List<MemberId> b) {
        var out = new HashSet<>(a);
        out.addAll(b);
        return out;
    }

    private static boolean roles(SessionControl.Snapshot s, int primary, int standby) {
        return s.roles().size() == 1 && s.roles().getFirst().primary().size() == primary
                && s.roles().getFirst().standby().size() == standby && s.roles().getFirst().group().equals("g");
    }

    private static Set<MemberId> matched(SessionControl.Snapshot s) {
        var out = new HashSet<MemberId>();
        for (var m : s.capacity().members()) if (!m.candidate().isEmpty() && !m.draining()) out.add(m.id());
        return out;
    }

    private static SessionControl.Snapshot await(SessionControl control, Predicate<SessionControl.Snapshot> condition) throws Exception {
        var current = control.snapshot();
        long deadline = Watchdog.deadline();
        while (!condition.test(current)) {
            var last = current;
            current = control.awaitSnapshotChange(current)
                    .get(Watchdog.remaining(deadline, "the awaited roles", () -> last), TimeUnit.NANOSECONDS);
        }
        return current;
    }

    /**
     * Waits until the peer's outbound direction of the snapshot's candidate member pipes reports {@code want} standby
     * requests, which only PIPE_STATUS or the Hello status carry.
     */
    private static long peerStandbyPipes(ZmuxSession peer, SessionControl.Snapshot snapshot, long want) throws java.io.IOException {
        var pipes = new HashSet<Long>();
        for (var m : snapshot.capacity().members()) {
            if (!m.candidate().isEmpty() && !m.draining()) for (var id : m.pipes()) pipes.add(id.value());
        }
        long deadline = Watchdog.deadline();
        for (;;) {
            long standby = 0;
            for (var pipe : peer.pipes()) {
                if (!pipes.contains(pipe.id().value())) continue;
                var stats = pipe.stats().orElseThrow();
                if (stats.standby() && stats.standbySource() == PipeStats.SettingSource.PEER) standby++;
            }
            if (standby == want) return standby;
            long seen = standby;
            Watchdog.remaining(deadline, "the peer's standby requests", () -> seen);
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    /** The pipes of the snapshot's candidate members that are standby; each pipe's two directions agree. */
    private static long standbyPipes(ZmuxSession session, SessionControl.Snapshot snapshot) throws java.io.IOException {
        var pipes = new HashSet<Long>();
        for (var m : snapshot.capacity().members()) {
            if (!m.candidate().isEmpty() && !m.draining()) for (var id : m.pipes()) pipes.add(id.value());
        }
        long standby = 0;
        for (var pipe : session.pipes()) {
            if (!pipes.contains(pipe.id().value())) continue;
            var stats = pipe.stats().orElseThrow();
            assertEquals(stats.standby(), stats.receiveStandby(), "pipe " + pipe.id() + " directions disagree");
            if (stats.standby()) standby++;
        }
        return standby;
    }
}
