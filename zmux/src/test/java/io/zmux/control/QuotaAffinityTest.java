package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.Backoff;
import io.zmux.CapacityLimits;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ClockDomain;
import io.zmux.Directions;
import io.zmux.ManualClock;
import io.zmux.MemberId;
import io.zmux.PipeId;
import io.zmux.PipeOptions;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;

/**
 * Exercises quota carrier affinity against the
 * binding's anchor owner with the controller's ranking, cache and upgrade gate. The driver models the
 * reconciliation loop: one start per round, per-key single attempt, and planned replacements that add before they
 * drain. Time is the injected clock; cooldown draws are fixed; nothing sleeps.
 */
public final class QuotaAffinityTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;
    private static final QuotaAnchors.Key KEY = new QuotaAnchors.Key("g", "q");
    private static final int ROUNDS = 64;

    private QuotaAffinityTest() {}

    public static void execute(Map<String, Object> scenario) {
        new Driver(scenario).run();
    }

    /** The return hold counts from the last fault and its retry, not from a later health reset. */
    @org.junit.jupiter.api.Test @Timeout(60) void lastFaultSurvivesAHealthReset() {
        var clock = new ManualClock();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT
                .withBackoff(new Backoff(Duration.ofSeconds(1), Duration.ofMinutes(1), 0, 0)),
                clock.domain(), new FullDraw());
        var key = new CarrierCache.Key("x", KIND, "");
        cache.report("x", KIND, "", CarrierCache.Outcome.FAILED);
        Long since = cache.returnSince(key);
        assertEquals(Long.valueOf(clock.now() + Duration.ofSeconds(1).toNanos()), since,
                "the committed fault supplies the return hold origin");
        var reset = cache.config().healthReset();
        clock.advance(reset.plusSeconds(1));
        cache.report("x", KIND, "", CarrierCache.Outcome.RECOVERED,
                CarrierCache.Observation.NOW.withAt(io.zmux.control.Ports.ACCESS.wallTime(clock.domain(), clock.now())).withDuration(reset));
        assertEquals(0, cache.score("x", KIND, "").cooldownLevel(), "the health reset cleared the cooldown");
        assertEquals(since, cache.returnSince(key), "the hold keeps its origin through the reset");
    }

    /** A protocol refusal backoff reports refusal_backoff on failover; an ordinary fault and a degradation report cooling. */
    @org.junit.jupiter.api.Test @Timeout(60) void refusalBackoffFailsOverAsRefusalBackoff() {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT
                .withBackoff(new Backoff(Duration.ofSeconds(1), Duration.ofMinutes(1), 0, 0)),
                domain, new FullDraw());
        var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        var candidates = Stream.of("x", "y").map(id ->
                Candidate.builder(id, KIND, unused).canStart(false).layout(layout).build()).toList();
        try (var controller = new SessionController(SessionController.Options.builder("affinity-refusal", candidates).cache(cache).clockDomain(domain).build())) {
            var capacity = new CapacitySnapshot(0, 0, 0, 0, Directions.BOTH, Directions.BOTH, Directions.BOTH, List.of(), 64, 0, 0, 0, 0, 0, 0,
                    CapacityLimits.defaults(), Map.of());
            var ports = QuotaAnchors.ports(controller, () -> capacity, c -> 0L, (c, d, now) -> 0L);
            var quota = SessionTarget.Quota.builder("q").count(1).candidates(List.of("x", "y")).affinity(QuotaAffinity.defaults()).build();
            var x = controller.candidate("x");
            cache.report("x", KIND, "", CarrierCache.Outcome.REJECTED);
            assertEquals(CarrierCache.Suppression.REFUSAL_BACKOFF, ports.unavailable(x, quota, ports.degraded(quota, ports.now())));
            assertEquals(AffinityBlocker.REFUSAL_BACKOFF, AffinityBlocker.of(ports.unavailable(x, quota, ports.degraded(quota, ports.now()))));
            clock.advance(Duration.ofMinutes(2));
            assertNull(ports.unavailable(x, quota, ports.degraded(quota, ports.now())));
            cache.report("x", KIND, "", CarrierCache.Outcome.FAILED);
            assertEquals(AffinityBlocker.COOLING, AffinityBlocker.of(ports.unavailable(x, quota, ports.degraded(quota, ports.now()))));
            assertFalse(new String(cache.export(), java.nio.charset.StandardCharsets.UTF_8).contains("refus"));
            // A degradation of a needed direction reports cooling.
            var degraded = QuotaAnchors.ports(controller, () -> capacity, c -> 0L, (c, d, now) -> Long.MAX_VALUE);
            assertEquals(AffinityBlocker.COOLING, AffinityBlocker.of(degraded.unavailable(controller.candidate("y"), quota, degraded.degraded(quota, degraded.now()))));
            assertEquals("cooling", AffinityBlocker.COOLING.reason());
        }
    }

    /** Choosing a failover or a return records nothing, however often it is chosen; only a started member moves the anchor. */
    @org.junit.jupiter.api.Test @Timeout(60) void onlyAStartedMemberMovesTheAnchor() {
        var clock = new ManualClock();
        var domain = clock.domain();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT
                .withBackoff(new Backoff(Duration.ofSeconds(1), Duration.ofMinutes(1), 0, 0)), domain, new FullDraw());
        var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
        CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
        var candidates = List.of(Candidate.builder("x", KIND, unused).canStart(false).layout(layout).build(),
                Candidate.builder("y", KIND, unused).tier(1).canStart(false).layout(layout).build());
        try (var controller = new SessionController(SessionController.Options.builder("affinity-start", candidates)
                .cache(cache).clockDomain(domain).build())) {
            var capacity = new CapacitySnapshot(0, 0, 0, 0, Directions.BOTH, Directions.BOTH, Directions.BOTH, List.of(), 64, 0, 0, 0, 0, 0, 0,
                    CapacityLimits.defaults(), Map.of());
            var quota = SessionTarget.Quota.builder("q").count(3).candidates(List.of("x", "y"))
                    .affinity(QuotaAffinity.returnHold(Duration.ofSeconds(1))).build();
            var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("g", List.of(quota), SessionTarget.Rotation.NONE, 1))).build();
            var anchors = new QuotaAnchors(QuotaAnchors.ports(controller, () -> capacity, c -> 0L, (c, d, now) -> 0L));
            anchors.retarget(target);
            var members = new ArrayList<>(List.of(settled(1, "x"), settled(2, "x"), settled(3, "y")));
            assertEquals("x", only(anchors.observe(target, members)).to());

            cache.report("x", KIND, "", CarrierCache.Outcome.FAILED);
            var failover = anchors.growth(KEY, quota, Map.of(), new ArrayList<>());
            assertEquals("y", failover.candidate().id());
            assertEquals(List.of(), anchors.observe(target, members), "a choice moves nothing");
            anchors.started(failover.start(), java.util.Set.of(new MemberId(4)));
            assertEquals(List.of(), anchors.observe(target, members), "an earlier member of y does not confirm the start");
            members.add(settled(4, "y"));
            assertEquals(new QuotaAnchors.Change(KEY, "x", "y", AffinityCause.FAILOVER, CarrierCache.Suppression.COOLING),
                    only(anchors.observe(target, members)));

            clock.advance(Duration.ofMinutes(5));
            var back = anchors.maintain(KEY, quota, members, new ArrayList<>(), new java.util.HashSet<>());
            assertEquals("x", back.add().id());
            assertEquals(List.of(), anchors.observe(target, members), "a choice moves nothing");
            anchors.started(back.start(), java.util.Set.of(new MemberId(5)));
            // A later start on the anchor withdraws a move whose member never confirmed.
            var keep = anchors.growth(KEY, quota, Map.of(), new ArrayList<>());
            assertEquals("y", keep.candidate().id());
            anchors.started(keep.start(), java.util.Set.of(new MemberId(6)));
            members.add(settled(5, "x"));
            assertEquals(List.of(), anchors.observe(target, members));
            anchors.started(back.start(), java.util.Set.of(new MemberId(7)));
            members.add(settled(7, "x"));
            assertEquals(new QuotaAnchors.Change(KEY, "y", "x", AffinityCause.RETURN, null), only(anchors.observe(target, members)));
        }
    }

    private static CapacitySnapshot.Member settled(long id, String candidate) {
        var member = new Member(new MemberId(id), candidate, id);
        member.settled = true;
        return member.view();
    }

    private static QuotaAnchors.Change only(List<QuotaAnchors.Change> changes) {
        assertEquals(1, changes.size(), changes::toString);
        return changes.getFirst();
    }

    /** Every draw takes the full nominal wait. */
    private static final class FullDraw implements java.util.function.DoubleSupplier {
        @Override public double getAsDouble() { return 1; }
    }

    private static final class Member {
        final MemberId id;
        final String candidate;
        final long joinedAt;
        boolean settled, held;
        Directions covered = Directions.BOTH;

        Member(MemberId id, String candidate, long joinedAt) {
            this.id = id;
            this.candidate = candidate;
            this.joinedAt = joinedAt;
        }

        CapacitySnapshot.Member view() {
            var path = new CapacitySnapshot.Path(new PipeId(id.value()), held, null, Optional.empty(), Optional.empty(), List.of(), Optional.empty());
            return new CapacitySnapshot.Member(id, candidate, false, List.of(), Directions.BOTH, covered,
                    settled ? covered : Directions.NONE, true, false, joinedAt, false, List.of(path));
        }
    }

    /** One open attempt; it drains its member when it confirms. A host intent then re-derives the anchors. */
    private record Attempt(MemberId member, String candidate, MemberId drain, boolean hostIntent) {}

    private static final class Driver {
        private final Map<?, ?> scenario, setup;
        private final ManualClock clock = new ManualClock();
        private final ClockDomain domain = clock.domain();
        private CarrierCache cache;
        private SessionController controller;
        private QuotaAnchors anchors;
        private SessionTarget target;
        private final List<Member> members = new ArrayList<>();
        private final Map<String, Attempt> open = new LinkedHashMap<>();
        private final Map<String, Integer> confirms = new HashMap<>();
        private final java.util.Set<String> heldOpen = new java.util.HashSet<>();
        private final Map<String, Long> dialAfter = new HashMap<>();
        private final Map<String, Directions> topology = new HashMap<>();
        private final List<String> starts = new ArrayList<>(), drained = new ArrayList<>();
        private final List<QuotaAnchors.Change> events = new ArrayList<>();
        private final Map<String, Long> suppressions = new HashMap<>();
        /** The candidates whose members were asked for proof at the last barrier. */
        private final java.util.Set<String> proofs = new java.util.LinkedHashSet<>();
        private String lastWait, blockedReason, replacementCandidate;
        private Long nextWake;
        private int replacements, uncovered;
        private long nextMember = 1;
        private double ratio;
        private boolean managed;
        private CarrierCache.Outage outage;
        private static int domains;

        Driver(Map<?, ?> scenario) {
            this.scenario = scenario;
            setup = (Map<?, ?>) scenario.get("setup");
            ratio = number(setup.get("upgrade_ratio"));
            cache = newCache();
            controller();
            target(((Number) quota().get("count")).intValue(), candidateIds());
            var initial = (List<?>) setup.get("initial_members");
            if (initial != null) {
                for (var item : initial) {
                    var spec = (Map<?, ?>) item;
                    var member = new Member(new MemberId(nextMember++), (String) spec.get("candidate"), micros(spec.get("confirmed_at_us")));
                    member.settled = true;
                    members.add(member);
                }
            } else manage();
        }

        private Map<?, ?> quota() { return (Map<?, ?>) setup.get("quota"); }

        private List<String> candidateIds() {
            return ((List<?>) setup.get("candidates")).stream().map(c -> (String) ((Map<?, ?>) c).get("id")).toList();
        }

        private static double number(Object value) { return ((Number) value).doubleValue(); }

        private static long micros(Object value) { return ((Number) value).longValue() * 1000; }

        private CarrierCache newCache() {
            var backoff = new Backoff(Duration.ofNanos(micros(setup.get("backoff_min_us"))), Duration.ofNanos(micros(setup.get("backoff_max_us"))),
                    number(setup.get("jitter_down")), number(setup.get("jitter_up")));
            return new CarrierCache(CarrierCache.Config.DEFAULT
                    .withHealthReset(Duration.ofNanos(micros(setup.get("health_reset_us")))).withBackoff(backoff), domain, new FullDraw());
        }

        private void controller() {
            if (controller != null) controller.close();
            var layout = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
            CarrierOpener unused = r -> { throw new AssertionError("unexpected opener"); };
            var candidates = ((List<?>) setup.get("candidates")).stream().map(Map.class::cast).map(c ->
                    Candidate.builder((String) c.get("id"), KIND, unused).tier(((Number) c.get("tier")).longValue()).standby(Boolean.TRUE.equals(c.get("standby"))).canStart(false).layout(layout).build()).toList();
            var choice = "static".equals(setup.get("choice")) ? SessionController.Choice.STATIC : SessionController.Choice.D160;
            controller = new SessionController(SessionController.Options.builder("affinity-vectors-" + domains++, candidates).choice(choice).cache(cache).clockDomain(domain).upgradeRatio(ratio).build());
        }

        /** The binding's anchor owner reads the controller current at each call, as one binding reads its own. */
        private QuotaAnchors.Ports ports() {
            return new QuotaAnchors.Ports() {
                private QuotaAnchors.Ports live() {
                    return QuotaAnchors.ports(controller, Driver.this::capacity, c -> dialAfter.getOrDefault(c.id(), 0L), (c, d, now) -> 0L);
                }
                @Override public long now() { return live().now(); }
                @Override public Candidate candidate(String id) { return live().candidate(id); }
                @Override public List<Candidate> ranked(SessionTarget.Quota q, Map<String, Long> d) { return live().ranked(q, d); }
                @Override public Map<String, Long> degraded(SessionTarget.Quota q, long now) { return live().degraded(q, now); }
                @Override public int registration(String id) { return live().registration(id); }
                @Override public CarrierCache.Suppression unavailable(Candidate c, SessionTarget.Quota q, Map<String, Long> d) { return live().unavailable(c, q, d); }
                @Override public long retryDelay(Candidate c) { return live().retryDelay(c); }
                @Override public Long dialAfter(Candidate c, long now) { return live().dialAfter(c, now); }
                @Override public Long returnSince(Candidate c) { return live().returnSince(c); }
                @Override public boolean upgradeGate(Candidate c, Candidate a, long now) { return live().upgradeGate(c, a, now); }
            };
        }

        /** A new binding: its own anchor state and event stream. */
        private void manage() {
            events.clear();
            anchors = new QuotaAnchors(ports());
            anchors.retarget(target);
            managed = true;
        }

        private Optional<QuotaAffinity> affinity() {
            var spec = quota().get("affinity");
            if (spec == null) return Optional.empty();
            Object hold = setup.get("return_hold");
            Object holdMicros = setup.get("return_hold_us");
            if ("never".equals(hold) || (holdMicros != null && ((Number) holdMicros).longValue() < 0)) return Optional.of(QuotaAffinity.neverReturn());
            if (holdMicros != null) return Optional.of(QuotaAffinity.returnHold(Duration.ofNanos(micros(holdMicros))));
            // Unset (and the "unset" vector): the Java default.
            return Optional.of(QuotaAffinity.defaults());
        }

        private void target(int count, List<String> candidates) {
            var builder = SessionTarget.Quota.builder("q").count(count).candidates(candidates);
            affinity().ifPresent(builder::affinity);
            long revision = target == null ? 1 : target.revision() + 1;
            target = SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("g", List.of(builder.build()), SessionTarget.Rotation.NONE, 1))).build();
            if (anchors != null) anchors.retarget(target);
        }

        private SessionTarget.Quota q() { return target.groups().getFirst().quotas().getFirst(); }

        private CapacitySnapshot capacity() {
            return new CapacitySnapshot(0, 0, 0, 0, Directions.BOTH, Directions.BOTH, Directions.BOTH, views(), 64, 0, 0, 0, 0, 0, 0,
                    CapacityLimits.defaults(), topology);
        }

        private List<CapacitySnapshot.Member> views() { return members.stream().map(Member::view).toList(); }

        private static CarrierCache.Key key(String id) { return new CarrierCache.Key(id, KIND, ""); }

        void run() {
            try {
                for (var item : (List<?>) scenario.get("steps")) step((Map<?, ?>) item);
            } finally {
                controller.close();
            }
        }

        private void step(Map<?, ?> step) {
            var args = step.get("args") == null ? Map.of() : (Map<?, ?>) step.get("args");
            switch ((String) step.get("op")) {
                case "barrier" -> quiesce();
                case "advance" -> clock.advance(Duration.ofNanos(micros(step.get("at_us")) - clock.now()));
                case "carrier" -> carrier((String) step.get("target"), (String) step.get("action"), args);
                case "call" -> call((String) step.get("action"), args);
                case "expect" -> expect((Map<?, ?>) step.get("values"));
                default -> fail("unknown op " + step.get("op"));
            }
        }

        private void carrier(String id, String action, Map<?, ?> args) {
            switch (action) {
                case "handshakes" -> {
                    for (int i = 0; i < count(args.get("ok")); i++) cache.reportScore(key(id), CarrierCache.Outcome.USABLE);
                    for (int i = 0; i < count(args.get("fail")); i++) cache.reportScore(key(id), CarrierCache.Outcome.FAILED);
                }
                case "confirm" -> {
                    confirms.merge(id, 1, Integer::sum);
                    resolve();
                }
                case "settle" -> members.stream().filter(m -> m.candidate.equals(id)).forEach(m -> m.settled = true);
                case "fault" -> fault(id);
                case "fault_member" -> {
                    var member = members.get(count(args.get("member")));
                    members.remove(member);
                    fault(member.candidate);
                }
                case "close_members" -> members.removeIf(m -> m.candidate.equals(id));
                case "hold_attempt_open" -> heldOpen.add(id);
                case "release_attempt" -> heldOpen.remove(id);
                case "fail_attempt_neutral" -> open.remove(id);
                case "lose_direction" -> members.stream().filter(m -> m.candidate.equals(id)).forEach(m ->
                        m.covered = "send".equals(args.get("direction")) ? Directions.RECEIVE : Directions.SEND);
                default -> fail("unknown carrier action " + action);
            }
        }

        private static int count(Object value) { return value == null ? 0 : ((Number) value).intValue(); }

        private void fault(String id) {
            var journal = outage == null ? null : outage.forAttempt();
            cache.reportFault(id, KIND, "", CarrierCache.Outcome.FAILED, io.zmux.control.Ports.ACCESS.wallTime(domain, clock.now()), null, journal);
        }

        private void call(String action, Map<?, ?> args) {
            switch (action) {
                case "grow" -> target(count(args.get("count")), q().candidates());
                case "manage" -> manage();
                case "set_target" -> target(q().count(), ((List<?>) args.get("candidates")).stream().map(String.class::cast).toList());
                case "set_dial_after" -> dialAfter.put((String) args.get("candidate"), micros(args.get("at_us")));
                case "deny_authorization" -> topology.put((String) args.get("candidate"), Directions.NONE);
                case "hold_member" -> members.get(count(args.get("member"))).held = true;
                // The intent retires the member; growth refills its slot and the drain completes the intent.
                case "replace_intent" -> intent = members.get(count(args.get("member"))).id;
                // Measured when the gate is next evaluated: reliabilities decay, so a ratio taken earlier drifts.
                case "set_upgrade_ratio_from_measured" -> measuredRatio = args;
                case "begin_outage" -> {
                    outage = new CarrierCache.Outage(cache);
                    outage.observe(false);
                }
                case "end_outage_with_success" -> outage.connected();
                case "export_import_restart" -> {
                    byte[] exported = cache.export();
                    cache = newCache();
                    cache.importSnapshot(exported);
                    controller();
                    anchors = null;
                    managed = false;
                }
                default -> fail("unknown call " + action);
            }
        }

        /** Scripted confirmations finish open attempts that are not held open. */
        private boolean resolve() {
            boolean changed = false;
            for (var it = open.values().iterator(); it.hasNext();) {
                var attempt = it.next();
                if (heldOpen.contains(attempt.candidate()) || confirms.getOrDefault(attempt.candidate(), 0) == 0) continue;
                confirms.merge(attempt.candidate(), -1, Integer::sum);
                it.remove();
                cache.reportScore(key(attempt.candidate()), CarrierCache.Outcome.USABLE);
                members.add(new Member(attempt.member(), attempt.candidate(), clock.now()));
                if (attempt.drain() != null) {
                    members.stream().filter(m -> m.id.equals(attempt.drain())).findFirst().ifPresent(m -> {
                        members.remove(m);
                        drained.add(m.candidate);
                    });
                    if (members.isEmpty()) uncovered++;
                    if (attempt.hostIntent()) {
                        intent = null;
                        anchors.readopt();
                    }
                }
                changed = true;
            }
            return changed;
        }

        private Map<?, ?> measuredRatio;
        private MemberId intent;

        private void quiesce() {
            proofs.clear();
            if (measuredRatio != null) {
                long now = clock.now();
                double measured = cache.scoreAt(key((String) measuredRatio.get("candidate")), now).reliability()
                        / cache.scoreAt(key((String) measuredRatio.get("anchor")), now).reliability();
                ratio = measured * number(measuredRatio.get("factor"));
                measuredRatio = null;
                controller();
            }
            if (!managed) return;
            for (int round = 0; round < ROUNDS; round++) {
                boolean changed = resolve();
                var made = anchors.observe(target, views());
                made.forEach(change -> controller.countSwitch(change.cause()));
                events.addAll(made);
                changed |= !made.isEmpty();
                changed |= plan();
                if (!changed) return;
            }
            fail("reconciliation did not settle");
        }

        private void waiting(String reason, Long wake) {
            if (!reason.equals(lastWait) && !reason.equals("no_eligible_candidate")) suppressions.merge(reason, 1L, Long::sum);
            lastWait = reason;
            blockedReason = reason;
            nextWake = wake;
        }

        /**
         * One reconciliation round, true when it started an attempt. It follows the controller: one attempt at a
         * time, with the quota's further due starts charged as in-flight suppressions while it is open.
         */
        private boolean plan() {
            var quota = q();
            var live = members.stream().filter(m -> quota.candidates().contains(m.candidate) && !m.id.equals(intent)).toList();
            // Attempts run one at a time: the controller waits inside the open attempt and plans nothing else.
            if (!open.isEmpty()) return false;
            var unmatched = members.stream().filter(m -> !quota.candidates().contains(m.candidate) || m.id.equals(intent)).findFirst();
            boolean missing = members.stream().anyMatch(m -> m.covered != Directions.BOTH);
            if (live.size() < quota.count()) {
                String chosen;
                QuotaAnchors.Start start = null;
                Long wake = null;
                boolean host = false;
                if (QuotaAnchors.enabled(quota)) {
                    var growth = anchors.growth(KEY, quota, Map.of(), new ArrayList<>());
                    chosen = growth.candidate() == null ? null : growth.candidate().id();
                    start = growth.start();
                    wake = growth.retry();
                    host = growth.hostWait();
                } else {
                    chosen = controller.ranked(quota.candidates()).stream()
                            .filter(c -> controller.retryDelay(c) == 0).map(Candidate::id).findFirst().orElse(null);
                }
                if (chosen == null) {
                    waiting(host ? "dial_after" : "no_eligible_candidate", wake);
                    return false;
                }
                // The other due starts wait behind this attempt on the same key: one suppression each in the
                // attempt's opportunity; the model plans nothing while it is open, so a rescan adds none.
                int behind = quota.count() - live.size() - 1;
                if (behind > 0) suppressions.merge("in_flight", (long) behind, Long::sum);
                lastWait = null;
                blockedReason = behind > 0 ? "in_flight" : null;
                starts.add(chosen);
                open(chosen, start, unmatched.map(m -> m.id).orElse(null), unmatched.isPresent() && unmatched.get().id.equals(intent));
                return true;
            }
            if (missing || !open.isEmpty() || !QuotaAnchors.enabled(quota)) return false;
            var unsettled = new java.util.HashSet<MemberId>();
            var maintenance = anchors.maintain(KEY, quota, live.stream().map(Member::view).toList(), new ArrayList<>(), unsettled);
            live.stream().filter(m -> unsettled.contains(m.id)).forEach(m -> proofs.add(m.candidate));
            if (maintenance == null || maintenance.add() == null) {
                nextWake = maintenance == null ? null : maintenance.retry();
                return false;
            }
            replacements++;
            replacementCandidate = maintenance.add().id();
            open(replacementCandidate, maintenance.start(), maintenance.drain(), false);
            return true;
        }

        private void open(String candidate, QuotaAnchors.Start start, MemberId drain, boolean hostIntent) {
            var member = new MemberId(nextMember++);
            open.put(candidate, new Attempt(member, candidate, drain, hostIntent));
            if (start != null) anchors.started(start, java.util.Set.of(member));
        }

        private static String blocker(CarrierCache.Suppression reason) {
            return AffinityBlocker.of(reason).reason();
        }

        private static Map<String, Object> event(QuotaAnchors.Change change) {
            var result = new LinkedHashMap<String, Object>();
            result.put("name", "QuotaCarrierChanged");
            result.put("from", change.from());
            result.put("to", change.to());
            result.put("cause", change.cause().name().toLowerCase(java.util.Locale.ROOT));
            if (change.blocker() != null) result.put("blocker", blocker(change.blocker()));
            return result;
        }

        private SessionControl.AnchorView view() {
            return anchors.views(target).stream().findFirst().orElse(null);
        }

        private static Long nanosToMicros(Long nanos) { return nanos == null ? null : nanos / 1000; }

        private void expect(Map<?, ?> values) {
            for (var entry : values.entrySet()) {
                String name = (String) entry.getKey();
                Object want = entry.getValue();
                Object got = switch (name) {
                    case "starts" -> starts;
                    case "anchor" -> anchors == null ? null : anchors.anchor(KEY);
                    case "events" -> events.stream().map(Driver::event).toList();
                    case "affinity_switches" -> {
                        var counts = controller.affinitySwitches();
                        var result = new LinkedHashMap<String, Object>();
                        for (var cause : List.of(AffinityCause.FAILOVER, AffinityCause.RETURN, AffinityCause.REMOVED)) {
                            result.put(cause.name().toLowerCase(java.util.Locale.ROOT), counts.getOrDefault(cause, 0L));
                        }
                        yield result;
                    }
                    case "blocked_reason" -> blockedReason;
                    case "suppressions" -> suppressions;
                    case "next_wake_us" -> nanosToMicros(nextWake);
                    case "return_eligible_at_us" -> nanosToMicros(view().returnEligibleAt().orElse(null));
                    case "return_candidate" -> view().returnCandidate().orElse(null);
                    case "replacements_started" -> (long) replacements;
                    case "replacement_candidate" -> replacementCandidate;
                    case "drained_candidates" -> drained;
                    case "proof_requested" -> List.copyOf(proofs);
                    case "members_by_candidate" -> {
                        var result = new LinkedHashMap<String, Object>();
                        for (var m : members) result.merge(m.candidate, 1L, (a, b) -> (Long) a + (Long) b);
                        yield result;
                    }
                    case "uncovered_instants" -> (long) uncovered;
                    case "unfilled" -> (q().count() - members.stream().filter(m -> q().candidates().contains(m.candidate)).count());
                    case "rederivations" -> anchors.rederivations();
                    case "recovery_order" -> controller.ranked(candidateIds(), true, clock.now(), anchors.anchors()).stream()
                            .map(Candidate::id).toList();
                    case "export_has_affinity" -> new String(cache.export(), StandardCharsets.UTF_8).contains("affinity")
                            || new String(cache.export(), StandardCharsets.UTF_8).contains("anchor");
                    default -> fail("unknown expectation " + name);
                };
                assertEquals(normal(want), normal(got), scenario.get("id") + ": " + name);
            }
        }

        /** Numbers compare by value; maps compare without key order. */
        private static Object normal(Object value) {
            if (value instanceof Number number) return number.longValue();
            if (value instanceof List<?> list) return list.stream().map(Driver::normal).toList();
            if (value instanceof Map<?, ?> map) {
                var result = new java.util.TreeMap<String, Object>();
                map.forEach((k, v) -> result.put((String) k, normal(v)));
                return result;
            }
            return value;
        }
    }
}
