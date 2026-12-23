package io.zmux;

import io.zmux.control.Candidate;
import io.zmux.control.ControlTestAccess;
import io.zmux.control.ManageOptions;
import io.zmux.control.MemberClaim;
import io.zmux.control.SessionControl;
import io.zmux.control.SessionController;
import io.zmux.control.SessionTarget;

import io.zmux.testutil.Watchdog;
import static io.zmux.control.CacheHostSupport.GUARD;
import static io.zmux.control.CacheHostSupport.awaitPumped;
import static io.zmux.SessionTestSupport.*;
import static io.zmux.hosttest.HostContract.compare;
import static io.zmux.hosttest.HostContract.integer;
import static io.zmux.hosttest.HostContract.list;
import static io.zmux.hosttest.HostContract.object;
import static io.zmux.hosttest.HostContract.require;
import static io.zmux.hosttest.HostContract.string;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.core.PoolEvidenceProbe;
import io.zmux.internal.loop.SamplerProbe;
import io.zmux.internal.spi.CarrierProvider;
import io.zmux.hosttest.HostContract;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Pipe pool host contract: split-member replacement, stale decisions, direction schedulers and the directional quality view. */
public final class PipePoolHostContractTest {
    private static final List<AttachmentSpec> SPLIT = List.of(new AttachmentSpec(Directions.SEND, PipeOptions.defaults()),
            new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults()));

    private PipePoolHostContractTest() {}

    /** Also called by the interop peer. */
    public static void execute(Map<String, Object> test) throws Exception {
        String id = string(test.get("id"));
        switch (id) {
            case "split-member-replacement-waits-for-both-directions", "stale-policy-does-not-retire",
                 "directions-have-independent-scheduler-policy" -> session(id, test);
            case "peer-credit-limits-delivered-rate" -> creditLimited(test);
            case "staggered-member-reads-share-sampler-intervals" -> sharedLoss(test);
            case "same-generation-sample-keeps-quality-intent-valid" -> qualityIntent(test);
            case "measurement-validity-from-source-or-default" -> measurementValidity(test);
            default -> throw new IllegalArgumentException("Java has no host action adapter for pipe-pool/" + id);
        }
    }

    private static void session(String id, Map<String, Object> test) throws Exception {
        try (var loops = EventLoops.create(2)) {
            var setup = object(test.get("setup"));
            var clock = new ManualClock();
            var builder = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .multipath(MultipathConfig.builder()
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).resumeTimeout(Duration.ofMinutes(1)).build())
                    .scheduling(Scheduling.builder().noProbation().build());
            switch (id) {
                case "split-member-replacement-waits-for-both-directions" -> {
                    long free = integer(setup.get("free_attachment_slots"));
                    int members = list(setup.get("members")).stream().mapToInt(m -> list(object(m).get("pipes")).size()).sum();
                    var limits = CapacityLimits.defaults().withSteadyAttachments(Math.toIntExact(1 + members + free));
                    builder.runtime(builder.runtime().toBuilder().clockDomain(clock.domain()).build()).multipath(builder.multipath().toBuilder().steadyAttachments(limits.steadyAttachments()).joinHeadroom(limits.joinHeadroom()).localCarriers(limits.localCarriers()).pendingPeerJoins(limits.pendingPeerJoins())
                            .stabilityHold(ManualClock.micros(setup.get("settle_us"))).build());
                }
                default -> builder.multipath(builder.multipath().toBuilder()
                        .steadyAttachments(6).stabilityHold(Duration.ZERO).build());
            }
            try (var fixture = new Fixture(builder.build())) {
                switch (id) {
                    case "split-member-replacement-waits-for-both-directions" -> split(test, fixture, clock);
                    case "stale-policy-does-not-retire" -> stale(test, fixture);
                    default -> scheduler(test, fixture);
                }
            }
        }
    }

    private static CarrierOpener opener(ZmuxListener listener, CompletableFuture<Void> receiveConfirm) {
        return memoryOpener(listener, (attachment, carrier) -> {
            if (attachment.directions() != Directions.RECEIVE || receiveConfirm == null) return carrier;
            var lower = carrier.writer();
            var holder = new PipeWriter() {
                int writes;
                @Override public void write(OutboundBatch batch, Completion done) {
                    if (++writes == 2) receiveConfirm.whenComplete((value, failure) -> {
                        if (failure == null) lower.write(batch, done);
                        else done.failed(failure);
                    });
                    else lower.write(batch, done);
                }
                @Override public void close() { lower.close(); }
                @Override public void abort(Throwable cause) { lower.abort(cause); }
            };
            return carrier.withHalves(carrier.reader(), holder);
        });
    }

    private static void split(Map<String, Object> test, Fixture f, ManualClock clock) throws Exception {
        var setup = object(test.get("setup"));
        var oldName = string(object(list(setup.get("members")).getFirst()).get("id"));
        var old = add(f, new MemberSpec(oldName, SPLIT));
        long initial = f.client.membership().capacity().localAttachments();
        var gate = new CompletableFuture<Void>();
        var replacementName = string(list(setup.get("candidates")).getFirst());
        boolean drained = false;
        try (var change = change(f.client, new MemberSpec(replacementName, SPLIT), Set.of(old.member()))) {
            Attempt replacement = null;
            for (Object value : list(test.get("steps"))) {
                var step = object(value);
                switch (string(step.get("op"))) {
                    case "call" -> {
                        require("retire_pipes".equals(step.get("action")), "unknown replacement action");
                        replacement = change.startMember(0, opener(f.listener, gate));
                    }
                    case "carrier" -> {
                        require("confirm_and_prove".equals(step.get("action")), "unknown attachment action");
                        var direction = string(object(step.get("args")).get("direction"));
                        require(replacement != null, "replacement has not started");
                        if (direction.equals("receive")) {
                            gate.complete(null);
                            var result = replacement.completion().get();
                            require(result.disposition() == Attempt.Disposition.CONFIRMED, "replacement did not confirm");
                            prove(f.client, List.of(result.pipes().getLast()));
                        } else {
                            require(direction.equals("send"), "unknown replacement direction");
                            var pipes = replacement.replies().get();
                            awaitCapacity(f.client, c -> c.members().stream().anyMatch(m -> replacementName.equals(m.candidate())
                                    && m.covered().sends()));
                            prove(f.client, List.of(pipes.getFirst()));
                        }
                    }
                    case "advance" -> {
                        var target = ManualClock.micros(step.get("at_us"));
                        quiesce(f, clock);
                        clock.advanceInSteps(target.minusNanos(clock.now()), () -> quiesce(f, clock));
                    }
                    case "barrier" -> {
                        require("quiesce".equals(step.get("action")), "unknown replacement barrier");
                        quiesce(f, clock);
                    }
                    case "expect" -> {
                        var result = change.commit();
                        drained |= result.status() == CapacityChange.Status.COMMITTED && result.draining().contains(old.member());
                        var capacity = result.capacity();
                        var values = object(step.get("values"));
                        if (Long.valueOf(1).equals(values.get("old_drains"))) {
                            require(drained, "replacement did not drain old member: " + result.status() + " " + capacity.members());
                        }
                        compare(values, Map.of("old_drains", drained ? 1L : 0L,
                                "blocked_reason", switch (result.status()) {
                                    case WAITING_CONFIRMATION, WAITING_STABILITY -> "settle_pending";
                                    default -> result.status().name().toLowerCase(Locale.ROOT);
                                }, "attachment_slots_used_for_batch", capacity.localAttachments() + (long) capacity.reserved() - initial,
                                "draining_members", drained ? List.of(oldName) : List.of(), "covered", directions(capacity.covered())));
                    }
                    default -> throw new IllegalArgumentException("unknown replacement step");
                }
            }
        } finally { gate.complete(null); }
    }

    private static void stale(Map<String, Object> test, Fixture f) throws Exception {
        var setup = object(test.get("setup"));
        var oldName = string(object(list(setup.get("members")).getFirst()).get("id"));
        var old = add(f, new MemberSpec(oldName, List.of(SPLIT.getFirst())));
        var bootstrap = f.client.pipes().stream().filter(p -> p.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow();
        bootstrap.abort();
        awaitCapacity(f.client, view -> view.covered() == Directions.SEND);
        long initial = integer(setup.get("generation"));
        var candidate = Candidate.builder(oldName, CarrierKind.STREAMING, request -> { throw new AssertionError("old member supplies the target"); }).canStart(false).layout(List.of(SPLIT.getFirst())).build();
        var options = SessionController.Options.builder(UUID.randomUUID().toString(), List.of(candidate)).build();
        try (var controller = new SessionController(options); var control = controller.manage(f.client, target(initial, 1, oldName), ManageOptions.DEFAULT)) {
            long revision = initial;
            for (Object value : list(test.get("steps"))) {
                var step = object(value);
                switch (string(step.get("op"))) {
                    case "call" -> {
                        if ("update_target".equals(step.get("action"))) {
                            var args = object(step.get("args"));
                            revision = integer(args.get("generation"));
                            control.setTarget(target(revision, Math.toIntExact(integer(args.get("count"))), oldName));
                        } else require("request_decision".equals(step.get("action")), "unknown target action");
                    }
                    case "carrier" -> {
                        require("return_decision".equals(step.get("action")), "unknown stale decision");
                        var args = object(step.get("args"));
                        var obsolete = target(integer(args.get("generation")), Math.toIntExact(integer(args.get("count"))), oldName);
                        try {
                            control.setTarget(obsolete);
                            throw new AssertionError("obsolete target was installed");
                        } catch (IllegalArgumentException expected) {
                            require(expected.getMessage().startsWith("stale"), "unexpected target error");
                        }
                    }
                    case "barrier" -> require("quiesce".equals(step.get("action")), "unknown target barrier");
                    case "expect" -> {
                        var view = control.snapshot();
                        while (view.targetRevision() != revision) view = ControlTestAccess.changed(control, view).get();
                        boolean kept = view.capacity().members().stream().anyMatch(m -> m.id().equals(old.member()) && !m.draining());
                        compare(object(step.get("values")), Map.of("generation", view.targetRevision(),
                                "old_drains", kept ? 0L : 1L, "draining_members", kept ? List.of() : List.of(oldName),
                                "covered", directions(view.capacity().covered())));
                    }
                    default -> throw new IllegalArgumentException("unknown target step");
                }
            }
        }
    }

    private static SessionTarget target(long revision, int count, String candidate) {
        return SessionTarget.builder(revision).groups(List.of(new SessionTarget.Group("routes",
                List.of(SessionTarget.Quota.builder("send").count(count).directions(Directions.SEND).candidates(List.of(candidate)).build()),
                SessionTarget.Rotation.NONE, 1))).build();
    }

    private static void scheduler(Map<String, Object> test, Fixture f) throws Exception {
        var setup = object(test.get("setup"));
        require("allow".equals(setup.get("peer_policy_requests")), "fixture needs both endpoints' scheduling consent");
        var p = f.client.pipes().getFirst();
        var alternate = add(f, new MemberSpec("q", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()))));
        var q = f.client.pipes().stream().filter(pipe -> alternate.pipes().contains(pipe.id())).findFirst().orElseThrow();
        var paths = List.of(p, q);
        for (int i = 0; i < paths.size(); i++) {
            var cfg = object(list(setup.get("paths")).get(i));
            paths.get(i).update(PipeUpdate.builder().sendPriority(integer(cfg.get("tier"))).weight(integer(cfg.get("weight")))
                    .sendStandby(Boolean.TRUE.equals(cfg.get("standby"))).build());
        }
        long before = 0;
        byte[] actual = null;
        for (Object value : list(test.get("steps"))) {
            var step = object(value);
            switch (string(step.get("op"))) {
                case "call" -> {
                    var args = object(step.get("args"));
                    if ("set_scheduler".equals(step.get("action"))) {
                        var policy = Scheduler.Builtin.valueOf(string(args.get("policy")).toUpperCase(Locale.ROOT));
                        switch (string(args.get("direction"))) {
                            case "send" -> f.client.tuning().setScheduler(Direction.OUTBOUND, policy);
                            case "receive" -> f.server.tuning().setScheduler(Direction.OUTBOUND, policy);
                            default -> throw new IllegalArgumentException("unknown scheduler direction");
                        }
                    } else {
                        require("write".equals(step.get("action")), "unknown scheduler write");
                        byte[] bytes = HexFormat.of().parseHex(string(args.get("hex")));
                        before = p.stats().orElseThrow().bytesSent();
                        var out = f.client.openBi(Preamble.EMPTY);
                        try (out) {
                            out.write(bytes, 0, bytes.length);
                            try (var in = f.server.acceptBi(Duration.ofSeconds(5))) {
                                require(in != null, "peer did not accept the stream");
                                actual = in.inputStream().readNBytes(bytes.length);
                            }
                        }
                    }
                }
                case "barrier" -> require("quiesce".equals(step.get("action")), "unknown scheduling barrier");
                case "expect" -> {
                    var values = object(step.get("values"));
                    if ("session".equals(step.get("target"))) {
                        compare(values, Map.of("send_scheduler", name(f.client.tuning().scheduler(Direction.OUTBOUND)),
                                "requested_receive_scheduler", name(f.server.tuning().scheduler(Direction.OUTBOUND))));
                    } else {
                        require(actual != null, "no stream payload");
                        boolean onPrimary = "p".equals(step.get("target"));
                        require(p.stats().orElseThrow().bytesSent() > before && !q.stats().orElseThrow().eligible(),
                                "the active tier must take traffic even at zero weight");
                        compare(values, Map.of("new_stream_payload_hex", onPrimary ? HexFormat.of().formatHex(actual) : ""));
                    }
                }
                default -> throw new IllegalArgumentException("unknown scheduler step");
            }
        }
    }

    private static void prove(ZmuxSession session, List<PipeId> ids) throws Exception {
        session.run(op -> {
            for (var id : ids) session.core.observeStability(id.value());
            return null;
        });
        long deadline = Watchdog.deadline();
        while (true) {
            var before = session.membership().capacity();
            boolean proven = (Boolean) session.run(op -> ids.stream().allMatch(id -> {
                var health = session.core.pipeHealth(id.value());
                return health != null && proved(health.send()) && proved(health.receive());
            }));
            if (proven) return;
            session.membership().capacityChanged(before.observed())
                    .get(Watchdog.remaining(deadline, "the stability proof of " + ids, () -> before), TimeUnit.NANOSECONDS);
        }
    }

    private static boolean proved(DirectionHealth health) {
        return health.state() == DirectionHealth.State.ABSENT || health.state() == DirectionHealth.State.USABLE;
    }

    private static final long FALLBACK_VALIDITY_US = 60_000_000;

    private static void creditLimited(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require(setup.get("local_rate_limit") == null && Boolean.FALSE.equals(setup.get("scheduler_share_limited")),
                "the fixture grants the sender no limiter other than the peer's credit");
        var path = new PoolEvidenceProbe.CreditLimited(integer(setup.get("peer_credit_bytes")));
        path.write(integer(setup.get("pending_bytes")));
        for (Object value : list(test.get("steps"))) {
            var step = object(value);
            switch (string(step.get("op"))) {
                case "advance" -> path.advanceTo(HostContract.nanos(step.get("at_us")));
                case "carrier" -> {
                    require("ack_interval".equals(step.get("action")), "unknown member action");
                    var args = object(step.get("args"));
                    require(path.scriptTime() == HostContract.nanos(args.get("end_us")),
                            "the window is scripted at the end of its interval");
                    path.script(HostContract.nanos(args.get("start_us")), HostContract.nanos(args.get("end_us")),
                            integer(args.get("delivered_bytes")));
                    var delivered = path.delivery()
                            .orElseThrow(() -> new AssertionError("the scripted window published no delivery"));
                    require(delivered.start() == HostContract.nanos(args.get("start_us"))
                            && delivered.end() == HostContract.nanos(args.get("end_us"))
                            && delivered.bytes() == integer(args.get("delivered_bytes")),
                            "the published window is not the scripted interval: " + delivered);
                }
                case "barrier" -> require("quiesce".equals(step.get("action")), "unknown barrier");
                case "expect" -> {
                    var observed = new HashMap<String, Object>();
                    if ("cache".equals(step.get("target"))) {
                        observed.put("rate_observations", path.rateObservations());
                    } else {
                        var delivered = path.delivery().orElseThrow();
                        boolean backlogged = delivered.load().equals("BACKLOGGED");
                        observed.put("delivered_bytes_per_s", delivered.bytesPerSecond());
                        observed.put("load", backlogged ? "backlogged" : "limited_or_unknown");
                        observed.put("limiter", switch (delivered.load()) {
                            case "CREDIT_LIMITED" -> "peer_credit";
                            case "LOCALLY_LIMITED" -> "local_limit";
                            case "APPLICATION_LIMITED" -> "application";
                            default -> null;
                        });
                        observed.put("capacity_bytes_per_s", backlogged ? delivered.bytesPerSecond() : null);
                    }
                    compare(object(step.get("values")), observed);
                }
                default -> throw new IllegalArgumentException("unknown step " + step);
            }
        }
    }

    private static ZmuxConfig.Builder qualityConfig(EventLoops loops, ManualClock clock, int attachments, Duration settle) {
        return ZmuxConfig.builder()
                .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                .multipath(MultipathConfig.builder().steadyAttachments(attachments)
                        .stabilityHold(settle).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                                .scheduling(Scheduling.builder().noProbation()
                                        .liveness(Liveness.builder().noKeepAlivePeriod().noProbeInterval().noDeadTimeout().noStandbyProbe()
                        .suspectFloor(Duration.ofHours(1)).build()).build()).timeouts(Timeouts.builder().noMaxIdleTimeout().build());
    }

    private static boolean awaitingAck(ZmuxSession session) throws Exception {
        return (Boolean) session.run(op -> PoolEvidenceProbe.awaitingAck(session.core, PipeId.BOOTSTRAP.value()));
    }

    @Test void settlesWithAnAckOnlyTail() throws Exception {
        var clock = ManualClock.host();
        try (var loops = EventLoops.create(2);
             var fixture = new Fixture(qualityConfig(loops, clock, 2, Duration.ZERO).build())) {
            settle(clock, fixture);
            var client = fixture.client;
            var pipe = client.pipes().getFirst();
            long before = pipe.stats().orElseThrow().bytesSent();
            client.run(op -> {
                PoolEvidenceProbe.requestAckSnapshot(client.core, pipe.id().value());
                return null;
            });
            await(client, () -> pipe.stats().orElseThrow().bytesSent() > before);
            require(pipe.stats().orElseThrow().bytesInFlight().orElseThrow() > 0 && !awaitingAck(client),
                    "the ACK-only flight remains outstanding without requiring a reply");
            settle(clock, fixture);
        }
    }

    /**
     * Lets the establishment's delayed acknowledgements go out and returns the clock reading that the script calls
     * time zero: no record of the initiator's setup is still unacknowledged when the script starts its own time, and
     * the peers have been idle for longer than the acknowledgement delay, so that the first record of the script is
     * acknowledged at once instead of waiting for a delay deadline that no advance would ever fire.
     */
    private static long settle(ManualClock clock, Fixture fixture) throws Exception {
        long second = TimeUnit.SECONDS.toNanos(1);
        clock.advance(clock.now() + second);
        long hang = Watchdog.deadline();
        while (true) {
            Watchdog.remaining(hang, "the establishment's ack-eliciting records to be acknowledged", () -> clock);
            clock.apply(fixture.client);
            clock.apply(fixture.server);
            // ACK-only bytes can remain in flight indefinitely. Only ack-eliciting bytes keep the wait open.
            boolean moved = clock.advanceWithin(ManualClock.ACK_DELAY_NANOS);
            if (!moved && !awaitingAck(fixture.client) && !awaitingAck(fixture.server)) break;
        }
        clock.advance(clock.now() + second);
        return clock.now();
    }

    private static CapacitySnapshot.Member member(CapacitySnapshot view, MemberId id) {
        return view.members().stream().filter(member -> member.id().equals(id)).findFirst().orElseThrow();
    }

    /**
     * The validity a script gives the first sample of an action, or the contract's fallback maximum age. Java takes
     * the lifetime of protocol RTT evidence from the session configuration, one value per kind of sample.
     */
    private static Duration validity(Map<String, Object> test, String action) {
        long at = 0;
        for (Object value : list(test.get("steps"))) {
            var step = object(value);
            if ("advance".equals(step.get("op"))) at = integer(step.get("at_us"));
            else if (action.equals(step.get("action"))) {
                var args = object(step.get("args"));
                return args.containsKey("valid_until_us")
                        ? Duration.ofNanos(HostContract.nanos(integer(args.get("valid_until_us")) - at))
                        : Duration.ofNanos(HostContract.nanos(FALLBACK_VALIDITY_US));
            }
        }
        return Duration.ofNanos(HostContract.nanos(FALLBACK_VALIDITY_US));
    }

    private static ZmuxConfig.Builder withValidity(ZmuxConfig.Builder builder, Map<String, Object> test) {
        return builder.scheduling(builder.scheduling().toBuilder().rttEvidenceValidity(validity(test, "sample_protocol_rtt")).minRttEvidenceValidity(validity(test, "publish_baseline_rtt")).build());
    }

    private static void publishRtt(ManualClock clock, ZmuxSession session, Map<String, Object> step) throws Exception {
        long rtt = HostContract.nanos(object(step.get("args")).get("rtt_us"));
        boolean baseline = "publish_baseline_rtt".equals(step.get("action"));
        clock.apply(session);
        session.run(op -> {
            if (baseline) PoolEvidenceProbe.minimumRtt(session.core, PipeId.BOOTSTRAP.value(), rtt, session.core.now());
            else PoolEvidenceProbe.protocolRtt(session.core, PipeId.BOOTSTRAP.value(), rtt, session.core.now());
            return null;
        });
    }

    private static void measurementValidity(Map<String, Object> test) throws Exception {
        require("send".equals(object(test.get("setup")).get("direction")), "the bootstrap member's send direction is measured");
        var clock = ManualClock.host();
        try (var loops = EventLoops.create(2);
             var fixture = new Fixture(withValidity(qualityConfig(loops, clock, 2, Duration.ZERO), test).build())) {
            var session = fixture.client;
            var id = session.membership().capacity().members().getFirst().id();
            long base = settle(clock, fixture);
            for (Object value : list(test.get("steps"))) {
                var step = object(value);
                switch (string(step.get("op"))) {
                    case "carrier" -> {
                        require("m".equals(step.get("target")), "unknown member");
                        publishRtt(clock, session, step);
                    }
                    case "advance" -> clock.advance(base + HostContract.nanos(step.get("at_us")));
                    case "barrier" -> {
                        require("quiesce".equals(step.get("action")), "unknown barrier");
                        clock.apply(session);
                    }
                    case "expect" -> {
                        var quality = member(session.membership().capacity(), id).paths().getFirst().outbound().orElseThrow();
                                                var observed = new HashMap<String, Object>();
                        observed.put("rtt_us", quality.currentRtt().map(rtt -> rtt.rtt().toNanos() / 1000).orElse(null));
                        observed.put("baseline_rtt_us", quality.baselineRtt().map(rtt -> rtt.rtt().toNanos() / 1000).orElse(null));
                        compare(object(step.get("values")), observed);
                    }
                    default -> throw new IllegalArgumentException("unknown step " + step);
                }
            }
        }
    }

    private static void qualityIntent(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require("send".equals(setup.get("direction")), "the replaced direction is send");
        String oldName = string(setup.get("member")), newName = string(setup.get("candidate"));
        boolean holdDrain = Boolean.TRUE.equals(setup.get("hold_before_drain"));
        var clock = ManualClock.host();
        var starts = new AtomicLong();
        var entered = new CompletableFuture<Void>();
        var gate = new CompletableFuture<Void>();
        var duplex = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        pair[0] = pair[0].withCarrier(CarrierKind.STREAMING).withVariant("");
        int attachments = 1 + Math.toIntExact(integer(setup.get("free_attachment_slots")));
        try (var loops = EventLoops.create(2);
             var fixture = new Fixture(withValidity(qualityConfig(loops, clock, attachments, ManualClock.micros(setup.get("settle_us"))), test).build(), pair)) {
            var session = fixture.client;
            var old = session.membership().capacity().members().getFirst().id();
            long base = settle(clock, fixture);
            CarrierOpener unused = request -> { throw new AssertionError("the bootstrap member is attributed, not opened"); };
            var joiner = memoryOpener(fixture.listener, (attachment, carrier) -> carrier);
            CarrierOpener gated = request -> {
                starts.incrementAndGet();
                entered.complete(null);
                gate.join();
                return joiner.open(request);
            };
            var candidates = List.of(
                    Candidate.builder(oldName, CarrierKind.STREAMING, unused).canStart(false).layout(duplex).build(),
                    Candidate.builder(newName, CarrierKind.STREAMING, gated).canStart(false).layout(duplex).build());
            var limits = SessionController.Limits.DEFAULT;
            if (holdDrain) limits = new SessionController.Limits(0, 0, duplex.size(), limits.attemptTimeout());
            var options = SessionController.Options.builder(UUID.randomUUID().toString(), candidates).limits(limits).clockDomain(clock.domain()).build();
            try (var controller = new SessionController(options)) {
                var primary = SessionTarget.Quota.builder("primary").count(1).directions(Directions.SEND).candidates(List.of(oldName, newName)).build();
                var target = SessionTarget.builder(1).groups(List.of(new SessionTarget.Group("paths", List.of(primary), SessionTarget.Rotation.NONE, 1))).build();
                try (var control = controller.manage(session, target, ManageOptions.builder().claim(new MemberClaim(oldName, List.of(PipeId.BOOTSTRAP))).build())) {
                    var blocker = new ControlTestAccess.Blocker(controller);
                    var references = new LinkedHashMap<String, CapacitySnapshot.QualitySample>();
                    long watermark = 0;
                    boolean intent = false, released = false;
                    long stale = 0;
                    for (Object value : list(test.get("steps"))) {
                        var step = object(value);
                        var args = object(step.getOrDefault("args", Map.of()));
                        switch (string(step.get("op"))) {
                            case "advance" -> clock.advance(base + HostContract.nanos(step.get("at_us")));
                            case "call" -> {
                                require("request_decision".equals(step.get("action")), "unknown policy call");
                                // The policy keeps the observations it read; its view's watermark orders later samples.
                                watermark = session.membership().capacity().observed();
                            }
                            case "carrier" -> {
                                switch (string(step.get("action"))) {
                                    case "sample_protocol_rtt" -> {
                                        require(oldName.equals(step.get("target")), "unknown member");
                                        publishRtt(clock, session, step);
                                        var view = session.membership().capacity();
                                        var sample = current(member(view, old));
                                        // Fresh evidence is a new identity within the generation, visible at once on reread.
                                        if (!references.isEmpty()) {
                                            require(view.observed() > watermark, "a new sample must advance the view watermark");
                                            require(references.values().stream().noneMatch(earlier -> earlier.identity() == sample.identity()),
                                                    "a new sample has its own identity");
                                        }
                                        references.put(string(args.get("observation")), sample);
                                    }
                                    case "return_replace_intent" -> {
                                        require(oldName.equals(args.get("member")) && newName.equals(args.get("candidate")), "unknown intent members");
                                        var view = session.membership().capacity();
                                        var path = member(view, old).paths().getFirst();
                                        var evidence = new ArrayList<SessionTarget.QualityInput>();
                                        for (Object name : list(args.get("observations"))) {
                                            var sample = references.get(string(name));
                                            evidence.add(new SessionTarget.QualityInput(control.snapshot().generation(), control.snapshot().targetRevision(),
                                                    old, path.pipe(), Direction.OUTBOUND, path.health().send().evidenceGeneration(),
                                                    sample.field(), sample.identity(), sample.sampledAt(), sample.validUntil(),
                                                    sample.connection(), sample.counterGeneration()));
                                        }
                                        var moved = SessionTarget.Quota.builder("primary").count(1).directions(Directions.SEND).candidates(List.of(newName)).build();
                                        control.setTarget(SessionTarget.builder(target.revision() + 1).groups(List.of(new SessionTarget.Group("paths", List.of(moved), SessionTarget.Rotation.NONE, 1))).replace(List.of(new SessionTarget.Replacement("quality", Set.of(old), 0, evidence))).build());
                                        intent = true;
                                    }
                                    case "confirm_and_prove" -> {
                                        require(newName.equals(step.get("target")), "unknown candidate");
                                        if (holdDrain) {
                                            var blocked = blocker.blocked(duplex.size());
                                            require(blocked == SessionControl.Blocking.BLOCKED_CLEANUP,
                                                    "the controller's cleanup budget is held for the drain: " + blocked);
                                        }
                                        gate.complete(null);
                                    }
                                    case "release_drain_commit" -> {
                                        blocker.withdraw();
                                        released = true;
                                    }
                                    default -> throw new IllegalArgumentException("unknown carrier action " + step);
                                }
                            }
                            case "barrier" -> {
                                require("quiesce".equals(step.get("action")), "unknown barrier");
                                clock.apply(session);
                                // A deadline the owner armed after the script's last advance fires on a move to the same time:
                                // every wait of this barrier pumps it, the opener's entry included.
                                Runnable pump = () -> {
                                    clock.advance(clock.now());
                                    try { clock.apply(session); }
                                    catch (java.io.IOException closed) { throw new java.io.UncheckedIOException(closed); }
                                };
                                if (intent) {
                                    long guard = System.nanoTime() + GUARD.toNanos();
                                    while (!entered.isDone()) {
                                        pump.run();
                                        try { entered.get(5, TimeUnit.MILLISECONDS); }
                                        catch (java.util.concurrent.TimeoutException pending) {
                                            require(System.nanoTime() < guard, "the controller did not start the replacement's opener");
                                        }
                                    }
                                }
                                if (intent && gate.isDone()) {
                                    awaitCapacity(session, view -> view.members().stream().anyMatch(m -> newName.equals(m.candidate())
                                            && m.complete() && m.stable() == m.expected()), pump);
                                    if (holdDrain && !released) {
                                        observe(control, snapshot -> snapshot.blocked() == SessionControl.Blocking.BLOCKED_CLEANUP, pump);
                                    } else {
                                        observe(control, snapshot -> snapshot.capacity().members().stream()
                                                .noneMatch(m -> m.id().equals(old) && !m.draining()), pump);
                                    }
                                }
                            }
                            case "expect" -> {
                                var snapshot = control.snapshot();
                                if (snapshot.blocked() == SessionControl.Blocking.STALE_DECISION) stale++;
                                boolean drains = snapshot.capacity().members().stream().noneMatch(m -> m.id().equals(old) && !m.draining());
                                var observed = new HashMap<String, Object>();
                                observed.put("planned_replacements", starts.get());
                                observed.put("old_drains", drains ? 1L : 0L);
                                observed.put("stale_decisions", stale);
                                compare(object(step.get("values")), observed);
                            }
                            default -> throw new IllegalArgumentException("unknown step " + step);
                        }
                    }
                }
            } finally {
                gate.complete(null);
            }
        }
    }

    private static CapacitySnapshot.QualitySample current(CapacitySnapshot.Member member) {
        return member.paths().getFirst().samples().stream()
                .filter(sample -> sample.field() == SessionTarget.QualityInput.Field.CURRENT_RTT).findFirst().orElseThrow();
    }

    /** A carrier connection's native counters, published when the script says so through the sampler's query. */
    private static final class CounterSource {
        final Object identity = new Object();
        final AtomicReference<CarrierProvider.SampleCompletion> pending = new AtomicReference<>();
        final CarrierProvider.Query query = new CarrierProvider.Query(CarrierSource.NETTY_QUIC, pending::set);
    }

    /** The sending half of a pipe on the shared connection: the writer itself is the carrier provider. */
    private record Provider(PipeWriter lower, CounterSource source) implements PipeWriter, CarrierProvider {
        @Override public void write(OutboundBatch batch, Completion done) { lower.write(batch, done); }
        @Override public void close() { lower.close(); }
        @Override public void abort(Throwable cause) { lower.abort(cause); }
        @Override public Object carrierIdentity() { return source.identity; }
        @Override public Query carrierQuery(Object identity) { return source.query; }
    }

    private static PipeIo onConnection(PipeIo carrier, CounterSource source) {
        return carrier.withHalves(carrier.reader(), new Provider(carrier.writer(), source));
    }

    private record Interval(CarrierId carrier, long generation, long start, long end) {}

    private static void sharedLoss(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require("c".equals(setup.get("carrier_id")) && "native".equals(setup.get("source")) && "packets".equals(setup.get("unit")),
                "the counters are native packet pairs of one carrier");
        var clock = ManualClock.host();
        var source = new CounterSource();
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        pair[0] = onConnection(pair[0], source);
        try (var probe = new SamplerProbe(clock::now); var loops = EventLoops.create(2);
             var fixture = new Fixture(qualityConfig(loops, clock, 3, Duration.ZERO).build(), pair)) {
            var session = fixture.client;
            settle(clock, fixture);
            var spec = new MemberSpec("n", List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())));
            MemberId second;
            try (var change = change(session, spec, Set.of())) {
                var result = awaitPumped(clock, change.startMember(0, memoryOpener(fixture.listener, (attachment, carrier) -> onConnection(carrier, source)))
                        .completion());
                require(result.disposition() == Attempt.Disposition.CONFIRMED, "the second member did not confirm");
                require(change.commit().status() == CapacityChange.Status.COMMITTED, "the second member was not committed");
                second = result.member();
            }
            // The join may have moved the clock to an acknowledgement deadline: the script's time starts after it.
            long base = clock.now();
            var members = Map.of("m", session.membership().capacity().members().getFirst().id(), "n", second);
            var views = new HashMap<String, CarrierLoss>();
            var totals = new LinkedHashMap<Interval, CarrierLoss>();
            for (Object value : list(test.get("steps"))) {
                var step = object(value);
                switch (string(step.get("op"))) {
                    case "advance" -> clock.advance(base + HostContract.nanos(step.get("at_us")));
                    case "carrier" -> {
                        require("publish_counters".equals(step.get("action")) && "c".equals(step.get("target")), "unknown carrier action");
                        var args = object(step.get("args"));
                        clock.apply(session);
                        // One owner read of the pipe asks the sampler for the pair; the script answers the query.
                        session.pipes().getFirst().stats();
                        probe.pump();
                        var completion = source.pending.getAndSet(null);
                        require(completion != null, "the sampler did not query the connection");
                        completion.accept(clock.now(), new QuicCounters(integer(args.get("sent")), integer(args.get("lost"))));
                    }
                    case "barrier" -> {
                        require("quiesce".equals(step.get("action")), "unknown barrier");
                        clock.apply(session);
                    }
                    case "call" -> {
                        require("read_view".equals(step.get("action")), "unknown member call");
                        clock.apply(session);
                        var path = member(session.membership().capacity(), members.get(string(step.get("target")))).paths().getFirst();
                        var loss = path.outboundLoss().orElseThrow(() -> new AssertionError("missing physical loss interval")).interval();
                        views.put(string(step.get("target")), loss);
                        var key = new Interval(loss.carrierId(), loss.generation(), loss.start(), loss.end());
                        totals.putIfAbsent(key, loss);
                    }
                    case "expect" -> {
                        var observed = new HashMap<String, Object>();
                        if ("policy".equals(step.get("target"))) {
                            long lost = 0, sent = 0;
                            var carriers = new LinkedHashSet<CarrierId>();
                            for (var loss : totals.values()) {
                                carriers.add(loss.carrierId());
                                lost += loss.lost();
                                sent += loss.sent();
                            }
                            require(carriers.size() == 1, "the members' intervals name one carrier: " + carriers);
                            observed.put("carrier_id", "c");
                            observed.put("distinct_intervals", (long) totals.size());
                            observed.put("total_loss_pair", List.of(lost, sent));
                        } else {
                            var loss = views.get(string(step.get("target")));
                            observed.put("loss_interval_us", List.of((loss.start() - base) / 1000, (loss.end() - base) / 1000));
                            observed.put("loss_pair", List.of(loss.lost(), loss.sent()));
                        }
                        compare(object(step.get("values")), observed);
                    }
                    default -> throw new IllegalArgumentException("unknown step " + step);
                }
            }
        }
    }

    private static String name(Scheduler scheduler) {
        return ((Scheduler.Builtin) scheduler).name().toLowerCase(Locale.ROOT);
    }

    static List<String> directions(Directions directions) {
        return switch (directions) {
            case BOTH -> List.of("send", "receive");
            case SEND -> List.of("send");
            case RECEIVE -> List.of("receive");
            case NONE -> List.of();
        };
    }
}
