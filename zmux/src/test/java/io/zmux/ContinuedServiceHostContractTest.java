package io.zmux;

import io.zmux.control.Candidate;
import io.zmux.control.CarrierCache;
import io.zmux.control.SessionControl;
import io.zmux.control.SessionController;
import io.zmux.control.SessionTarget;

import static io.zmux.control.CacheHostSupport.GUARD;
import static io.zmux.SessionTestSupport.configBuilder;
import static io.zmux.hosttest.HostContract.compare;
import static io.zmux.hosttest.HostContract.integer;
import static io.zmux.hosttest.HostContract.list;
import static io.zmux.hosttest.HostContract.nanos;
import static io.zmux.hosttest.HostContract.object;
import static io.zmux.hosttest.HostContract.require;
import static io.zmux.hosttest.HostContract.string;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.internal.core.PoolEvidenceProbe;
import io.zmux.hosttest.HostContract;
import io.zmux.hosttest.Json;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The pipe-health contract case of a sustained delivery-rate decline with continued service: scripted ACK intervals
 * reach a managed session's attachment, and neither its health, the carrier cache nor the controller may react to the
 * decline alone.
 */
public final class ContinuedServiceHostContractTest {
    private ContinuedServiceHostContractTest() {}

    private static final CarrierKind KIND = CarrierKind.QUIC;
    private static final String KEY = "repair";

    /** Runs the case; the pipe-health driver routes it here. */
    public static void execute(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require("send".equals(setup.get("direction")) && Boolean.TRUE.equals(setup.get("continuous_service_proof")),
                "unsupported continued-service setup");
        var clock = ManualClock.host();
        long origin = clock.now();
        var cache = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain());
        try (var loops = EventLoops.create(2)) {
            var config = configBuilder(loops, 4)
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                    .multipath(SessionTestSupport.paths(4).resumeTimeout(Duration.ofMinutes(2)).build())
                    .scheduling(Scheduling.builder()
                            .liveness(Liveness.builder().noKeepAlivePeriod().noProbeInterval().noDeadTimeout().noStandbyProbe().build()).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(config))) {
                var candidate = Candidate.builder(KEY, KIND, request -> {
                    var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(pair[1], JoinHint.inBand(null));
                    return new CarrierOpener.Opened(List.of(pair[0]));
                }).layout(List.of()).build();
                var options = SessionController.Options.builder("service-" + UUID.randomUUID(), List.of(candidate))
                        .choice(SessionController.Choice.D160).cache(cache).clockDomain(clock.domain()).build();
                try (var controller = new SessionController(options)) {
                    var opened = controller.open(config, SessionTarget.builder(0).build());
                    var session = opened.session();
                    try (var peer = listener.accept(GUARD)) {
                        require(peer != null && opened.control().isPresent(), "the managed fixture did not negotiate multipath");
                        run(test, session, peer, opened.control().orElseThrow(), cache, clock, origin);
                    } finally {
                        session.abort(0, "");
                    }
                }
            }
        }
    }

    private static void run(Map<String, Object> test, ZmuxSession session, ZmuxSession peer,
                            SessionControl control, CarrierCache cache,
                            ManualClock clock, long start) throws Exception {
        // The script's time zero is the moment its member is proven: evidence counts from the attachment's stable time.
        long[] origin = {start};
        for (Object raw : list(test.get("steps"))) {
            var step = object(raw);
            switch (string(step.get("op"))) {
                case "carrier" -> {
                    var args = object(step.get("args"));
                    switch (string(step.get("action"))) {
                        // The managed bootstrap attachment is revalidated and proven by a probe; script time starts there.
                        case "confirm_and_prove" -> {
                            session.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().revalidate();
                            SessionTestSupport.awaitCapacity(session, capacity -> {
                                var health = capacity.members().getFirst().paths().getFirst().health().send();
                                return health.settled() && health.canCarry() && health.proofKind() != DirectionHealth.ProofKind.NONE;
                            }, () -> clock.advanceWithin(ManualClock.ACK_DELAY_NANOS));
                            // Drain the ACK-eliciting work before moving the script clock. ACK-only
                            // bytes can stay in flight without an acknowledgement deadline.
                            long guard = System.nanoTime() + GUARD.toNanos();
                            // Both owners must finish publishing their writes before inspecting ACK debt.
                            // Otherwise a peer probe can arrive after the 70-second scripted jump and
                            // invalidate the first interval by moving stableSince past its start.
                            do {
                                SessionTestSupport.quiesce(session, peer, clock);
                                if (System.nanoTime() >= guard) throw new AssertionError("the probe was never acknowledged: " + clock);
                            } while (clock.advanceWithin(ManualClock.ACK_DELAY_NANOS) || !idle(session) || !idle(peer));
                            origin[0] = clock.now();
                        }
                        case "ack_interval" -> session.recordDelivery(PipeId.BOOTSTRAP, origin[0] + nanos(args.get("start_us")),
                                origin[0] + nanos(args.get("end_us")), integer(args.get("delivered_bytes")));
                        default -> throw new IllegalArgumentException("unsupported carrier action " + step.get("action"));
                    }
                }
                case "advance" -> clock.advance(origin[0] + nanos(step.get("at_us")));
                case "barrier" -> {
                    require("quiesce".equals(step.get("action")), "unknown barrier");
                    SessionTestSupport.awaitOwners(session);
                }
                case "expect" -> compare(object(step.get("values")), observation(string(step.get("target")), session, control, cache));
                default -> throw new IllegalArgumentException("unknown step " + step);
            }
        }
    }

    private static boolean idle(ZmuxSession session) throws Exception {
        return (Boolean) session.run(op -> !PoolEvidenceProbe.awaitingAck(session.core, PipeId.BOOTSTRAP.value()));
    }

    private static Map<String, Object> observation(String target, ZmuxSession session, SessionControl control, CarrierCache cache)
            throws Exception {
        var view = new LinkedHashMap<String, Object>();
        var history = history(cache);
        switch (target) {
            case "m" -> {
                var member = session.membership().capacity().members().getFirst();
                var path = member.paths().getFirst();
                var delivery = path.outbound().flatMap(PathQuality::delivery).orElseThrow(() -> new AssertionError("missing delivered rate: " + path.outbound() + " " + path.health().send()));
                view.put("delivered_bytes_per_s", Math.round(delivery.bytesPerSecond()));
                view.put("settled", path.health().send().settled());
                view.put("usable", path.health().send().canCarry());
                view.put("member_faults", whole(weight(history, "short_drop")) + whole(weight(history, "late_drop")));
            }
            case "cache" -> {
                view.put("short_drops", whole(weight(history, "short_drop")));
                view.put("post_window_faults", whole(weight(history, "late_drop")));
                view.put("cooldown_level", cache.score(KEY, KIND, "").cooldownLevel());
            }
            case "pool" -> {
                view.put("old_drains", session.membership().capacity().members().stream().filter(CapacitySnapshot.Member::draining).count());
                view.put("planned_replacements", (long) control.snapshot().attempts().size());
            }
            default -> throw new IllegalArgumentException("unknown observation target " + target);
        }
        return view;
    }

    private static Map<String, Object> history(CarrierCache cache) {
        var snapshot = Json.object(new String(cache.export(), StandardCharsets.UTF_8));
        return list(snapshot.get("entries")).stream().map(HostContract::object).filter(entry -> KEY.equals(entry.get("key")))
                .findFirst().map(entry -> object(entry.get("history"))).orElse(Map.of());
    }

    private static double weight(Map<String, Object> history, String field) {
        return history.get(field) instanceof Number number ? number.doubleValue() : 0;
    }

    private static long whole(double weight) {
        require(Math.abs(weight - Math.rint(weight)) < 1e-9, "a whole event contribution was expected, got " + weight);
        return Math.round(weight);
    }
}
