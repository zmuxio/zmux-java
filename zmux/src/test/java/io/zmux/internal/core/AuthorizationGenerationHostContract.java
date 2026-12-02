package io.zmux.internal.core;

import io.zmux.testutil.Json;
import io.zmux.testutil.SpecFixtures;
import java.io.IOException;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.zmux.testutil.HostContract.*;

/**
 * The authorization generation case of the redial host contract. The core is driven through its Join wire commands
 * on the virtual clock of the trace runner, because the claim point and the epoch retention are owner state that no
 * public view exposes.
 */
public final class AuthorizationGenerationHostContract {
    private static final String TRACE = "multipath/epoch/answerer_switches_on_peer_join.ndjson";
    private static final long OLD_PIPE = 2;
    private static final long NEW_PIPE = 4;

    private AuthorizationGenerationHostContract() {}

    public static void execute(Map<String, Object> test) throws IOException {
        var setup = object(test.get("setup"));
        require(Boolean.TRUE.equals(setup.get("hold_authorization")), "fixture requires an authorization gate");
        var runner = answerer(setup);
        String candidate = null;
        for (Object value : list(test.get("steps"))) {
            var step = object(value);
            String target = string(step.getOrDefault("target", ""));
            switch (string(step.get("op"))) {
                case "call" -> {
                    require("session".equals(target) && "set_session_policy".equals(step.get("action")), "unsupported policy command");
                    var args = object(step.get("args"));
                    require(Boolean.TRUE.equals(args.get("revoke_join_authorization")), "unsupported policy change");
                    var policy = runner.s.sessionPolicy();
                    require(integer(args.get("revision")) > policy.revision(), "policy revision does not advance");
                    try {
                        runner.s.setSessionPolicy(new CoreSessionPolicy(integer(args.get("revision")), policy.limits()), true);
                    } catch (CoreException failure) {
                        throw new AssertionError(failure);
                    }
                }
                case "carrier" -> {
                    var args = object(step.get("args"));
                    switch (string(step.get("action"))) {
                        case "authenticated_join" -> {
                            candidate = target;
                            offer(runner, target, integer(args.get("epoch")), string(args.get("first_batch_hex")));
                        }
                        case "return_permit" -> {
                            require("authorize_join".equals(target) && candidate != null, "unexpected authorization target");
                            var held = runner.carriers.get(candidate).pendingAuthorization;
                            require(held != null && held.authGeneration() != runner.s.authGeneration(),
                                    "the held authorization does not predate the generation change");
                            runner.step(Map.of("op", "peer_join_finish", "carrier", candidate, "authorized", true, "outcome", "reject"));
                        }
                        default -> throw new IllegalArgumentException("unsupported redial carrier action");
                    }
                }
                case "advance" -> {
                    long target0 = nanos(step.get("at_us"));
                    require(target0 >= runner.now, "fixture clock reversed");
                    runner.advance(target0 - runner.now);
                }
                case "barrier" -> {
                    require("quiesce".equals(step.get("action")), "unsupported barrier");
                    runner.flush();
                }
                case "expect" -> {
                    var expected = object(step.get("values"));
                    if ("session".equals(target)) compare(expected, observe(runner, setup));
                    else {
                        require(target.equals(candidate), "unexpected carrier observation");
                        compare(expected, Map.of("closed", runner.carriers.get(target).rejected));
                    }
                }
                default -> throw new IllegalArgumentException("unsupported host operation " + step.get("op"));
            }
        }
    }

    private static TraceRunner answerer(Map<String, Object> setup) throws IOException {
        var root = SpecFixtures.root().resolve("fixtures");
        var profiles = Json.object(Files.readString(root.resolve("profiles.json")));
        var lines = SpecFixtures.ndjson("traces/" + TRACE);
        var runner = new TraceRunner(lines.getFirst(), profiles);
        for (int i = 1; i <= 12; i++) runner.step(lines.get(i));
        // The trace uses a Bound attachment for SESSION_EPOCH. Start the scenario with that member alone.
        runner.step(Map.of("op", "pipe_down", "pipe", 0L, "dir", "bidi", "how", "cut"));
        runner.s.mp().health.retire(runner.s.pipes().get(0));
        runner.flush();
        require(integer(setup.get("current_join_epoch")) == runner.s.epoch(), "wrong starting epoch");
        require(list(setup.get("accepted_epochs")).equals(List.of(0L, 1L)), "unexpected accepted epochs");
        return runner;
    }

    private static void offer(TraceRunner runner, String name, long epoch, String payload) {
        runner.step(Map.of("op", "pipe_up", "dir", "bidi", "via", "listener", "carrier", name));
        runner.step(Map.of("op", "peer_join", "carrier", name, "pipe", NEW_PIPE, "direction", "up",
                "locator", "4c4f43414c2d31", "mode", "trusted", "phase", epoch, "hold", "authorization",
                "batch", List.of(Map.of("type", "STREAM", "id", 0L, "off", 0L, "data", "00" + payload, "fin", false))));
    }

    private static Map<String, Object> observe(TraceRunner runner, Map<String, Object> setup) {
        var joins = runner.s.mp().joins;
        var exchange = Poke.get(joins, "ep");
        var observed = new LinkedHashMap<String, Object>();
        observed.put("current_join_epoch", runner.s.epoch());
        observed.put("epoch_retention_armed", "RETAINING".equals(Poke.get(exchange, "st").toString()));
        observed.put("claim_new", joins.idRetired(NEW_PIPE));
        observed.put("first_batch_deliveries", runner.s.streams().get(0) == null ? 0L : 1L);
        String old = string(list(setup.get("attached")).getFirst());
        observed.put("attached", runner.s.pipes().all().stream().filter(pipe -> !pipe.mp().retired())
                .map(pipe -> pipe.id == OLD_PIPE ? old : Long.toString(pipe.id)).toList());
        observed.put("authorization_reason", runner.events.stream().filter(event -> event.kind() == Event.Kind.JOIN_AUTH_FAILED)
                .map(Event::reason).reduce((previous, current) -> current).orElse(null));
        return observed;
    }
}
