package io.zmux;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The expect steps of one splice-hooks case, consumed in fixture order. Every key of a step is compared with the
 * value its scenario observes; a key the observer does not know fails, and so does a case that ends with an expect
 * step still unconsumed. No fixture value can go unchecked.
 */
final class SpliceExpect {
    /** Projects one fixture target and key onto the implementation. Called again until the value matches. */
    @FunctionalInterface interface Observer { Object observe(String target, String key) throws Exception; }

    private static final long SETTLE_NANOS = SpliceScenarios.GUARD.toNanos();
    private record Step(int index, String target, Map<?, ?> values) {}

    private final String id;
    private final ArrayDeque<Step> pending = new ArrayDeque<>();
    /** Keys ({@code target.key}) of this case Java has no mechanism for, each with its reason; skipped, never compared. */
    private final Map<String, String> unobservable;
    private final java.util.Set<String> skipped = new java.util.HashSet<>();

    SpliceExpect(Map<?, ?> vector, Map<String, String> unobservable) {
        id = (String) vector.get("id");
        this.unobservable = unobservable;
        var steps = (List<?>) vector.get("steps");
        for (int i = 0; i < steps.size(); i++) {
            var step = (Map<?, ?>) steps.get(i);
            if ("expect".equals(step.get("op"))) pending.add(new Step(i, (String) step.get("target"), (Map<?, ?>) step.get("values")));
        }
    }

    /** The target of the next expect step, or null once all were consumed. */
    String nextTarget() { return pending.isEmpty() ? null : pending.getFirst().target(); }

    /** The expected value of key in the next expect step that has it, without consuming anything. */
    Object peek(String key) {
        for (Step step : pending) if (step.values().containsKey(key)) return step.values().get(key);
        throw new AssertionError(id + ": no pending expectation of " + key);
    }

    /** Consumes the next expect step: each key must reach its fixture value within the settle bound. */
    void next(Observer observer) throws Exception {
        assertTrue(!pending.isEmpty(), id + ": no expect step left");
        Step step = pending.removeFirst();
        for (var entry : step.values().entrySet()) {
            String key = (String) entry.getKey();
            if (unobservable.containsKey(step.target() + "." + key)) {
                skipped.add(step.target() + "." + key);
                continue;
            }
            Object want = normalize(entry.getValue());
            long limit = System.nanoTime() + SETTLE_NANOS;
            Object got;
            while (true) {
                got = normalize(observer.observe(step.target(), key));
                if (want.equals(got) || System.nanoTime() - limit > 0) break;
                Thread.sleep(2);
            }
            assertEquals(want, got, id + " step " + step.index() + ": " + step.target() + "." + key);
        }
    }

    /** Consumes the expect steps up to and including the next one for target. */
    void through(String target, Observer observer) throws Exception {
        String seen;
        do {
            seen = nextTarget();
            next(observer);
        } while (!target.equals(seen));
    }

    /** Consumes every remaining expect step. */
    void rest(Observer observer) throws Exception {
        while (!pending.isEmpty()) next(observer);
    }

    /** Fails a case that left an expect step unconsumed. */
    void finish() {
        var stale = new java.util.TreeSet<>(unobservable.keySet());
        stale.removeAll(skipped);
        assertTrue(stale.isEmpty(), id + ": exempted keys the case does not expect: " + stale);
        if (pending.isEmpty()) return;
        var left = new ArrayList<String>();
        for (Step step : pending) left.add("step " + step.index() + " " + step.target() + " " + step.values().keySet());
        fail(id + ": expectations never consumed: " + left);
    }

    /** Numbers compare by value, lists and maps element-wise; the fixture's JSON types and Java's may differ. */
    static Object normalize(Object value) {
        return switch (value) {
            case null -> null;
            case Number n -> n.longValue();
            case Enum<?> e -> e.name().toLowerCase(java.util.Locale.ROOT);
            case List<?> list -> {
                var out = new ArrayList<>();
                for (Object item : list) out.add(normalize(item));
                yield out;
            }
            case Map<?, ?> map -> {
                var out = new LinkedHashMap<Object, Object>();
                map.forEach((k, v) -> out.put(k, normalize(v)));
                yield out;
            }
            default -> value;
        };
    }
}
