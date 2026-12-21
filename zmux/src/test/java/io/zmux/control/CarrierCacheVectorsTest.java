package io.zmux.control;

import io.zmux.Backoff;
import io.zmux.CarrierKind;
import io.zmux.ManualClock;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.hosttest.Json;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/** Exercise carrier-cache behavior using shared vectors against {@link CarrierCache}. */
class CarrierCacheVectorsTest {
    private static Map<String, Object> vectors() throws Exception {
        try (var in = Objects.requireNonNull(CarrierCacheVectorsTest.class.getResourceAsStream("/carrier-cache/vectors.json"))) {
            return Json.object(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @TestFactory Stream<DynamicTest> cases() throws Exception {
        var suite = vectors();
        assertEquals("carrier-cache", suite.get("schema"));
        var start = Instant.parse((String) suite.get("clock_start"));
        double tolerance = ((Number) map(suite.get("tolerance")).get("absolute")).doubleValue();
        var all = Stream.<DynamicTest>builder();
        for (Object item : list(suite.get("cases"))) {
            var row = map(item);
            all.add(DynamicTest.dynamicTest((String) row.get("name"), () -> new Run(start, tolerance, row.get("backoff")).steps(list(row.get("steps")))));
        }
        for (Object item : list(suite.get("snapshots"))) {
            var row = map(item);
            all.add(DynamicTest.dynamicTest((String) row.get("name"), () -> snapshot(start, tolerance, row)));
        }
        return all.build();
    }

    private static void snapshot(Instant start, double tolerance, Map<String, Object> row) {
        var exporter = new Run(start, tolerance, null);
        exporter.steps(list(row.get("exporter")));
        byte[] saved = exporter.cache.export();
        var importer = new Run(Instant.parse((String) row.get("import_at")), tolerance, null);
        importer.cache.importSnapshot(saved);
        importer.expected = map(row.get("expected"));
        importer.steps(list(row.get("importer")));
        assertEquals(importer.expected.keySet(), importer.named.keySet());
    }

    private static final class Run {
        final ManualClock clock;
        final double tolerance;
        final CarrierCache.Config config;
        final Map<String, byte[]> saves = new HashMap<>();
        final Map<String, CarrierCache.Score> named = new HashMap<>();
        Map<String, Object> expected = Map.of();
        CarrierCache cache;

        Run(Instant origin, double tolerance, Object backoff) {
            clock = ManualClock.cacheOnly(origin);
            this.tolerance = tolerance;
            var config = CarrierCache.Config.DEFAULT;
            if (backoff != null) {
                var b = map(backoff);
                config = config.withBackoff(Backoff.defaults()
                        .withRange(Duration.ofMillis(num(b.get("min_ms"))), Duration.ofMillis(num(b.get("max_ms"))))
                        .withJitter(((Number) b.get("jitter_down")).doubleValue())
                        .withUpwardJitter(((Number) b.get("jitter_up")).doubleValue()));
            }
            this.config = config;
            restart();
        }

        void restart() {
            cache = new CarrierCache(config, clock::wallTime, clock::now, new Random(1)::nextDouble);
        }

        void steps(List<?> steps) {
            for (Object item : steps) step(map(item));
        }

        private void step(Map<String, Object> step) {
            switch ((String) step.get("op")) {
                case "advance" -> clock.advance(Duration.ofNanos(num(step.get("ns"))));
                case "restart" -> restart();
                case "save" -> saves.put((String) step.get("as"), cache.export());
                case "report" -> {
                    var key = key(step);
                    var observation = CarrierCache.Observation.NOW;
                    if (step.get("at") != null) observation = observation.withAt(Instant.parse((String) step.get("at")));
                    if (step.get("rtt_ns") != null) observation = observation.withRtt(Duration.ofNanos(num(step.get("rtt_ns"))));
                    if (step.get("rate_bytes_per_second") != null) observation = observation.withRate(num(step.get("rate_bytes_per_second")));
                    cache.report(key[0], kind(key[1]), key[2], CarrierCache.Outcome.valueOf(((String) step.get("outcome")).toUpperCase(java.util.Locale.ROOT)), observation);
                }
                case "score" -> {
                    var key = key(step);
                    var score = cache.score(key[0], kind(key[1]), key[2]);
                    if (step.get("as") != null) named.put((String) step.get("as"), score);
                    if (step.get("expect") != null) expect(map(step.get("expect")), score);
                    expectNamed(step, score);
                }
                case "import" -> {
                    byte[] bytes = step.get("from") != null ? Objects.requireNonNull(saves.get((String) step.get("from")))
                            : ((String) step.get("json")).getBytes(StandardCharsets.UTF_8);
                    if (step.get("error") == null) {
                        cache.importSnapshot(bytes);
                        return;
                    }
                    var failure = assertThrows(CarrierCache.InvalidSnapshotException.class, () -> cache.importSnapshot(bytes));
                    assertEquals(switch ((String) step.get("error")) {
                        case "malformed-snapshot" -> CarrierCache.SnapshotError.FORMAT;
                        case "invalid-value" -> CarrierCache.SnapshotError.VALUE;
                        case "resource-limit" -> CarrierCache.SnapshotError.LIMIT;
                        default -> throw new AssertionError(step.get("error"));
                    }, failure.reason());
                }
                case "assert-export" -> {
                    byte[] exported = cache.export();
                    if (step.get("same_as") != null) assertArrayEquals(saves.get((String) step.get("same_as")), exported);
                    if (step.get("key_order") != null) {
                        var order = list(map(Json.object(new String(exported, StandardCharsets.UTF_8))).get("entries")).stream().map(entry -> {
                            var e = map(entry);
                            return List.of(e.get("key"), e.get("kind"), e.get("variant"));
                        }).toList();
                        assertEquals(list(step.get("key_order")), order);
                    }
                }
                default -> throw new AssertionError(step);
            }
        }

        private void expectNamed(Map<String, Object> step, CarrierCache.Score score) {
            var name = (String) step.get("as");
            if (name != null && expected.get(name) != null) expect(map(expected.get(name)), score);
        }

        private void expect(Map<String, Object> values, CarrierCache.Score score) {
            for (var entry : values.entrySet()) {
                String label = entry.getKey();
                Object want = entry.getValue();
                switch (label) {
                    case "score" -> assertEquals(((Number) want).doubleValue(), score.score(), tolerance, label);
                    case "weight" -> assertEquals(((Number) want).doubleValue(), score.weight(), tolerance, label);
                    case "attempts" -> assertEquals(num(want), score.attempts(), label);
                    case "age_ns" -> assertEquals(num(want), score.age().toNanos(), label);
                    case "cooling" -> assertEquals(want, score.cooling().isPresent(), label);
                    case "remaining_ms" -> assertEquals(num(want), score.cooling().map(Duration::toMillis).orElse(0L), label);
                    case "cooldown_level" -> assertEquals(num(want), score.cooldownLevel(), label);
                    default -> throw new AssertionError(label);
                }
            }
        }

        private static String[] key(Map<String, Object> step) {
            var key = step.get("key") == null ? List.<Object>of("key", "streaming", "variant") : list(step.get("key"));
            return new String[] {(String) key.getFirst(), (String) key.get(1), (String) key.get(2)};
        }

        private static CarrierKind kind(String name) {
            return CarrierKind.valueOf(name.toUpperCase(java.util.Locale.ROOT));
        }
    }

    private static long num(Object value) {
        return ((Number) value).longValue();
    }

    @SuppressWarnings("unchecked") // parsed JSON: the vector file's schema fixes the type
    private static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }

    private static List<Object> list(Object value) {
        return ((List<?>) value).stream().map(Object.class::cast).toList();
    }
}
