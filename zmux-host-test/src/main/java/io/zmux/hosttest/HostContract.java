package io.zmux.hosttest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DynamicTest;

/**
 * Host contract suites: loading, one dynamic test per case, and the
 * helpers the case drivers share. A driver is a static {@code execute(Map)} that dispatches on the case id; the same
 * method serves the JUnit factory and the interop peer.
 */
public final class HostContract {
    private HostContract() {}

    /** Runs one case of a suite; an id it has no adapter for throws {@link IllegalArgumentException}. */
    @FunctionalInterface
    public interface Driver {
        void execute(Map<String, Object> test) throws Exception;
    }

    /** The parsed suite of a feature from the requested classpath resource. */
    public static Map<String, Object> resource(String feature, String path) throws IOException {
        try (var input = HostContract.class.getResourceAsStream(path)) {
            if (input == null) throw new IOException("Missing host contract resource: " + path);
            return parse(feature, new String(input.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    /** The suite of a feature from its JSON text, after checking its schema and feature name. */
    public static Map<String, Object> parse(String feature, String json) {
        var suite = Json.object(json);
        require("zmux-host-contract".equals(suite.get("schema")), feature + ": schema " + suite.get("schema"));
        require(feature.equals(suite.get("feature")), feature + ": feature " + suite.get("feature"));
        return suite;
    }

    /** One dynamic test per case. The map of unavailable API names may only name cases in this suite. */
    public static Stream<DynamicTest> cases(Map<String, Object> suite, Driver driver, Map<String, String> noApi) {
        var ids = list(suite.get("cases")).stream().map(item -> string(object(item).get("id"))).toList();
        var stale = noApi.keySet().stream().filter(id -> !ids.contains(id)).toList();
        var unknown = DynamicTest.dynamicTest("no-api entries name suite cases", () -> require(stale.isEmpty(), "stale: " + stale));
        var all = list(suite.get("cases")).stream().map(item -> {
            var test = object(item);
            String id = string(test.get("id"));
            return DynamicTest.dynamicTest(id, () -> {
                String reason = noApi.get(id);
                if (reason != null) Assumptions.abort("Java has no API for this case: " + reason);
                driver.execute(test);
            });
        });
        return Stream.concat(Stream.of(unknown), all);
    }

    public static Object read(Path path) throws IOException { return Json.parse(Files.readString(path)); }

    @SuppressWarnings("unchecked") // parsed JSON: the suite's schema fixes the type
    public static Map<String, Object> object(Object value) { return (Map<String, Object>) value; }

    public static List<?> list(Object value) { return (List<?>) value; }

    public static String string(Object value) { return (String) value; }

    public static long integer(Object value) { return ((Number) value).longValue(); }

    public static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    /** Microseconds of a step field as nanoseconds. */
    public static long nanos(Object micros) { return Math.multiplyExact(integer(micros), 1000L); }

    /**
     * Every field of {@code expected} is in {@code actual} with an equal value: objects recursively, arrays exactly and
     * in order, numbers by value (fractions within 1e-10), JSON null as an absent or null actual.
     */
    public static void compare(Map<String, Object> expected, Map<String, Object> actual) {
        compare("", expected, actual);
    }

    private static void compare(String path, Map<String, Object> expected, Map<String, Object> actual) {
        expected.forEach((key, wanted) -> {
            String at = path.isEmpty() ? key : path + "." + key;
            require(actual.containsKey(key) || wanted == null, "missing observed field " + at);
            same(at, wanted, actual.get(key));
        });
    }

    private static void same(String at, Object wanted, Object got) {
        switch (wanted) {
            case Map<?, ?> map when got instanceof Map<?, ?> observed -> compare(at, object(map), object(observed));
            case List<?> items when got instanceof List<?> observed -> {
                require(items.size() == observed.size(), at + ": expected " + wanted + ", got " + got);
                for (int i = 0; i < items.size(); i++) same(at + "[" + i + "]", items.get(i), observed.get(i));
            }
            case Number a when got instanceof Number b -> {
                boolean whole = !(a instanceof Double) && !(b instanceof Double);
                require(whole ? a.longValue() == b.longValue() : Math.abs(a.doubleValue() - b.doubleValue()) <= 1e-10,
                        at + ": expected " + wanted + ", got " + got);
            }
            case null, default -> require(Objects.equals(wanted, got), at + ": expected " + wanted + ", got " + got);
        }
    }
}
