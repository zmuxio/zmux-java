package io.zmux;

import static io.zmux.CarrierCache.Outcome.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Optional maxAge/minWeight retention through the single removal path. */
class CarrierCacheRetentionTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;
    private static final Instant ORIGIN = Instant.parse("2026-11-26T00:00:00Z");

    private Duration elapsed = Duration.ZERO;
    private final List<CarrierCache> opened = new ArrayList<>();

    private Instant wall() { return ORIGIN.plus(elapsed); }
    private void advance(Duration d) { elapsed = elapsed.plus(d); }

    private static CarrierCache.Config base() {
        var d = CarrierCache.Config.DEFAULT;
        return d.withBackoff(new Backoff(Duration.ofMinutes(1), Duration.ofHours(6), 0, 0));
    }

    private CarrierCache open(CarrierCache.Config config) {
        var cache = new CarrierCache(config, this::wall, () -> elapsed.toNanos(), new java.util.Random(1));
        opened.add(cache);
        return cache;
    }

    /** A quantizer maps the RTT the score uses only; the stored evidence stays as measured. */
    @Test void quantizeRttAppliesToTheScoreOnly() {
        java.util.function.UnaryOperator<Duration> bucket = d -> Duration.ofMillis(Math.round(d.toNanos() / 1e7) * 10);
        java.util.function.BiFunction<java.util.function.UnaryOperator<Duration>, Duration, CarrierCache.Score> score = (q, rtt) -> {
            var cache = open(base().withQuantizeRtt(q));
            cache.report("key", KIND, "", USABLE);
            cache.report("key", KIND, "", PERFORMANCE, CarrierCache.Observation.NOW.withAt(wall()).withRtt(rtt).withValidFor(Duration.ofMinutes(1)));
            return cache.score("key", KIND, "");
        };
        assertEquals(score.apply(bucket, Duration.ofMillis(61)).score(), score.apply(bucket, Duration.ofMillis(59)).score());
        assertNotEquals(score.apply(null, Duration.ofMillis(61)).score(), score.apply(null, Duration.ofMillis(59)).score());
        assertEquals(.061, score.apply(bucket, Duration.ofMillis(61)).rttSeconds().orElseThrow().value(), 1e-9);
        // A non-positive mapping scores the measured RTT.
        assertEquals(score.apply(null, Duration.ofMillis(61)).score(), score.apply(d -> Duration.ZERO, Duration.ofMillis(61)).score());
    }

    @AfterEach void pinInvariantHolds() {
        for (var cache : opened) assertTrue(cache.pinInvariant());
    }

    private static void report(CarrierCache cache, String key) { cache.report(key, KIND, "", USABLE); }

    private static boolean resident(CarrierCache cache, String key) {
        return new String(cache.export(), StandardCharsets.UTF_8).contains("\"key\":\"" + key + "\"");
    }

    private static LinkedBlockingQueue<CarrierCache.CooldownEvent> events(CarrierCache cache) throws Exception {
        var events = new LinkedBlockingQueue<CarrierCache.CooldownEvent>();
        var subscribed = new CompletableFuture<Void>();
        cache.cooldownEvents().subscribe(new Flow.Subscriber<>() {
            @Override public void onSubscribe(Flow.Subscription s) { s.request(Long.MAX_VALUE); subscribed.complete(null); }
            @Override public void onNext(CarrierCache.CooldownEvent event) { events.add(event); }
            @Override public void onError(Throwable failure) {}
            @Override public void onComplete() {}
        });
        subscribed.get(20, TimeUnit.SECONDS);
        return events;
    }

    @Test void expiredEntryIsEvictedWithoutAnEvent() throws Exception {
        var cache = open(base().withMaxAge(Duration.ofSeconds(60)));
        var events = events(cache);
        report(cache, "a");
        advance(Duration.ofSeconds(61));
        report(cache, "b");
        assertEquals(new CarrierCache.Stats(1, 0, 1, 0), cache.stats());
        assertTrue(resident(cache, "b"));
        cache.report("marker", KIND, "", FAILED);
        assertInstanceOf(CarrierCache.CooldownStarted.class, events.poll(20, TimeUnit.SECONDS),
                "an Evicted event preceded the marker");
    }

    @Test void entryBelowMinWeightIsEvicted() {
        var cache = open(base().withMinWeight(0.75));
        report(cache, "a");
        advance(base().halfLife()); // a decays to weight 0.5
        report(cache, "b");
        assertEquals(new CarrierCache.Stats(1, 0, 1, 0), cache.stats());
        assertTrue(resident(cache, "b"));
    }

    @Test void coolingInFlightAndDemandEntriesAreKept() {
        var config = base().withMaxAge(Duration.ofSeconds(30)).withMinWeight(10);
        var cooling = open(config);
        cooling.report("a", KIND, "", FAILED); // cools for one minute
        advance(Duration.ofSeconds(45));
        report(cooling, "b");
        assertTrue(resident(cooling, "a"));

        var inFlight = open(config);
        report(inFlight, "a");
        var attempt = inFlight.acquire("a", KIND, "", false, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt();
        advance(Duration.ofMinutes(2));
        report(inFlight, "b");
        assertEquals(2, inFlight.stats().entries());
        attempt.close();

        var demand = open(config);
        var key = new CarrierCache.Key("a", KIND, "");
        Object owner = new Object();
        report(demand, "a");
        demand.recoveryDemand(key, owner, true);
        advance(Duration.ofMinutes(2));
        report(demand, "b");
        assertEquals(2, demand.stats().entries());
        demand.recoveryDemand(key, owner, false);
    }

    @Test void defaultsKeepEverything() {
        assertEquals(Duration.ZERO, CarrierCache.Config.DEFAULT.maxAge());
        assertEquals(0, CarrierCache.Config.DEFAULT.minWeight());
        var cache = open(base());
        report(cache, "a");
        advance(Duration.ofDays(1000));
        report(cache, "b");
        assertEquals(new CarrierCache.Stats(2, 0, 0, 0), cache.stats());
    }

    @Test void importAppliesRetention() {
        var source = open(base());
        report(source, "old");
        advance(Duration.ofHours(2));
        report(source, "new");
        var cache = open(base().withMaxAge(Duration.ofHours(1)));
        cache.importSnapshot(source.export());
        assertEquals(new CarrierCache.Stats(1, 0, 1, 0), cache.stats());
        assertTrue(resident(cache, "new"));
    }

    @Test void invalidRetentionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> base().withMaxAge(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> base().withMinWeight(-1));
        assertThrows(IllegalArgumentException.class, () -> base().withMinWeight(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> base().withMinWeight(Double.POSITIVE_INFINITY));
        assertThrows(NullPointerException.class, () -> base().withMaxAge(null));
    }
}
