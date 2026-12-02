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

/** Resident bound: least recently used unpinned entries are evicted (E1–E8, E11–E15). */
class CarrierCacheEvictionTest {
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

    private CarrierCache open(int maxEntries) { return open(base().withMaxEntries(maxEntries)); }

    @AfterEach void pinInvariantHolds() {
        for (var cache : opened) {
            assertTrue(cache.pinInvariant(), "evictable order differs from the unpinned entries");
            var stats = cache.stats();
            assertTrue(stats.pinned() >= 0 && stats.pinned() <= stats.entries());
        }
    }

    private static void report(CarrierCache cache, String key) { cache.report(key, KIND, "", USABLE); }

    private static boolean resident(CarrierCache cache, String key) {
        return new String(cache.export(), StandardCharsets.UTF_8).contains("\"key\":\"" + key + "\"");
    }

    /** Events in order; a later known event proves that no earlier one was published. */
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

    private static CarrierCache.CooldownEvent next(LinkedBlockingQueue<CarrierCache.CooldownEvent> events) throws Exception {
        return assertInstanceOf(CarrierCache.CooldownEvent.class, events.poll(20, TimeUnit.SECONDS));
    }

    /** E1, E14: the least recently used entry goes; a non-cooling eviction publishes nothing. */
    @Test void nPlusOneEvictsTheOldestWithoutAnEvent() throws Exception {
        var cache = open(3);
        var events = events(cache);
        for (var k : List.of("a", "b", "c", "d")) report(cache, k);
        assertEquals(new CarrierCache.Stats(3, 0, 1, 0), cache.stats());
        assertFalse(resident(cache, "a"));
        cache.report("marker", KIND, "", FAILED);
        assertInstanceOf(CarrierCache.CooldownStarted.class, next(events), "an Evicted event preceded the marker");
    }

    /** E2, E3: score is a use and creates nothing; diagnostics are not uses. */
    @Test void scoreIsAUseAndDiagnosticsAreNot() {
        var scored = open(3);
        for (var k : List.of("a", "b", "c")) report(scored, k);
        scored.score("a", KIND, "");
        scored.score("absent", KIND, "");
        assertEquals(3, scored.stats().entries());
        report(scored, "d");
        assertTrue(resident(scored, "a"));
        assertFalse(resident(scored, "b"));

        var diagnosed = open(3);
        for (var k : List.of("a", "b", "c")) report(diagnosed, k);
        diagnosed.retryMetrics("a", KIND, "");
        diagnosed.export();
        report(diagnosed, "d");
        assertFalse(resident(diagnosed, "a"));
        assertTrue(resident(diagnosed, "b"));
    }

    /** E13: the controller's internal scoring entry is a use and creates nothing. */
    @Test void internalScoringIsAUse() {
        var cache = open(3);
        for (var k : List.of("a", "b", "c")) report(cache, k);
        cache.scoreAt(new CarrierCache.Key("a", KIND, ""), elapsed.toNanos());
        cache.scoreAt(new CarrierCache.Key("absent", KIND, ""), elapsed.toNanos());
        assertEquals(3, cache.stats().entries());
        report(cache, "d");
        assertTrue(resident(cache, "a"));
        assertFalse(resident(cache, "b"));
    }

    /** E4, E14: an evicted cooling key publishes one event and returns as an unseen key. */
    @Test void evictedCoolingKeyIsFresh() throws Exception {
        var cache = open(3);
        var events = events(cache);
        cache.report("a", KIND, "", FAILED);
        var started = assertInstanceOf(CarrierCache.CooldownStarted.class, next(events));
        for (var k : List.of("b", "c", "d")) report(cache, k);
        var evicted = assertInstanceOf(CarrierCache.CarrierEvicted.class, next(events));
        assertEquals(new CarrierCache.CarrierEvicted(started.key(), elapsed.toNanos(), 1, started.retryAt()), evicted);
        var fresh = cache.score("a", KIND, "");
        assertEquals(.125, fresh.score(), 1e-12);
        assertEquals(0, fresh.attempts());
        assertEquals(0, cache.retryMetrics("a", KIND, "").faults());
        var admitted = cache.acquire("a", KIND, "", false, () -> Long.MIN_VALUE, Long.MAX_VALUE);
        assertNull(admitted.blocked());
        admitted.attempt().close();
        assertEquals(2, cache.stats().evictions());
    }

    /** E5a, E5b: an in-flight attempt pins; release converges to the bound. */
    @Test void inFlightPinsAndReleaseConverges() {
        var cache = open(3);
        var a = cache.acquire("a", KIND, "", false, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt();
        report(cache, "b");
        report(cache, "c");
        report(cache, "d");
        assertTrue(cache.pinInvariant());
        assertEquals(new CarrierCache.Stats(3, 1, 1, 0), cache.stats());
        assertFalse(resident(cache, "b"));
        a.close();

        var all = open(3);
        var held = new ArrayList<CarrierCache.Attempt>();
        for (var k : List.of("a", "b", "c")) held.add(all.acquire(k, KIND, "", false, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt());
        report(all, "d");
        assertEquals(new CarrierCache.Stats(4, 3, 0, 0), all.stats());
        held.getFirst().close();
        assertEquals(new CarrierCache.Stats(3, 2, 1, 0), all.stats());
        assertFalse(resident(all, "d"), "the oldest unpinned entry is evicted, not the released key");
        held.forEach(CarrierCache.Attempt::close);
    }

    /** E5c, E11: demand pins until its last owner withdraws (session close, takeover). */
    @Test void recoveryDemandPinsUntilTheLastOwnerWithdraws() {
        var cache = open(1);
        var key = new CarrierCache.Key("a", KIND, "");
        Object previous = new Object(), next = new Object();
        cache.recoveryDemand(key, previous, true);
        report(cache, "b");
        assertEquals(new CarrierCache.Stats(2, 1, 0, 0), cache.stats());
        // A committed takeover: the next binding still needs the key before the previous one withdraws.
        cache.recoveryDemand(key, next, true);
        cache.recoveryDemand(key, previous, false);
        report(cache, "c");
        assertEquals(1, cache.stats().pinned());
        assertTrue(cache.pinInvariant());
        // The session closes: the last demand goes and the entry unpins.
        cache.recoveryDemand(key, next, false);
        report(cache, "d");
        assertEquals(new CarrierCache.Stats(1, 0, 3, 0), cache.stats());
        // Withdrawing from an absent key creates nothing.
        cache.recoveryDemand(new CarrierCache.Key("absent", KIND, ""), next, false);
        assertEquals(1, cache.stats().entries());
    }

    /** E5d, E12: a healthy member pins; an unhealthy observation of an absent key creates nothing. */
    @Test void healthyMemberPins() {
        var cache = open(1);
        var key = new CarrierCache.Key("a", KIND, "");
        Object member = new Object();
        cache.memberHealth(new CarrierCache.Key("absent", KIND, ""), member, null);
        assertEquals(0, cache.stats().entries());
        cache.memberHealth(key, member, elapsed.toNanos());
        report(cache, "b");
        report(cache, "c");
        assertEquals(new CarrierCache.Stats(2, 1, 1, 0), cache.stats());
        cache.memberHealth(key, member, null);
        report(cache, "d");
        assertEquals(new CarrierCache.Stats(1, 0, 3, 0), cache.stats());
    }

    private void failDuringOutage(CarrierCache cache, CarrierCache.Outage outage) {
        cache.reportFault("a", KIND, "", FAILED, wall(), null, outage.forAttempt());
        assertEquals(0, cache.score("a", KIND, "").cooldownLevel(), "the round was not deferred");
    }

    /** E6a: committing a journal never touches a re-created key. */
    @Test void journalCommitSkipsARecreatedKey() {
        var cache = open(1);
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        failDuringOutage(cache, outage);
        report(cache, "b");
        report(cache, "a");
        outage.finish();
        assertEquals(0, cache.score("a", KIND, "").cooldownLevel());
        assertTrue(cache.score("a", KIND, "").cooling().isEmpty());
    }

    /** E6b: retracting a journal never subtracts from a re-created key. */
    @Test void journalRetractSkipsARecreatedKey() {
        var cache = open(1);
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        failDuringOutage(cache, outage);
        report(cache, "b");
        cache.report("a", KIND, "", FAILED);
        outage.connected();
        var s = cache.score("a", KIND, "");
        assertEquals(1, s.attempts());
        assertEquals(1, s.cooldownLevel());
    }

    private byte[] snapshot(String... keys) {
        var source = open(base().withUnlimitedEntries());
        for (var k : keys) {
            if (k.isEmpty()) advance(Duration.ofSeconds(1));
            else report(source, k);
        }
        return source.export();
    }

    /** E7a, E7b: import keeps the newest evidence; ties keep the later key; no events. */
    @Test void importTruncatesTheOldestEvidence() throws Exception {
        byte[] doc = snapshot("t1", "", "t2", "", "t3");
        var cache = open(2);
        var events = events(cache);
        cache.importSnapshot(doc);
        assertEquals(new CarrierCache.Stats(2, 0, 0, 1), cache.stats());
        assertFalse(resident(cache, "t1"));
        assertTrue(resident(cache, "t2") && resident(cache, "t3"));
        cache.report("marker", KIND, "", FAILED);
        assertInstanceOf(CarrierCache.CooldownStarted.class, next(events));

        var tied = open(1);
        tied.importSnapshot(snapshot("y", "x"));
        assertTrue(resident(tied, "y"));
        assertFalse(resident(tied, "x"));
    }

    /** E7c, E7d: import never evicts a local entry and merging keeps the local position. */
    @Test void importStaysColderThanLocalEntries() {
        byte[] doc = snapshot("i1", "", "i2");
        var cache = open(2);
        report(cache, "local");
        cache.importSnapshot(doc);
        assertTrue(resident(cache, "local"));
        assertTrue(resident(cache, "i2"));
        assertEquals(1, cache.stats().importTruncated());

        advance(Duration.ofSeconds(1));
        byte[] newer = snapshot("a");
        var merged = open(2);
        report(merged, "a");
        report(merged, "b");
        merged.importSnapshot(newer);
        report(merged, "c");
        assertFalse(resident(merged, "a"), "the merge moved the entry");
        assertTrue(resident(merged, "b"));
    }

    /** E8: configuration bounds. */
    @Test void configurationBounds() {
        assertThrows(IllegalArgumentException.class, () -> base().withMaxEntries(0));
        assertThrows(IllegalArgumentException.class, () -> base().withMaxEntries(-1));
        assertEquals(CarrierCache.Config.DEFAULT_MAX_ENTRIES, base().maxEntries());
        assertEquals(4096, CarrierCache.Config.DEFAULT.maxEntries());
        assertEquals(4096, CarrierCache.Config.DEFAULT.withShortDropResilience().maxEntries());
        assertEquals(7, base().withMaxEntries(7).withShortDropResilience().maxEntries());
        var unlimited = open(base().withUnlimitedEntries());
        for (int i = 0; i < 5000; i++) report(unlimited, "k" + i);
        assertEquals(new CarrierCache.Stats(5000, 0, 0, 0), unlimited.stats());
        var bounded = open(base());
        for (int i = 0; i < 4097; i++) report(bounded, "k" + i);
        assertEquals(new CarrierCache.Stats(4096, 0, 1, 0), bounded.stats());
    }

    private static byte[] rows(int n, int pad) {
        var out = new StringBuilder("{\"exported_at\":\"2026-11-26T00:00:00Z\",\"entries\":[");
        for (int i = 0; i < n; i++) {
            if (i > 0) out.append(',');
            out.append("{\"key\":\"k").append(i).append("\",\"kind\":\"quic\"}");
        }
        out.append("]}");
        out.repeat(' ', Math.max(0, pad - out.length()));
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void assertLimit(CarrierCache cache, byte[] doc) {
        byte[] before = cache.export();
        var e = assertThrows(CarrierCache.InvalidSnapshotException.class, () -> cache.importSnapshot(doc));
        assertEquals(CarrierCache.SnapshotError.LIMIT, e.reason());
        assertArrayEquals(before, cache.export());
    }

    /** E15: import resource limits report LIMIT with no mutation; equality is accepted. */
    @Test void importResourceLimits() {
        var cache = open(base());
        report(cache, "local");
        int bytes = CarrierCache.Config.DEFAULT.maxImportBytes();
        assertLimit(cache, rows(1, bytes + 1));
        assertLimit(cache, rows(65537, 0));
        cache.importSnapshot(rows(1, bytes));
        cache.importSnapshot(rows(65536, 0));
        assertEquals(4096, cache.stats().entries());
        var d = CarrierCache.Config.DEFAULT;
        var unlimited = open(d.withImportBounds(Integer.MAX_VALUE, Integer.MAX_VALUE));
        unlimited.importSnapshot(rows(65537, 0));
    }
}
