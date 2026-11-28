package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Connectivity-first attribution: failures without a usable pipe are retracted when the session reconnects. */
class CarrierCacheOutageTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;

    private final SpliceHooksTest.ManualClock clock = new SpliceHooksTest.ManualClock();
    private final CarrierCache cache = new CarrierCache(
            new CarrierCache.Config(Duration.ofHours(6), Duration.ofSeconds(60), Duration.ofSeconds(60),
                    Duration.ofMinutes(10), new Backoff(Duration.ofMinutes(1), Duration.ofHours(6), 0, 0), 16 << 20, 65536),
            clock.domain(), new FullDraw());

    /** Every jitter and recovery draw takes the full nominal wait. */
    private static final class FullDraw implements java.util.random.RandomGenerator {
        @Override public long nextLong() { return 0; }
        @Override public double nextDouble() { return 1; }
    }

    CarrierCacheOutageTest() {
        for (var name : new String[] {"a", "b"}) cache.recoveryDemand(new CarrierCache.Key(name, KIND, ""), this, true);
    }

    private void fail(String name, CarrierCache.Outage outage) {
        var attempt = cache.acquire(name, KIND, "", true, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt();
        assertNotNull(attempt);
        assertTrue(attempt.start());
        long at = clock.now();
        attempt.terminal(false, true, at, outage).join();
        attempt.report(CarrierCache.Outcome.FAILED, at, true, outage);
        attempt.close();
    }

    private CarrierCache.Score score(String name) { return cache.score(name, KIND, ""); }

    @Test void outageSuccessRetractsProvisionalFailures() throws Exception {
        var events = new LinkedBlockingQueue<CarrierCache.CooldownEvent>();
        var subscribed = new CompletableFuture<Void>();
        cache.cooldownEvents().subscribe(new Flow.Subscriber<>() {
            @Override public void onSubscribe(Flow.Subscription s) { s.request(Long.MAX_VALUE); subscribed.complete(null); }
            @Override public void onNext(CarrierCache.CooldownEvent event) { events.add(event); }
            @Override public void onError(Throwable failure) {}
            @Override public void onComplete() {}
        });
        subscribed.get(20, TimeUnit.SECONDS);
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("a", outage.forAttempt());
        fail("b", outage.forAttempt());
        // History takes the failure; ordinary cooldown does not rise.
        assertEquals(0, score("b").cooldownLevel());
        assertEquals(1, score("b").attempts());
        assertTrue(score("b").cooling().isEmpty());
        // One candidate reconnects: the other is immediately admissible.
        outage.connected();
        for (var name : new String[] {"a", "b"}) {
            var s = score(name);
            assertEquals(0, s.cooldownLevel(), name);
            assertEquals(0, s.attempts(), name);
            assertTrue(s.cooling().isEmpty(), name);
            assertNull(cache.retryMetrics(name, KIND, "").recoveryRetryAt(), name);
        }
        assertNull(cache.admission("b", KIND, "", false));
        assertNull(events.poll(100, TimeUnit.MILLISECONDS), "nothing to retract");
    }

    @Test void failureWithAPipeCoolsNormally() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(true);
        fail("b", outage.forAttempt());
        outage.connected();
        assertEquals(1, score("b").cooldownLevel());
        assertEquals(CarrierCache.Suppression.COOLING, cache.admission("b", KIND, "", false));
    }

    @Test void outageWithoutSuccessCommitsDeferredRounds() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("b", outage.forAttempt());
        assertEquals(0, score("b").cooldownLevel());
        outage.finish();
        assertEquals(1, score("b").cooldownLevel());
        assertTrue(score("b").cooling().isPresent());
    }

    @Test void resetCooldownClearsLevelAndCadence() {
        fail("b", null);
        assertEquals(1, score("b").cooldownLevel());
        assertNotNull(cache.retryMetrics("b", KIND, "").recoveryRetryAt());
        assertTrue(cache.resetCooldown("b", KIND, ""));
        assertEquals(0, score("b").cooldownLevel());
        assertEquals(1, score("b").attempts());
        assertNull(cache.retryMetrics("b", KIND, "").recoveryRetryAt());
        assertNull(cache.admission("b", KIND, "", false));
        assertFalse(cache.resetCooldown("b", KIND, ""));
        assertEquals(0, cache.resetCooldowns());
    }

    @Test void recoveryWaitIsCappedAtTheSessionCutoff() {
        for (int seconds : new int[] {1, 2, 4, 8, 16, 32}) {
            fail("a", null);
            clock.advance(Duration.ofSeconds(seconds));
        }
        fail("a", null);
        long cutoff = clock.now() + Duration.ofSeconds(5).toNanos();
        assertTrue(cache.retryMetrics("a", KIND, "").recoveryRetryAt() > cutoff);
        clock.advance(Duration.ofSeconds(5));
        assertNull(cache.admission("a", KIND, "", true, cutoff));
        assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission("a", KIND, "", true));
    }

    @Test void outageRetriesFollowRecoveryCadence() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        for (int seconds : new int[] {1, 2, 4, 8}) {
            fail("a", outage.forAttempt());
            assertTrue(score("a").cooling().isEmpty());
            assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission("a", KIND, "", true));
            clock.advance(Duration.ofSeconds(seconds));
            assertNull(cache.admission("a", KIND, "", true), "ordinary cooldown blocked recovery after " + seconds + "s");
        }
    }

    @Test void outageOnsetDropIsRetracted() {
        var outage = new CarrierCache.Outage(cache);
        cache.reportFault("a", KIND, "", CarrierCache.Outcome.SHORT_DROP, clock.domain().wallTime(clock.now()), null, outage);
        assertEquals(1, score("a").cooldownLevel());
        outage.observe(false);
        // The outage began: the onset round is withdrawn.
        assertEquals(0, score("a").cooldownLevel());
        outage.observe(true);
        assertEquals(0, score("a").cooldownLevel());
        assertTrue(score("a").cooling().isEmpty());
    }

    private void confirm(String name) {
        var attempt = cache.acquire(name, KIND, "", true, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt();
        assertNotNull(attempt);
        assertTrue(attempt.start());
        attempt.terminal(true, false, clock.now(), null).join();
        attempt.close();
    }

    @Test void retractionKeepsAnotherSessionsLaterState() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("b", outage.forAttempt());
        // Another session confirms the key, then fails it again: the same 1 s nominal, a later draw.
        clock.advance(Duration.ofSeconds(1));
        confirm("b");
        clock.advance(Duration.ofSeconds(1));
        fail("b", null);
        var later = cache.retryMetrics("b", KIND, "");
        outage.connected();
        var metrics = cache.retryMetrics("b", KIND, "");
        assertEquals(later.recoveryRetryAt(), metrics.recoveryRetryAt());
        assertEquals(later.recoveryNominal(), metrics.recoveryNominal());
        assertEquals(1, score("b").cooldownLevel());
    }

    @Test void resetCooldownDuringAnOutageSurvivesTheRetraction() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("b", outage.forAttempt());
        assertTrue(cache.resetCooldown("b", KIND, ""));
        outage.connected();
        assertEquals(0, score("b").cooldownLevel());
        assertEquals(0, score("b").attempts());
        assertNull(cache.retryMetrics("b", KIND, "").recoveryRetryAt());
    }

    @Test void anOutageCommitsAtMostOneRoundPerKey() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        for (int seconds : new int[] {1, 2, 4}) {
            fail("b", outage.forAttempt());
            clock.advance(Duration.ofSeconds(seconds));
        }
        outage.finish();
        assertEquals(1, score("b").cooldownLevel());
    }

    @Test void aFinishedJournalChargesLateFailuresNormally() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        outage.finish();
        outage.observe(false);
        assertNull(outage.forAttempt());
        fail("b", outage);
        assertEquals(1, score("b").cooldownLevel());
    }

    @Test void recoveryGateIgnoresACutoffThatHadPassed() {
        fail("a", null);
        long retry = cache.retryMetrics("a", KIND, "").recoveryRetryAt();
        long drawn = clock.now();
        // At the failure or before it, the cutoff no longer caps the wait.
        assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission("a", KIND, "", true, drawn));
        assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission("a", KIND, "", true, drawn - 1));
        // A cutoff after the failure caps the wait at the cutoff.
        assertTrue(retry > drawn + 1);
        clock.advance(Duration.ofNanos(1));
        assertNull(cache.admission("a", KIND, "", true, drawn + 1));
        assertEquals(CarrierCache.Suppression.RECOVERY_WAIT, cache.admission("a", KIND, "", true));
    }

    @Test void theDeferredRoundKeepsARejection() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("b", outage.forAttempt());
        clock.advance(Duration.ofSeconds(1));
        cache.reportFault("b", KIND, "", CarrierCache.Outcome.REJECTED, clock.domain().wallTime(clock.now()), null, outage);
        clock.advance(Duration.ofSeconds(2));
        fail("b", outage.forAttempt());
        assertEquals(0, score("b").cooldownLevel());
        outage.finish();
        assertEquals(1, score("b").cooldownLevel());
        assertEquals(Duration.ofHours(6), score("b").nominalBackoff());
    }

    @Test void aPipeGainOutsideAnOutageMakesEarlierDropsFinal() {
        var outage = new CarrierCache.Outage(cache);
        cache.reportFault("a", KIND, "", CarrierCache.Outcome.SHORT_DROP, clock.domain().wallTime(clock.now()), null, outage);
        outage.connected(); // a member became stable
        outage.observe(false);
        outage.observe(true);
        assertEquals(1, score("a").cooldownLevel());
    }
}
