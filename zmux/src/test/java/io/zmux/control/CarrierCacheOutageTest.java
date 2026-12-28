package io.zmux.control;

import io.zmux.Backoff;
import io.zmux.CarrierKind;
import io.zmux.ManualClock;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Connectivity-first attribution: failures without a usable pipe are retracted when the session reconnects. */
class CarrierCacheOutageTest {
    private static final CarrierKind KIND = CarrierKind.QUIC;

    private final ManualClock clock = new ManualClock();
    private final CarrierCache cache = new CarrierCache(
            CarrierCache.Config.DEFAULT.withBackoff(new Backoff(Duration.ofMinutes(1), Duration.ofHours(6), 0, 0)),
            clock.domain(), new FullDraw());

    /** Every jitter and recovery draw takes the full nominal wait. */
    private static final class FullDraw implements java.util.function.DoubleSupplier {
        @Override public double getAsDouble() { return 1; }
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
        cache.onCooldownEvent(events::add);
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

    @Test void outageRetractionAfterSurvival() {
        var outage = new CarrierCache.Outage(cache);
        Runnable drop = () -> cache.reportFault("a", KIND, "", CarrierCache.Outcome.SHORT_DROP,
                Ports.ACCESS.wallTime(clock.domain(), clock.now()), null, outage);
        cache.report("a", KIND, "", CarrierCache.Outcome.FAILED);
        drop.run();
        clock.advance(Duration.ofMinutes(1));
        cache.report("a", KIND, "", CarrierCache.Outcome.SURVIVED);
        assertEquals(0, score("a").cooldownLevel());
        drop.run();
        outage.observe(false);
        outage.connected();
        assertEquals(0, score("a").cooldownLevel());
    }

    @Test void outageOnsetDropIsRetracted() {
        var outage = new CarrierCache.Outage(cache);
        cache.reportFault("a", KIND, "", CarrierCache.Outcome.SHORT_DROP, io.zmux.control.Ports.ACCESS.wallTime(clock.domain(), clock.now()), null, outage);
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
        cache.reportFault("b", KIND, "", CarrierCache.Outcome.REJECTED, io.zmux.control.Ports.ACCESS.wallTime(clock.domain(), clock.now()), null, outage);
        clock.advance(Duration.ofSeconds(2));
        fail("b", outage.forAttempt());
        assertEquals(0, score("b").cooldownLevel());
        outage.finish();
        assertEquals(1, score("b").cooldownLevel());
        assertEquals(Duration.ofHours(6), score("b").nominalBackoff());
    }

    @Test void aPipeGainOutsideAnOutageMakesEarlierDropsFinal() {
        var outage = new CarrierCache.Outage(cache);
        cache.reportFault("a", KIND, "", CarrierCache.Outcome.SHORT_DROP, io.zmux.control.Ports.ACCESS.wallTime(clock.domain(), clock.now()), null, outage);
        outage.connected(); // a member became stable
        outage.observe(false);
        outage.observe(true);
        assertEquals(1, score("a").cooldownLevel());
    }

    /** A draw that waits for the test: the recovery fraction is drawn off the lock, before its commit. */
    private static final class GatedDraw implements java.util.function.DoubleSupplier {
        final java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(0);
        final java.util.concurrent.Semaphore entered = new java.util.concurrent.Semaphore(0);
        @Override public double getAsDouble() {
            entered.release();
            permits.acquireUninterruptibly();
            return 1;
        }
    }

    private static CarrierCache.Attempt started(CarrierCache c, String name) {
        var attempt = c.acquire(name, KIND, "", true, () -> Long.MIN_VALUE, Long.MAX_VALUE).attempt();
        assertNotNull(attempt);
        assertTrue(attempt.start());
        return attempt;
    }

    /** While a fraction is drawn the key keeps its committed triple: recovery stays due and nothing is half-written. */
    @Test void aDrawInProgressNeitherBlocksRecoveryNorShowsAHalfAdvance() throws Exception {
        var draw = new GatedDraw();
        var c = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain(), draw);
        var key = new CarrierCache.Key("a", KIND, "");
        c.recoveryDemand(key, this, true);
        var attempt = started(c, "a");
        var advanced = attempt.terminal(false, true, clock.now(), null);
        assertTrue(draw.entered.tryAcquire(10, TimeUnit.SECONDS));
        assertTrue(c.recoveryDue(key), "a draw in progress stopped recovery for every session of the key");
        assertEquals(Duration.ZERO, c.retryMetrics("a", KIND, "").recoveryNominal(), "a nominal without its wait");
        draw.permits.release();
        advanced.get(10, TimeUnit.SECONDS);
        var m = c.retryMetrics("a", KIND, "");
        assertEquals(Duration.ofSeconds(1), m.recoveryNominal());
        assertEquals(Duration.ofSeconds(1), m.recoverySampled());
        assertEquals(clock.now() + Duration.ofSeconds(1).toNanos(), m.recoveryRetryAt());
        attempt.close();
    }

    /** A retraction restores the whole triple held before the outage, even when its advance was still drawing. */
    @Test void retractionRestoresTheWholePriorTriple() throws Exception {
        var draw = new GatedDraw();
        var c = new CarrierCache(CarrierCache.Config.DEFAULT, clock.domain(), draw);
        var key = new CarrierCache.Key("a", KIND, "");
        c.recoveryDemand(key, this, true);
        // Before the outage: one committed advance, 1 s.
        var first = started(c, "a");
        var done = first.terminal(false, true, clock.now(), null);
        draw.permits.release();
        done.get(10, TimeUnit.SECONDS);
        first.close();
        var before = c.retryMetrics("a", KIND, "");
        clock.advance(Duration.ofSeconds(2));
        // In the outage: one advance committed, a second still drawing when the session reconnects.
        var outage = new CarrierCache.Outage(c);
        outage.observe(false);
        var second = started(c, "a");
        var committed = second.terminal(false, true, clock.now(), outage.forAttempt());
        draw.permits.release();
        committed.get(10, TimeUnit.SECONDS);
        second.close();
        assertEquals(Duration.ofSeconds(2), c.retryMetrics("a", KIND, "").recoveryNominal());
        draw.entered.drainPermits();
        clock.advance(Duration.ofSeconds(3)); // past the 2 s wait
        var third = started(c, "a");
        var drawing = third.terminal(false, true, clock.now(), outage.forAttempt());
        assertTrue(draw.entered.tryAcquire(10, TimeUnit.SECONDS));
        outage.connected();
        draw.permits.release();
        drawing.get(10, TimeUnit.SECONDS);
        third.close();
        var after = c.retryMetrics("a", KIND, "");
        assertEquals(before.recoveryNominal(), after.recoveryNominal());
        assertEquals(before.recoverySampled(), after.recoverySampled());
        assertEquals(before.recoveryRetryAt(), after.recoveryRetryAt());
    }

    /** The peer's retry-after lives beside the cooling sequence: no replacement of the sequence drops it. */
    @Test void peerRetryAfterSurvivesEveryCoolingReplacement() {
        var outage = new CarrierCache.Outage(cache);
        outage.observe(false);
        fail("a", outage.forAttempt());
        cache.retryAfter("a", KIND, "", Duration.ofMinutes(5));
        cache.resetCooldowns();
        assertEquals(CarrierCache.Suppression.PEER_RETRY, cache.admission("a", KIND, "", false));
        outage.connected(); // a retraction replaces the sequence too
        assertEquals(CarrierCache.Suppression.PEER_RETRY, cache.admission("a", KIND, "", false));
        clock.advance(Duration.ofMinutes(5));
        assertNotEquals(CarrierCache.Suppression.PEER_RETRY, cache.admission("a", KIND, "", false));
    }

    /** The retry gates keep their own reasons in the contract's order: cooling, peer retry, then refusal backoff. */
    @Test void retryGatesReportCoolingPeerRetryAndRefusalBackoffInOrder() {
        cache.report("a", KIND, "", CarrierCache.Outcome.REJECTED);
        assertEquals(CarrierCache.Suppression.REFUSAL_BACKOFF, cache.admission("a", KIND, "", false));
        cache.retryAfter("a", KIND, "", Duration.ofMinutes(5));
        assertEquals(CarrierCache.Suppression.PEER_RETRY, cache.admission("a", KIND, "", false), "peer retry first");
        cache.report("b", KIND, "", CarrierCache.Outcome.FAILED);
        cache.retryAfter("b", KIND, "", Duration.ofMinutes(5));
        assertEquals(CarrierCache.Suppression.COOLING, cache.admission("b", KIND, "", false), "cooling first");
    }

    /** At opener entry the gates are checked in the same order as at reservation: a peer retry before dial-after. */
    @Test void openerEntryChecksTheGatesInTheReservationOrder() {
        long[] dialAfter = {Long.MIN_VALUE};
        var attempt = cache.acquire("a", KIND, "", false, () -> dialAfter[0], Long.MAX_VALUE).attempt();
        assertNotNull(attempt);
        cache.retryAfter("a", KIND, "", Duration.ofMinutes(5));
        dialAfter[0] = clock.now() + Duration.ofMinutes(10).toNanos();
        assertEquals(CarrierCache.Suppression.PEER_RETRY, attempt.startReason());
        assertEquals(0, attempt.blockedUntil(), "only a dial-after refusal carries its time");
        attempt.close();
    }
}
