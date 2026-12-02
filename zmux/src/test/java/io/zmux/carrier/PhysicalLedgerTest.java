package io.zmux.carrier;

import static io.zmux.carrier.PhysicalCoverage.Precision.EXACT;
import static io.zmux.carrier.PhysicalCoverage.Precision.LOWER_BOUND;
import static io.zmux.carrier.PhysicalCoverage.Precision.UNAVAILABLE;
import static io.zmux.carrier.PhysicalCoverage.Reason.COUNTER_REGRESSION;
import static io.zmux.carrier.PhysicalCoverage.Reason.HEAD;
import static io.zmux.carrier.PhysicalCoverage.Reason.MISSING_TRAFFIC;
import static io.zmux.carrier.PhysicalCoverage.Reason.OBSERVER_CUT;
import static io.zmux.carrier.PhysicalCoverage.Reason.OVERFLOW;
import static io.zmux.carrier.PhysicalCoverage.Reason.TAIL;
import static io.zmux.carrier.PhysicalLedger.Outcome.ACCEPTED;
import static io.zmux.carrier.PhysicalLedger.Outcome.NOT_AUTHORITATIVE;
import static io.zmux.carrier.PhysicalLedger.Outcome.REGRESSION;
import static io.zmux.carrier.PhysicalLedger.Outcome.REJECTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.Direction;
import io.zmux.carrier.PhysicalCoverage.Gap;
import io.zmux.carrier.PhysicalCoverage.Reason;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PhysicalLedgerTest {
    private static final PhysicalLeg X = new PhysicalLeg("line", "x", Direction.OUTBOUND);
    private static final PhysicalLeg Y = new PhysicalLeg("line", "y", Direction.OUTBOUND);
    private static final PhysicalProvider A = new PhysicalProvider("a", "billed", "line_direction", Set.of());

    private static PhysicalLedger ledger() { return new PhysicalLedger(List.of(PhysicalLedger.Leg.observed(X, A))); }

    private static PhysicalCounter counter(long at, long generation, long bytes) {
        return PhysicalCounter.cumulative(at, generation, bytes);
    }

    private static PhysicalCounter last(long at, long generation, long bytes) {
        return new PhysicalCounter(at, generation, bytes, false, true, List.of());
    }

    private static List<Reason> reasons(PhysicalCoverage coverage) { return coverage.gaps().stream().map(Gap::reason).toList(); }

    @Test void theFirstObservationIsABaselineAndRepeatsAddNothing() {
        var ledger = ledger();
        assertEquals(UNAVAILABLE, ledger.coverage().precision());
        assertEquals(List.of(X), ledger.coverage().missingLegs());
        assertEquals(ACCEPTED, ledger.observe(X, "a", counter(1, 1, 100)));
        assertEquals(0, ledger.coverage().knownBytes());
        ledger.observe(X, "a", counter(2, 1, 160));
        ledger.observe(X, "a", counter(3, 1, 160));
        assertEquals(60, ledger.coverage().knownBytes());
        assertEquals(LOWER_BOUND, ledger.coverage().precision());
        assertEquals(ACCEPTED, ledger.observe(X, "a", last(4, 1, 180)));
        var done = ledger.coverage(X);
        assertEquals(new PhysicalCoverage(EXACT, "line_direction", "billed", List.of(), List.of(), 80, 1, true), done);
    }

    @Test void aGenerationStartZeroCountsItsFirstSampleAndAFinalZeroIsExact() {
        var ledger = ledger();
        ledger.observe(X, "a", new PhysicalCounter(1, 1, 7, true, false, List.of()));
        assertEquals(7, ledger.coverage().knownBytes());
        var zero = ledger();
        zero.observe(X, "a", new PhysicalCounter(1, 1, 0, true, true, List.of()));
        assertEquals(EXACT, zero.coverage().precision());
        assertEquals(0, zero.coverage().knownBytes());
    }

    @Test void generationZeroIsNotAnObservation() {
        var ledger = ledger();
        assertEquals(REJECTED, ledger.observe(X, "a", counter(1, 0, 5)));
        assertEquals(List.of(X), ledger.coverage().missingLegs());
        assertEquals(ACCEPTED, ledger.observe(X, "a", counter(2, 1, 5)));
    }

    @Test void onlyTheAuthoritativeObserverCounts() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(1, 1, 100));
        assertEquals(NOT_AUTHORITATIVE, ledger.observe(X, "b", counter(2, 1, 900)));
        assertEquals(NOT_AUTHORITATIVE, ledger.observe(Y, "a", counter(2, 1, 900)));
        assertEquals(0, ledger.coverage().knownBytes());
    }

    @Test void aRegressionInvalidatesCoverageWithoutSubtracting() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(1, 1, 100));
        ledger.observe(X, "a", counter(2, 1, 130));
        assertEquals(REGRESSION, ledger.observe(X, "a", counter(3, 1, 120)));
        var coverage = ledger.coverage();
        assertEquals(30, coverage.knownBytes());
        assertEquals(LOWER_BOUND, coverage.precision());
        assertEquals(List.of(COUNTER_REGRESSION), reasons(coverage));
        ledger.observe(X, "a", last(4, 1, 130));
        assertEquals(LOWER_BOUND, ledger.coverage().precision());
        assertEquals(30, ledger.coverage().knownBytes());
    }

    @Test void aResetStartsAGenerationAndLeavesTheOldTailAndNewHeadAsGaps() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(1, 1, 100));
        ledger.observe(X, "a", counter(2, 1, 130));
        ledger.observe(X, "a", counter(3, 2, 50));
        assertEquals(30, ledger.coverage().knownBytes());
        assertEquals(List.of(new Gap(X, 1, "a", TAIL, ""), new Gap(X, 2, "a", HEAD, "")), ledger.coverage().gaps());
        ledger.observe(X, "a", counter(4, 2, 60));
        ledger.finish(X);
        var coverage = ledger.coverage();
        assertEquals(40, coverage.knownBytes());
        assertEquals(List.of(TAIL, HEAD, TAIL), reasons(coverage));
        assertTrue(coverage.finalCut());
        assertEquals(LOWER_BOUND, coverage.precision());
    }

    @Test void aGenerationCutByAFinalSampleLeavesNoTail() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(1, 1, 100));
        ledger.observe(X, "a", last(2, 1, 130));
        ledger.observe(X, "a", new PhysicalCounter(3, 2, 5, true, false, List.of()));
        assertEquals(35, ledger.coverage().knownBytes());
        assertEquals(List.of(), ledger.coverage().gaps());
    }

    @Test void finishingWithoutAFinalCutLeavesATailGap() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(1, 1, 100));
        ledger.finish(X);
        var coverage = ledger.coverage();
        assertEquals(List.of(new Gap(X, 1, "a", TAIL, "")), coverage.gaps());
        assertEquals(LOWER_BOUND, coverage.precision());
        assertTrue(coverage.finalCut());
        assertEquals(REJECTED, ledger.observe(X, "a", counter(2, 1, 200)));
        assertThrows(IllegalArgumentException.class, () -> ledger.finish(Y));
    }

    @Test void staleOutOfOrderAndPostCutObservationsChangeNothing() {
        var ledger = ledger();
        ledger.observe(X, "a", counter(5, 1, 100));
        assertEquals(REJECTED, ledger.observe(X, "a", counter(4, 1, 110)));
        ledger.observe(X, "a", last(6, 2, 10));
        assertEquals(REJECTED, ledger.observe(X, "a", counter(7, 1, 120)));
        assertEquals(REJECTED, ledger.observe(X, "a", counter(7, 2, 11)));
        assertEquals(ACCEPTED, ledger.observe(X, "a", counter(7, 2, 10)));
        assertEquals(0, ledger.coverage().knownBytes());
    }

    @Test void legsWithoutAProviderAreMissingAndCapTheAggregateAtLowerBound() {
        var ledger = new PhysicalLedger(List.of(PhysicalLedger.Leg.observed(X, A), PhysicalLedger.Leg.unobserved(Y)));
        ledger.observe(X, "a", new PhysicalCounter(1, 1, 0, true, true, List.of()));
        ledger.finish(Y);
        assertEquals(EXACT, ledger.coverage(X).precision());
        assertEquals(UNAVAILABLE, ledger.coverage(Y).precision());
        var all = ledger.coverage();
        assertEquals(LOWER_BOUND, all.precision());
        assertEquals(0, all.knownBytes());
        assertEquals(1, all.legsCounted());
        assertEquals(List.of(Y), all.missingLegs());
        assertTrue(all.finalCut());
        assertEquals(NOT_AUTHORITATIVE, ledger.observe(Y, "", counter(2, 1, 5)));
    }

    @Test void distinctLegsEachContributeAndDifferingScopesAreMixed() {
        var other = new PhysicalProvider("b", "billed", "request", Set.of("payload"));
        var ledger = new PhysicalLedger(List.of(PhysicalLedger.Leg.observed(X, A), PhysicalLedger.Leg.observed(Y, other)));
        ledger.observe(X, "a", new PhysicalCounter(1, 1, 10, true, true, List.of()));
        ledger.observe(Y, "b", new PhysicalCounter(1, 1, 32, true, true, List.of()));
        var all = ledger.coverage();
        assertEquals(42, all.knownBytes());
        assertEquals(2, all.legsCounted());
        assertEquals(PhysicalCoverage.MIXED, all.scope());
        assertEquals("billed", all.boundary());
        assertEquals(EXACT, all.precision());
    }

    @Test void missingTrafficIsAGapOfItsLeg() {
        var ledger = ledger();
        ledger.observe(X, "a", new PhysicalCounter(1, 1, 5, true, true, List.of("cover", "cover")));
        assertEquals(List.of(new Gap(X, 1, "a", MISSING_TRAFFIC, "cover")), ledger.coverage().gaps());
        assertEquals(LOWER_BOUND, ledger.coverage().precision());
    }

    @Test void exchangingObserversAtACommonCutKeepsExactCoverage() {
        var ledger = ledger();
        ledger.observe(X, "a", new PhysicalCounter(20, 9, 12, true, true, List.of()));
        var next = new PhysicalProvider("b", "billed", "line_direction", Set.of());
        assertEquals(ACCEPTED, ledger.replaceObserver(PhysicalLedger.Leg.observed(X, next), counter(20, 1, 100)));
        assertEquals(NOT_AUTHORITATIVE, ledger.observe(X, "a", last(21, 9, 12)));
        assertEquals(ACCEPTED, ledger.observe(X, "b", last(21, 1, 130)));
        var coverage = ledger.coverage();
        assertEquals(42, coverage.knownBytes());
        assertEquals(EXACT, coverage.precision());
    }

    @Test void exchangingObserversWithoutACommonCutIsAGap() {
        var ledger = ledger();
        ledger.observe(X, "a", new PhysicalCounter(20, 9, 12, true, true, List.of()));
        var other = new PhysicalProvider("b", "other", "line_direction", Set.of());
        assertEquals(ACCEPTED, ledger.replaceObserver(PhysicalLedger.Leg.observed(X, other), counter(20, 1, 100)));
        ledger.observe(X, "b", last(21, 1, 130));
        var coverage = ledger.coverage();
        assertEquals(42, coverage.knownBytes());
        assertEquals(List.of(OBSERVER_CUT), reasons(coverage));
        assertEquals(LOWER_BOUND, coverage.precision());
        assertEquals(REJECTED, ledger.replaceObserver(PhysicalLedger.Leg.observed(X, other), counter(22, 2, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> ledger.replaceObserver(PhysicalLedger.Leg.unobserved(X), counter(22, 2, 0)));
    }

    @Test void knownBytesSaturateWithAnOverflowGap() {
        var ledger = ledger();
        ledger.observe(X, "a", new PhysicalCounter(1, 1, Long.MAX_VALUE, true, false, List.of()));
        ledger.observe(X, "a", new PhysicalCounter(2, 2, 5, true, false, List.of()));
        assertEquals(Long.MAX_VALUE, ledger.coverage().knownBytes());
        assertTrue(reasons(ledger.coverage()).contains(OVERFLOW));
    }

    @Test void theInputsAreValidated() {
        assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger(List.of()));
        var leg = PhysicalLedger.Leg.unobserved(X);
        assertThrows(IllegalArgumentException.class, () -> new PhysicalLedger(List.of(leg, leg)));
        assertThrows(IllegalArgumentException.class, () -> new PhysicalLeg("", "x", Direction.OUTBOUND));
        assertThrows(IllegalArgumentException.class, () -> new PhysicalProvider("a", "", "scope", Set.of()));
        assertThrows(IllegalArgumentException.class, () -> counter(1, 1, -1));
        assertThrows(IllegalArgumentException.class, () -> ledger().coverage(Y));
    }
}
