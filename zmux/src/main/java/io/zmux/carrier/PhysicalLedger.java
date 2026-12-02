package io.zmux.carrier;

import io.zmux.carrier.PhysicalCoverage.Gap;
import io.zmux.carrier.PhysicalCoverage.Precision;
import io.zmux.carrier.PhysicalCoverage.Reason;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Reconciles the cumulative counters of a host's billed boundary into the physical fee bytes of its legs. The host
 * feeds counters; the ledger never queries a provider and is never on the protocol or carrier I/O path.
 *
 * <p>Each leg has one authoritative observer. Only its counters count, so any number of pipes, lanes or other
 * observers on the leg cannot multiply the total, while distinct legs each contribute. An observation adds its
 * nonnegative difference to the previous one of the same generation. The first observation of a leg only
 * establishes a baseline unless it attests that the generation started at zero. A counter that falls within its
 * generation adds nothing and invalidates the leg's coverage; a reset must start a new generation, and the unmeasured
 * old tail or new head stays a gap. A leg is closed by a final cut or by {@link #finish}, which leaves a tail gap if
 * no final cut was observed. All methods are safe to call from any thread.
 */
public final class PhysicalLedger {
    /** A leg of the ledger and its observer; without a provider the leg has no physical coverage. */
    public record Leg(PhysicalLeg id, Optional<PhysicalProvider> provider) {
        public Leg {
            Objects.requireNonNull(id);
            Objects.requireNonNull(provider);
        }

        /** A leg whose traffic is charged but not observed. */
        public static Leg unobserved(PhysicalLeg id) { return new Leg(id, Optional.empty()); }

        /** A leg observed by {@code provider}. */
        public static Leg observed(PhysicalLeg id, PhysicalProvider provider) { return new Leg(id, Optional.of(provider)); }
    }

    /** The disposition of an observation or an observer exchange. */
    public enum Outcome {
        /** Committed. */
        ACCEPTED,
        /** The leg is unknown, or the observer is not its authoritative one: nothing changed. */
        NOT_AUTHORITATIVE,
        /** Stale, out of order, after the leg closed or after its final cut: nothing changed. */
        REJECTED,
        /** The counter fell within its generation: nothing was subtracted and the leg's coverage is invalid. */
        REGRESSION
    }

    private static final class State {
        private PhysicalProvider provider;
        private final PhysicalLeg id;
        private final List<Gap> gaps = new ArrayList<>();
        private boolean observed, cut, ended;
        private long at, generation, latest, known;

        private State(Leg leg) {
            id = leg.id();
            provider = leg.provider().orElse(null);
        }

        private Optional<PhysicalProvider> provider() { return Optional.ofNullable(provider); }

        private String observer() { return provider().map(PhysicalProvider::observer).orElse(""); }

        private void gap(Reason reason, String traffic) {
            var gap = new Gap(id, generation, observer(), reason, traffic);
            if (!gaps.contains(gap)) gaps.add(gap);
        }

        private void gap(Reason reason) { gap(reason, ""); }
    }

    private final Map<PhysicalLeg, State> legs = new LinkedHashMap<>();

    /** A ledger of the given legs, in the order its views list them; each leg has one observer at most. */
    public PhysicalLedger(List<Leg> legs) {
        if (legs.isEmpty()) throw new IllegalArgumentException("a physical ledger needs a leg");
        for (var leg : legs) {
            if (this.legs.putIfAbsent(leg.id(), new State(leg)) != null)
                throw new IllegalArgumentException("duplicate physical leg " + leg.id());
        }
    }

    /**
     * Commits a cumulative counter of the leg's authoritative observer.
     *
     * @throws NullPointerException if an argument is null
     */
    public synchronized Outcome observe(PhysicalLeg leg, String observer, PhysicalCounter sample) {
        var state = legs.get(leg);
        Objects.requireNonNull(observer);
        if (state == null || state.provider().filter(p -> p.observer().equals(observer)).isEmpty()) return Outcome.NOT_AUTHORITATIVE;
        boolean same = state.observed && sample.generation() == state.generation;
        if (state.ended || sample.generation() == 0
                || (state.observed && (Long.compareUnsigned(sample.generation(), state.generation) < 0 || sample.atNanos() - state.at < 0)))
            return Outcome.REJECTED;
        if (same && sample.bytes() < state.latest) {
            state.gap(Reason.COUNTER_REGRESSION);
            return Outcome.REGRESSION;
        }
        if (same && state.cut && sample.bytes() != state.latest) return Outcome.REJECTED;
        if (!same) {
            boolean restarting = state.observed;
            if (restarting && !state.cut) state.gap(Reason.TAIL);
            state.generation = sample.generation();
            state.latest = 0;
            state.cut = false;
            if (!sample.fromZero()) {
                state.latest = sample.bytes();
                if (restarting) state.gap(Reason.HEAD);
            }
        }
        sample.missingTraffic().forEach(traffic -> state.gap(Reason.MISSING_TRAFFIC, traffic));
        long delta = sample.bytes() - state.latest;
        if (overflows(state.known, delta)) state.gap(Reason.OVERFLOW);
        state.known = saturatingAdd(state.known, delta);
        state.latest = sample.bytes();
        state.at = sample.atNanos();
        state.cut |= sample.finalCut();
        state.observed = true;
        return Outcome.ACCEPTED;
    }

    /**
     * Makes {@code next.provider()} the leg's authoritative observer and opens a new counter segment whose baseline is
     * {@code baseline}; the old segment keeps its known bytes. Exact continuity needs the old observer's final cut at
     * the baseline's time with the same boundary, scope and classes: otherwise the exchange is an
     * {@link Reason#OBSERVER_CUT} gap. Observations of the old observer are then {@link Outcome#NOT_AUTHORITATIVE}.
     *
     * @throws IllegalArgumentException if {@code next} has no provider or the baseline's generation is 0
     */
    public synchronized Outcome replaceObserver(Leg next, PhysicalCounter baseline) {
        var provider = next.provider().orElseThrow(() -> new IllegalArgumentException("the new observer is needed"));
        if (baseline.generation() == 0) throw new IllegalArgumentException("the baseline needs a nonzero generation");
        var state = legs.get(next.id());
        if (state == null || state.ended || state.observer().equals(provider.observer())
                || (state.observed && baseline.atNanos() - state.at < 0)) return Outcome.REJECTED;
        var old = state.provider();
        boolean continuous = state.cut && state.at == baseline.atNanos() && old.map(p -> p.boundary().equals(provider.boundary())
                && p.scope().equals(provider.scope()) && p.classes().equals(provider.classes())).orElse(false);
        if (!continuous) state.gap(Reason.OBSERVER_CUT);
        state.provider = provider;
        state.at = baseline.atNanos();
        state.generation = baseline.generation();
        state.latest = baseline.bytes();
        state.cut = baseline.finalCut();
        state.observed = true;
        baseline.missingTraffic().forEach(traffic -> state.gap(Reason.MISSING_TRAFFIC, traffic));
        return Outcome.ACCEPTED;
    }

    /**
     * Closes the leg. Without a final cut its known bytes stay, with a {@link Reason#TAIL} gap for the traffic after
     * the last observation.
     *
     * @throws IllegalArgumentException if the leg is unknown
     */
    public synchronized void finish(PhysicalLeg leg) {
        var state = legs.get(leg);
        if (state == null) throw new IllegalArgumentException("unknown physical leg " + leg);
        if (state.observed && !state.cut) state.gap(Reason.TAIL);
        state.ended = true;
    }

    /** The coverage of all legs. */
    public synchronized PhysicalCoverage coverage() { return coverage(legs.values()); }

    /**
     * The coverage of one leg.
     *
     * @throws IllegalArgumentException if the leg is unknown
     */
    public synchronized PhysicalCoverage coverage(PhysicalLeg leg) {
        var state = legs.get(leg);
        if (state == null) throw new IllegalArgumentException("unknown physical leg " + leg);
        return coverage(List.of(state));
    }

    private static PhysicalCoverage coverage(Iterable<State> selected) {
        var gaps = new ArrayList<Gap>();
        var missing = new ArrayList<PhysicalLeg>();
        String scope = "", boundary = "";
        long known = 0;
        int counted = 0;
        boolean finalCut = true;
        for (var state : selected) {
            finalCut &= state.cut || state.ended;
            if (!state.observed) {
                missing.add(state.id);
                continue;
            }
            var provider = state.provider().orElseThrow();
            scope = counted == 0 ? provider.scope() : scope.equals(provider.scope()) ? scope : PhysicalCoverage.MIXED;
            boundary = counted == 0 ? provider.boundary()
                    : boundary.equals(provider.boundary()) ? boundary : PhysicalCoverage.MIXED;
            if (overflows(known, state.known))
                gaps.add(new Gap(state.id, state.generation, state.observer(), Reason.OVERFLOW, ""));
            known = saturatingAdd(known, state.known);
            counted++;
            gaps.addAll(state.gaps);
        }
        var precision = counted == 0 ? Precision.UNAVAILABLE
                : finalCut && gaps.isEmpty() && missing.isEmpty() ? Precision.EXACT : Precision.LOWER_BOUND;
        return new PhysicalCoverage(precision, scope, boundary, gaps, missing, known, counted, finalCut);
    }

    private static boolean overflows(long a, long b) { return a > Long.MAX_VALUE - b; }

    private static long saturatingAdd(long a, long b) { return overflows(a, b) ? Long.MAX_VALUE : a + b; }
}
