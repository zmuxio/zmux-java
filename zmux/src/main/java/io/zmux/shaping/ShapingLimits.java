package io.zmux.shaping;

import java.time.Duration;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Local restrictions on the installed policy; they only tighten. The local accounts are a name space of their own,
 * and each {@link Require} makes the units of its classes pay from one of them besides their charge.
 *
 * @param padding whether padding is allowed
 * @param pause whether added delay is allowed
 * @param injection whether active cover is allowed
 * @param maxAddedDelay a second bound on one unit's wait; null: none
 * @param accounts the local accounts by name: balances and windows, never gated
 * @param require the chains the local accounts add
 */
public record ShapingLimits(boolean padding, boolean pause, boolean injection, Duration maxAddedDelay,
                            Map<String, Account> accounts, List<Require> require) {
    private static final ShapingLimits DEFAULTS = new ShapingLimits(true, true, true, null, Map.of(), List.of());

    /**
     * Units of these classes also pay their whole increment from a local account.
     *
     * @param account the name of a local account
     * @param classes the classes it covers; empty: all four
     */
    public record Require(String account, Set<UnitClass> classes) {
        public Require {
            java.util.Objects.requireNonNull(account, "account");
            classes = classes == null || classes.isEmpty() ? Collections.unmodifiableSet(EnumSet.allOf(UnitClass.class))
                    : Collections.unmodifiableSet(EnumSet.copyOf(classes));
        }

        /** Every class pays from the account. */
        public Require(String account) { this(account, Set.of()); }
    }

    public ShapingLimits {
        if (maxAddedDelay != null && (maxAddedDelay.isNegative() || maxAddedDelay.compareTo(ShapingBudget.MAX_DELAY) > 0)) {
            throw new IllegalArgumentException("max_added_delay outside [0, 10^15] microseconds");
        }
        accounts = Collections.unmodifiableMap(new LinkedHashMap<>(accounts));
        require = List.copyOf(require);
        if (accounts.size() > ShapingBudget.MAX_NAMES) throw new IllegalArgumentException("more than 64 names");
        for (var entry : accounts.entrySet()) {
            ShapingBudget.checkName(entry.getKey());
            Account account = entry.getValue();
            if (account.kind() == Account.Kind.OPEN || account.gated()) {
                throw new IllegalArgumentException("local account is open or gated: " + entry.getKey());
            }
        }
        // An account appears at most once in what a unit pays under.
        var required = new java.util.HashMap<String, EnumSet<UnitClass>>();
        for (Require entry : require) {
            if (!accounts.containsKey(entry.account())) throw new IllegalArgumentException("undefined local account: " + entry.account());
            var classes = required.computeIfAbsent(entry.account(), name -> EnumSet.noneOf(UnitClass.class));
            for (UnitClass c : entry.classes()) {
                if (!classes.add(c)) throw new IllegalArgumentException("local account required twice for " + c + ": " + entry.account());
            }
        }
    }

    public static ShapingLimits defaults() { return DEFAULTS; }

    public ShapingLimits withPadding(boolean on) { return new ShapingLimits(on, pause, injection, maxAddedDelay, accounts, require); }
    public ShapingLimits withPause(boolean on) { return new ShapingLimits(padding, on, injection, maxAddedDelay, accounts, require); }
    public ShapingLimits withInjection(boolean on) { return new ShapingLimits(padding, pause, on, maxAddedDelay, accounts, require); }
    public ShapingLimits withMaxAddedDelay(Duration d) { return new ShapingLimits(padding, pause, injection, d, accounts, require); }

    /** These limits with one more local account that the units of classes must also pay from; no classes: all four. */
    public ShapingLimits withRequired(String name, Account account, UnitClass... classes) {
        var all = new LinkedHashMap<>(accounts);
        all.put(name, account);
        var chains = new java.util.ArrayList<>(require);
        chains.add(new Require(name, classes.length == 0 ? Set.of() : EnumSet.copyOf(List.of(classes))));
        return new ShapingLimits(padding, pause, injection, maxAddedDelay, all, chains);
    }

    /** The bound on one unit's wait under budget: the smaller of the two. */
    public Duration maxAddedDelay(ShapingBudget budget) {
        return maxAddedDelay != null && maxAddedDelay.compareTo(budget.maxAddedDelay()) < 0 ? maxAddedDelay : budget.maxAddedDelay();
    }
}
