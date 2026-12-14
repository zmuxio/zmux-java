package io.zmux;

import io.zmux.shaping.Account;
import io.zmux.shaping.AccountStats;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.ShapingStats;
import io.zmux.shaping.UnitClass;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Direction budgets in the shape of Lightweight, for tests: the accounts {@code ongoing}, {@code handshake} and {@code cover}. */
public final class TestBudgets {
    private TestBudgets() {}

    /** Lightweight with another window for records and datagrams and another bound on one wait. */
    public static ShapingBudget window(long seconds, int ppm, long floor, Duration delay) {
        var accounts = new LinkedHashMap<>(ShapingBudget.LIGHTWEIGHT.accounts());
        accounts.put("ongoing", Account.window(Account.Scope.DIRECTION, seconds, ppm, floor));
        return new ShapingBudget(delay, true, accounts, ShapingBudget.LIGHTWEIGHT.charges(), ShapingBudget.LIGHTWEIGHT.defaults());
    }

    /** Lightweight with a direction balance that pays cover; a cover increment also counts in the window. */
    public static ShapingBudget cover(long ceiling, long initial, long perMb, long perSec) {
        return cover(ShapingBudget.LIGHTWEIGHT, ceiling, initial, perMb, perSec);
    }

    /** base with a direction balance that pays cover; a cover increment also counts in the window. */
    public static ShapingBudget cover(ShapingBudget base, long ceiling, long initial, long perMb, long perSec) {
        var accounts = new LinkedHashMap<>(base.accounts());
        accounts.put("cover", Account.balance(Account.Scope.DIRECTION, ceiling, initial, perSec, perMb));
        var charges = new LinkedHashMap<>(base.charges());
        charges.put("cover", List.of(List.of("cover"), List.of("ongoing")));
        var defaults = new EnumMap<>(base.defaults());
        defaults.put(UnitClass.COVER, "cover");
        return new ShapingBudget(base.maxAddedDelay(), base.injection(), accounts, charges, defaults);
    }

    /** Lightweight with handshake messages paying from a direction balance instead of an open account. */
    public static ShapingBudget handshake(long ceiling) {
        var accounts = new LinkedHashMap<>(ShapingBudget.LIGHTWEIGHT.accounts());
        accounts.put("handshake", Account.balance(Account.Scope.DIRECTION, ceiling, ceiling, 0, 0));
        return new ShapingBudget(ShapingBudget.LIGHTWEIGHT.maxAddedDelay(), true, accounts, ShapingBudget.LIGHTWEIGHT.charges(),
                ShapingBudget.LIGHTWEIGHT.defaults());
    }

    /** The budget a shared vector writes: its members as the configuration format names them. */
    @SuppressWarnings("unchecked") // The fixture schema defines the shape of every object.
    public static ShapingBudget parse(Map<String, Object> fields) {
        var accounts = new LinkedHashMap<String, Account>();
        ((Map<String, Map<String, Object>>) fields.get("accounts")).forEach((name, a) -> {
            var scope = Account.Scope.valueOf(((String) a.get("scope")).toUpperCase(Locale.ROOT));
            accounts.put(name, switch ((String) a.get("kind")) {
                case "balance" -> Account.balance(scope, number(a, "ceiling"), number(a, "initial"), number(a, "per_sec"),
                        number(a, "per_mb")).withGated(Boolean.TRUE.equals(a.get("gated")));
                case "window" -> Account.window(scope, number(a, "window_seconds"), (int) number(a, "extra_bytes_ppm"),
                        number(a, "floor_bytes"));
                default -> Account.open(scope);
            });
        });
        var defaults = new EnumMap<UnitClass, String>(UnitClass.class);
        ((Map<String, String>) fields.getOrDefault("defaults", Map.of())).forEach((c, charge) ->
                defaults.put(UnitClass.valueOf(c.toUpperCase(Locale.ROOT)), charge));
        return new ShapingBudget(Duration.ofNanos(number(fields, "max_added_delay") * 1000),
                !Boolean.TRUE.equals(fields.get("no_injection")), accounts,
                (Map<String, List<List<String>>>) fields.getOrDefault("charges", Map.of()), defaults);
    }

    /** The members parse reads, of a budget in force. */
    public static Map<String, Object> fields(ShapingBudget budget) {
        var accounts = new HashMap<String, Object>();
        budget.accounts().forEach((name, a) -> {
            var f = new HashMap<String, Object>();
            f.put("scope", a.scope().name().toLowerCase(Locale.ROOT));
            f.put("kind", a.kind().name().toLowerCase(Locale.ROOT));
            switch (a.kind()) {
                case BALANCE -> {
                    f.put("ceiling", a.ceiling());
                    f.put("initial", a.initial());
                    f.put("per_mb", a.perMb());
                    f.put("per_sec", a.perSec());
                    if (a.gated()) f.put("gated", true);
                }
                case WINDOW -> {
                    f.put("window_seconds", a.windowSeconds());
                    f.put("extra_bytes_ppm", (long) a.extraBytesPpm());
                    f.put("floor_bytes", a.floorBytes());
                }
                case OPEN -> { }
            }
            accounts.put(name, f);
        });
        var defaults = new HashMap<String, Object>();
        budget.defaults().forEach((c, charge) -> defaults.put(c.name().toLowerCase(Locale.ROOT), charge));
        return Map.of("max_added_delay", budget.maxAddedDelay().toNanos() / 1000, "accounts", accounts,
                "charges", budget.charges(), "defaults", defaults);
    }

    /** Every account's readings under the names the shared vectors use. */
    public static Map<String, Object> readings(Map<String, AccountStats> stats) {
        var all = new HashMap<String, Object>();
        stats.forEach((name, s) -> {
            var f = new HashMap<String, Object>(Map.of("credited_bytes", s.creditedBytes(), "released_bytes", s.releasedBytes(),
                    "expired_bytes", s.expiredBytes(), "void_bytes", s.voidBytes(), "reserved_bytes", s.reservedBytes(),
                    "consumed_bytes", s.consumedBytes(), "unresolved_bytes", s.unresolvedBytes(), "short_bytes", s.shortBytes()));
            s.balance().ifPresent(n -> f.put("balance", n));
            s.left().ifPresent(n -> f.put("left", n));
            s.baselineBytes().ifPresent(n -> f.put("baseline_bytes", n));
            s.windowBytes().ifPresent(n -> f.put("window_bytes", n));
            all.put(name, f);
        });
        return all;
    }

    private static long number(Map<String, Object> fields, String key) {
        return ((Number) fields.getOrDefault(key, 0L)).longValue();
    }

    /** The readings of one account of the budget; all zero when the session has none of this name. */
    public static AccountStats account(ShapingStats stats, String name) {
        AccountStats account = stats.accounts().get(name);
        if (account != null) return account;
        var none = java.util.OptionalLong.empty();
        return new AccountStats(none, none, 0, 0, 0, 0, 0, 0, 0, 0, none, none);
    }

    /** base with a gated direction balance the shaper releases into, ahead of the window in every chain through it. */
    public static ShapingBudget burst(ShapingBudget base, long ceiling, long initial) {
        var accounts = new LinkedHashMap<>(base.accounts());
        accounts.put("burst", Account.balance(Account.Scope.DIRECTION, ceiling, initial, 0, 0).withGated(true));
        var charges = new LinkedHashMap<String, List<List<String>>>();
        base.charges().forEach((name, chains) -> charges.put(name, chains.stream()
                .map(chain -> chain.contains("ongoing") ? List.of("burst", "ongoing") : chain).toList()));
        return new ShapingBudget(base.maxAddedDelay(), base.injection(), accounts, charges, base.defaults());
    }

    /** The bytes the account has paid or holds for units in flight. */
    public static long spent(ShapingStats stats, String name) {
        AccountStats a = account(stats, name);
        return a.reservedBytes() + a.consumedBytes() + a.unresolvedBytes();
    }

    /** What the account can pay now; 0 without one. */
    public static long left(ShapingStats stats, String name) { return account(stats, name).left().orElse(0); }
}
