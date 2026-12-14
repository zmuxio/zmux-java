package io.zmux.shaping;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What the installed policy may add to one send direction: named accounts, named charges and the default charge of
 * each unit class. A charge is one or more chains of account names; every chain pays the whole increment, its
 * accounts in order. A class without a default charge has no optional bytes.
 *
 * @param maxAddedDelay the most one unit waits for shaping
 * @param injection whether active cover is allowed
 * @param accounts the accounts by name, at most 64
 * @param charges the chains of each charge by name, at most 64
 * @param defaults the charge of a unit that names none, by class
 */
public record ShapingBudget(Duration maxAddedDelay, boolean injection, Map<String, Account> accounts,
                            Map<String, List<List<String>>> charges, Map<UnitClass, String> defaults) {
    /** The most accounts and the most charges of one budget. */
    public static final int MAX_NAMES = 64;
    /** The largest {@link #maxAddedDelay}. */
    public static final Duration MAX_DELAY = Duration.ofSeconds(1_000_000_000L);

    /**
     * The budget of a direction that enables shaping without one: a 10 s window of 50,000 ppm over a 540 B floor for
     * records and datagrams, an open account for handshake messages, no charge for cover and 2 ms of delay.
     */
    public static final ShapingBudget LIGHTWEIGHT = new ShapingBudget(Duration.ofMillis(2), true,
            ordered("ongoing", Account.window(Account.Scope.DIRECTION, 10, 50_000, 540),
                    "handshake", Account.open(Account.Scope.DIRECTION)),
            ordered("ongoing", List.of(List.of("ongoing")), "handshake", List.of(List.of("handshake"))),
            Map.of(UnitClass.RECORD, "ongoing", UnitClass.DATAGRAM, "ongoing", UnitClass.HANDSHAKE, "handshake"));

    public ShapingBudget {
        if (maxAddedDelay == null || maxAddedDelay.isNegative() || maxAddedDelay.compareTo(MAX_DELAY) > 0) {
            throw new IllegalArgumentException("max_added_delay outside [0, 10^15] microseconds");
        }
        accounts = Collections.unmodifiableMap(new LinkedHashMap<>(accounts));
        var copy = new LinkedHashMap<String, List<List<String>>>();
        charges.forEach((name, chains) -> {
            var list = new ArrayList<List<String>>();
            for (var chain : chains) list.add(List.copyOf(chain));
            copy.put(name, List.copyOf(list));
        });
        charges = Collections.unmodifiableMap(copy);
        defaults = Collections.unmodifiableMap(defaults.isEmpty() ? Map.of() : new EnumMap<>(defaults));
        if (accounts.size() > MAX_NAMES || charges.size() > MAX_NAMES) throw new IllegalArgumentException("more than 64 names");
        accounts.keySet().forEach(ShapingBudget::checkName);
        for (var charge : charges.entrySet()) {
            validateCharge(charge, accounts);
        }
        for (String name : defaults.values()) {
            if (!charges.containsKey(name)) throw new IllegalArgumentException("undefined charge: " + name);
        }
    }

    private static void validateCharge(Map.Entry<String, List<List<String>>> charge, Map<String, Account> accounts) {
        checkName(charge.getKey());
        if (charge.getValue().isEmpty()) throw new IllegalArgumentException("charge without a chain: " + charge.getKey());
        var seen = new HashSet<String>();
        for (var chain : charge.getValue()) {
            if (chain.isEmpty()) throw new IllegalArgumentException("empty chain: " + charge.getKey());
            for (String name : chain) {
                Account account = accounts.get(name);
                if (account == null) throw new IllegalArgumentException("undefined account: " + name);
                if (!seen.add(name)) throw new IllegalArgumentException("account twice in a charge: " + name);
                if (account.kind() == Account.Kind.OPEN && chain.size() != 1) {
                    throw new IllegalArgumentException("open account shares a chain: " + name);
                }
            }
        }
    }

    /** This budget with active cover allowed or not. */
    public ShapingBudget withInjection(boolean on) { return new ShapingBudget(maxAddedDelay, on, accounts, charges, defaults); }

    /** This budget with another bound on a unit's wait. */
    public ShapingBudget withMaxAddedDelay(Duration d) { return new ShapingBudget(d, injection, accounts, charges, defaults); }

    /** Whether name can name an account or a charge. */
    public static boolean validName(String name) {
        if (name == null || name.isEmpty() || name.length() > 32) return false;
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            boolean letter = c >= 'a' && c <= 'z';
            if (!letter && (i == 0 || !((c >= '0' && c <= '9') || c == '_' || c == '-'))) return false;
        }
        return true;
    }

    static void checkName(String name) {
        if (!validName(name)) throw new IllegalArgumentException("invalid name: " + name);
    }

    private static <V> Map<String, V> ordered(String first, V a, String second, V b) {
        var map = new LinkedHashMap<String, V>();
        map.put(first, a);
        map.put(second, b);
        return map;
    }
}
