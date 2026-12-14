package io.zmux.shaping.machine;

import static io.zmux.shaping.machine.DefinitionException.Category.*;

import io.zmux.internal.util.Seq;
import io.zmux.shaping.Account;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.CoverIntent.Placement;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.UnitClass;
import io.zmux.shaping.machine.Definition.*;
import io.zmux.internal.json.JsonReader;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Reads the JSON forms strictly: unknown and duplicate members are errors, names and enumerated values are
 * case-sensitive, null is absent, and every number is an integer in the integer form.
 */
final class DefinitionJson {
    private DefinitionJson() {}

    static final long P53 = 1L << 53;

    /** The range of a kind of number. */
    enum Family {
        LENGTH(0, Integer.MAX_VALUE), TIME(0, 1_000_000_000_000_000L), PPM(0, 1_000_000), WEIGHT(0, 0xFFFFFFFFL),
        COUNTER(0, P53), RATE(0, 1L << 43), POOL_COUNT(1, P53);

        final long lo, hi;
        Family(long lo, long hi) { this.lo = lo; this.hi = hi; }
    }

    static final Set<Scope> ANY_SCOPE = Set.of(Scope.EACH, Scope.PIPE, Scope.SHARED), NO_PIPE = Set.of(Scope.EACH, Scope.SHARED);

    /** Parses JSON text: objects as maps, arrays as lists, integers as Long or BigInteger, other numbers as Double. */
    static Object parse(String json) throws DefinitionException {
        return new Parser(json).read();
    }

    static DefinitionException err(DefinitionException.Category c, String what) {
        return new DefinitionException(c, what);
    }

    /** o with its null members left out, after failing on a member not in names. */
    static Map<String, Object> members(Object x, Set<String> names, String what) throws DefinitionException {
        if (!(x instanceof Map<?, ?> m)) throw err(TYPE, what);
        Map<String, Object> out = new LinkedHashMap<>();
        for (var e : m.entrySet()) {
            String k = (String) e.getKey();
            if (!names.contains(k)) throw err(UNKNOWN_MEMBER, what + "." + k);
            if (e.getValue() != null) out.put(k, e.getValue());
        }
        return out;
    }

    static Object required(Map<String, Object> d, String k, String what) throws DefinitionException {
        Object v = d.get(k);
        if (v == null) throw err(TYPE, what + "." + k);
        return v;
    }

    static boolean isInteger(Object x) { return x instanceof Long || x instanceof BigInteger; }

    /** An integer as a long; beyond a long, the nearest long, which every range refuses. */
    static long integer(Object x, String what) throws DefinitionException {
        if (x instanceof Long l) return l;
        if (x instanceof BigInteger b) return b.signum() < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        throw err(TYPE, what);
    }

    static List<?> list(Object x, String what) throws DefinitionException {
        if (x instanceof List<?> l) return l;
        throw err(TYPE, what);
    }

    private static <E extends Enum<E>> E named(Class<E> type, Object x, String what) throws DefinitionException {
        if (x instanceof String s && s.equals(s.toLowerCase(Locale.ROOT))) {
            try {
                return Enum.valueOf(type, s.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw err(TYPE, what + " " + s);
            }
        }
        throw err(TYPE, what);
    }

    /**
     * What reading one candidate uses: its table sources, each read once at its first reference and shared by the
     * references, and its counters and timers against the bound.
     */
    static final class Tables {
        private final Map<String, Object> raw;
        private final SizeLimits limits;
        private final Map<String, Segments> parsed = new java.util.HashMap<>();
        /** The charges and accounts the candidate names. */
        final Names names = new Names();
        private long slots;

        Tables(Map<String, Object> raw, SizeLimits limits) {
            this.raw = raw;
            this.limits = limits;
        }

        private Segments named(String name, String what) throws DefinitionException {
            Segments s = parsed.get(name);
            if (s != null) return s;
            Object t = raw.get(name);
            if (t == null) throw err(TABLE, name);
            s = Segments.of(segments(t, what));
            parsed.put(name, s);
            return s;
        }

        /** Counts a machine's slots before anything is allocated for them. */
        void useSlots(long n) throws DefinitionException {
            slots += n;
            if (limits.slotsOver(slots)) throw err(LIMIT, slots + " counters and timers");
        }
    }

    /** A checked list of segments with its bounds over every segment, those of weight 0 included; read only. */
    private record Segments(long[] flat, long lo, long hi) {
        static Segments of(long[] flat) {
            long lo = Long.MAX_VALUE, hi = 0;
            for (int i = 0; i < flat.length; i += 3) {
                lo = Math.min(lo, flat[i + 1]);
                hi = Math.max(hi, flat[i + 2]);
            }
            return new Segments(flat, lo, hi);
        }
    }

    /** A table's segments, checked. */
    static long[] segments(Object t, String what) throws DefinitionException {
        if (!(t instanceof List<?> l) || l.isEmpty()) throw err(TYPE, what + ": segments");
        long[] out = new long[3 * l.size()];
        long total = 0;
        for (int i = 0; i < l.size(); i++) {
            if (!(l.get(i) instanceof List<?> s) || s.size() != 3 || !isInteger(Seq.first(s)) || !isInteger(s.get(1)) || !isInteger(s.get(2))) {
                throw err(TYPE, what + ": segment");
            }
            long w = integer(Seq.first(s), what), lo = integer(s.get(1), what), hi = integer(s.get(2), what);
            if (w < 0 || w > 0xFFFFFFFFL || lo < 0 || lo > hi || hi > P53) throw err(RANGE, what + ": segment " + s);
            out[3 * i] = w;
            out[3 * i + 1] = lo;
            out[3 * i + 2] = hi;
            total += w;
        }
        if (total == 0) throw err(RANGE, what + ": total weight 0");
        return out;
    }

    static Value value(Object x, Family f, Tables tables, Set<Scope> scopes, String what) throws DefinitionException {
        if (isInteger(x)) {
            long v = integer(x, what);
            if (v < f.lo || v > f.hi) throw err(RANGE, what + ": " + x);
            return new Value(new long[] {1, v, v}, Scope.EACH, v);
        }
        if (!(x instanceof Map<?, ?>)) throw err(TYPE, what);
        Map<String, Object> d = members(x, Set.of("t", "scope"), what);
        Object t = required(d, "t", what);
        Scope scope = Scope.EACH;
        if (d.containsKey("scope")) scope = named(Scope.class, d.get("scope"), what + ": scope");
        if (!scopes.contains(scope)) throw err(SCOPE, what + ": " + d.get("scope"));
        Segments segs = t instanceof String name ? tables.named(name, what) : Segments.of(segments(t, what));
        if (segs.lo < f.lo || segs.hi > f.hi) throw err(RANGE, what + ": [" + segs.lo + "," + segs.hi + "]");
        return new Value(segs.flat, scope, segs.lo);
    }

    private static Value optional(Map<String, Object> d, String k, Family f, Tables tables) throws DefinitionException {
        return d.containsKey(k) ? value(d.get(k), f, tables, ANY_SCOPE, k) : null;
    }

    /** The tables of a root object: an object, read lazily. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> tableSources(Object x) throws DefinitionException {
        if (x == null) return Map.of();
        if (x instanceof Map<?, ?> m) return (Map<String, Object>) m;
        throw err(TYPE, "tables");
    }

    static Definition definition(Object root, SizeLimits limits) throws DefinitionException {
        return definition(root, limits, Set.of());
    }

    static Definition definition(Object root, SizeLimits limits, Set<Trigger> coverLayoutEntries) throws DefinitionException {
        Map<String, Object> d = members(root, Set.of("machines", "tables", "include_control"), "definition");
        return machines(d.get("machines"), new Tables(tableSources(d.get("tables")), limits), flag(d, "include_control"), coverLayoutEntries);
    }

    static Definition machines(Object raw, Tables tables, boolean includeControl) throws DefinitionException {
        return machines(raw, tables, includeControl, Set.of());
    }

    private static Definition machines(Object raw, Tables tables, boolean includeControl,
                                       Set<Trigger> coverLayoutEntries) throws DefinitionException {
        List<?> l = list(raw, "machines");
        if (l.isEmpty()) throw err(TYPE, "machines");
        List<Machine> ms = new ArrayList<>();
        for (Object m : l) ms.add(machine(m, tables));
        Structure.validate(ms, coverLayoutEntries);
        return new Definition(ms, includeControl, tables.names);
    }

    private static int count(Object x, String what) throws DefinitionException {
        if (x == null) return 0;
        if (!isInteger(x)) throw err(TYPE, what);
        long v = integer(x, what);
        if (v < 0 || v > Integer.MAX_VALUE) throw err(TYPE, what);
        return (int) v;
    }

    private static Machine machine(Object x, Tables tables) throws DefinitionException {
        Map<String, Object> d = members(x, Set.of("start", "counters", "timers", "states"), "machine");
        Object startRaw = required(d, "start", "machine");
        List<?> raw = list(required(d, "states", "machine"), "states");
        int start = count(startRaw, "machine start"), nc = count(d.get("counters"), "counters"), nt = count(d.get("timers"), "timers");
        tables.useSlots((long) nc + nt);
        if (raw.isEmpty()) throw err(TYPE, "states");
        int n = raw.size();
        if (start >= n) throw err(REFERENCE, "start");
        List<State> states = new ArrayList<>(n);
        for (Object s : raw) states.add(state(s, tables, n, nc, nt));
        return new Machine(start, nc, nt, List.copyOf(states));
    }

    private static State state(Object x, Tables tables, int n, int nc, int nt) throws DefinitionException {
        Map<String, Object> d = members(x, Set.of("record", "datagram", "enter", "next"), "state");
        RecordRule record = d.containsKey("record") ? unit(d.get("record"), tables, true) : null;
        RecordRule datagram = d.containsKey("datagram") ? unit(d.get("datagram"), tables, false) : null;
        List<Action> enter = new ArrayList<>();
        if (d.containsKey("enter")) for (Object a : list(d.get("enter"), "enter")) enter.add(action(a, tables, nc, nt));
        List<Transition> next = new ArrayList<>();
        if (d.containsKey("next")) for (Object t : list(d.get("next"), "next")) next.add(transition(t, tables, n, nc, nt));
        return new State(record, datagram, List.copyOf(enter), List.copyOf(next));
    }

    private static RecordRule unit(Object x, Tables tables, boolean reliable) throws DefinitionException {
        Map<String, Object> r = members(x, reliable ? Set.of("target", "max_len", "pad_to", "pad_multiple", "pad", "delay", "flush", "charge")
                : Set.of("target", "pad_to", "pad_multiple", "pad", "delay", "charge"), reliable ? "record" : "datagram");
        if (r.containsKey("target") && (r.containsKey("max_len") || r.containsKey("pad_to"))) throw err(CONFLICT, "target with max_len or pad_to");
        return new RecordRule(optional(r, "target", Family.LENGTH, tables), optional(r, "max_len", Family.LENGTH, tables),
                optional(r, "pad_to", Family.LENGTH, tables), optional(r, "pad_multiple", Family.LENGTH, tables),
                optional(r, "pad", Family.LENGTH, tables), optional(r, "delay", Family.TIME, tables),
                mark(r, "flush"), charge(r, tables));
    }

    /** A name of an account or a charge. */
    static String name(Object x, String what) throws DefinitionException {
        if (x instanceof String s && ShapingBudget.validName(s)) return s;
        throw err(TYPE, what);
    }

    /** The index of the charge a plan or an inject names; -1 without one. */
    static int charge(Map<String, Object> d, Tables tables) throws DefinitionException {
        return d.containsKey("charge") ? tables.names.charge(name(d.get("charge"), "charge")) : -1;
    }

    private static int account(Map<String, Object> d, Tables tables, int use, String what) throws DefinitionException {
        return tables.names.account(name(required(d, "account", what), what + ".account"), use);
    }

    /** A boolean member of a plan; absent: false. */
    private static boolean mark(Map<String, Object> plan, String key) throws DefinitionException {
        if (!plan.containsKey(key)) return false;
        if (!(plan.get(key) instanceof Boolean b)) throw err(TYPE, key);
        return b;
    }

    private static int slot(Map<String, Object> d, int limit, String what) throws DefinitionException {
        Object s = d.get("slot");
        if (!isInteger(s)) throw err(TYPE, what + ".slot");
        long v = integer(s, what);
        if (v < 0 || v >= limit) throw err(REFERENCE, what + ".slot");
        return (int) v;
    }

    private static boolean cancel(Map<String, Object> d) throws DefinitionException {
        if (!d.containsKey("cancel")) return false;
        if (!Boolean.TRUE.equals(d.get("cancel"))) throw err(TYPE, "cancel");
        return true;
    }

    private static Value req(Map<String, Object> d, String k, Family f, Tables tables, String what) throws DefinitionException {
        return value(required(d, k, what), f, tables, ANY_SCOPE, k);
    }

    private static Action action(Object x, Tables tables, int nc, int nt) throws DefinitionException {
        if (!(x instanceof Map<?, ?> raw)) throw err(TYPE, "action");
        Op op = named(Op.class, raw.get("op"), "op");
        String id = op.name().toLowerCase(Locale.ROOT);
        return switch (op) {
            case INJECT -> {
                Map<String, Object> d = members(x, Set.of("op", "cancel", "after", "len", "to", "place", "charge"), id);
                if (cancel(d)) {
                    if (d.size() != 2) throw err(UNKNOWN_MEMBER, "inject cancel");
                    yield new Action(op, true, -1, null, null, null, null, null);
                }
                Value after = value(d.getOrDefault("after", 0L), Family.TIME, tables, ANY_SCOPE, "after");
                if (d.containsKey("len") == d.containsKey("to")) throw err(CONFLICT, "inject len or to");
                Placement place = d.containsKey("place") ? named(Placement.class, d.get("place"), "place")
                        : Placement.MERGE_OPPORTUNISTIC;
                yield new Action(op, false, -1, after, optional(d, "len", Family.LENGTH, tables), null, null, null,
                        optional(d, "to", Family.COUNTER, tables), place, charge(d, tables), null);
            }
            case PAUSE -> {
                Map<String, Object> d = members(x, Set.of("op", "after"), id);
                yield new Action(op, false, -1, req(d, "after", Family.TIME, tables, id), null, null, null, null);
            }
            case RATE -> {
                Map<String, Object> d = members(x, Set.of("op", "rate", "burst"), id);
                yield new Action(op, false, -1, null, null, req(d, "rate", Family.RATE, tables, id), optional(d, "burst", Family.LENGTH, tables), null);
            }
            case TIMER -> {
                Map<String, Object> d = members(x, Set.of("op", "slot", "cancel", "after"), id);
                int s = slot(d, nt, id);
                if (cancel(d)) {
                    if (d.containsKey("after")) throw err(UNKNOWN_MEMBER, "timer cancel");
                    yield new Action(op, true, s, null, null, null, null, null);
                }
                yield new Action(op, false, s, req(d, "after", Family.TIME, tables, id), null, null, null, null);
            }
            case SET, ADD, SUB -> {
                Map<String, Object> d = members(x, Set.of("op", "slot", "value"), id);
                yield new Action(op, false, slot(d, nc, id), null, null, null, null, req(d, "value", Family.COUNTER, tables, id));
            }
            case WEIGHT -> {
                Map<String, Object> d = members(x, Set.of("op", "value"), id);
                yield new Action(op, false, -1, null, null, null, null, req(d, "value", Family.WEIGHT, tables, id));
            }
            case RELEASE -> {
                Map<String, Object> d = members(x, Set.of("op", "account", "len", "for"), id);
                int account = account(d, tables, Names.RELEASED, id);
                Value len = req(d, "len", Family.COUNTER, tables, id);
                yield new Action(op, false, -1, null, len, null, null, null, null, Placement.MERGE_OPPORTUNISTIC, account,
                        req(d, "for", Family.TIME, tables, id));
            }
            case CREDIT -> {
                Map<String, Object> d = members(x, Set.of("op", "account", "len", "to"), id);
                int account = account(d, tables, Names.CREDITED, id);
                if (d.containsKey("len") == d.containsKey("to")) throw err(CONFLICT, "credit len or to");
                yield new Action(op, false, -1, null, optional(d, "len", Family.COUNTER, tables), null, null, null,
                        optional(d, "to", Family.COUNTER, tables), Placement.MERGE_OPPORTUNISTIC, account, null);
            }
            default -> {
                members(x, Set.of("op"), id);
                yield new Action(op, false, -1, null, null, null, null, null);
            }
        };
    }

    private static Transition transition(Object x, Tables tables, int n, int nc, int nt) throws DefinitionException {
        Map<String, Object> d = members(x, Set.of("on", "slot", "to", "if", "prob"), "transition");
        Object onRaw = required(d, "on", "transition"), toRaw = required(d, "to", "transition");
        if (!isInteger(toRaw)) throw err(TYPE, "to");
        long to = integer(toRaw, "to");
        if (to < 0 || to >= n) throw err(REFERENCE, "to");
        Trigger on = named(Trigger.class, onRaw, "on");
        int slot = -1;
        if (on == Trigger.TIMER || on == Trigger.ZERO) slot = slot(d, on == Trigger.TIMER ? nt : nc, onRaw.toString());
        else if (d.containsKey("slot")) throw err(UNKNOWN_MEMBER, "slot");
        Cond cond = null;
        if (d.containsKey("if")) {
            Map<String, Object> c = members(d.get("if"), Set.of("what", "slot", "account", "cmp", "value"), "if");
            Quantity what = named(Quantity.class, required(c, "what", "if"), "if.what");
            int s = -1, account = -1;
            if (what == Quantity.COUNTER) s = slot(c, nc, "if");
            else if (c.containsKey("slot")) throw err(UNKNOWN_MEMBER, "if.slot");
            if (what.ofAccount()) account = account(c, tables, Names.READ, "if");
            else if (c.containsKey("account")) throw err(UNKNOWN_MEMBER, "if.account");
            Comparison cmp = named(Comparison.class, required(c, "cmp", "if"), "if.cmp");
            cond = new Cond(what, s, account, cmp, req(c, "value", Family.COUNTER, tables, "if"));
        }
        return new Transition(on, slot, (int) to, cond, optional(d, "prob", Family.PPM, tables));
    }

    /** The edges of these triggers and of restarts, by state. */
    static int[][] graph(Machine m, Set<Trigger> ons) {
        List<State> states = m.states();
        int[][] adj = new int[states.size()][];
        for (int i = 0; i < adj.length; i++) {
            State st = states.get(i);
            int[] to = new int[st.next().size() + 1];
            int n = 0;
            for (Transition t : st.next()) if (ons.contains(t.on())) to[n++] = t.to();
            for (Action a : st.enter()) {
                if (a.op() == Op.RESTART) { to[n++] = m.start(); break; }
            }
            adj[i] = java.util.Arrays.copyOf(to, n);
        }
        return adj;
    }

    private static final Set<Scope> SESSION_SCOPE = Set.of(Scope.SESSION);
    private static final List<String> BALANCE_FIELDS = List.of("ceiling", "initial", "per_mb", "per_sec");
    private static final Set<String> BALANCE = Set.of("scope", "kind", "ceiling", "initial", "per_mb", "per_sec", "gated"),
            LOCAL_BALANCE = Set.of("scope", "kind", "ceiling", "initial", "per_mb", "per_sec"),
            WINDOW = Set.of("scope", "kind", "window_seconds", "extra_bytes_ppm", "floor_bytes"), OPEN = Set.of("scope", "kind");

    /**
     * An account before a session draws it: a window or an open account is fixed, and a balance holds the values of
     * ceiling, initial, per_mb and per_sec, in the order a session draws them.
     */
    record AccountSpec(Account.Scope scope, Account.Kind kind, boolean gated, Value[] balance, Account fixed) {
        Account draw(Sampler sampler) {
            if (fixed != null) return fixed;
            long ceiling = value(sampler, balance[0]), initial = value(sampler, balance[1]);
            long perMb = value(sampler, balance[2]), perSec = value(sampler, balance[3]);
            return Account.balance(scope, ceiling, initial, perSec, perMb).withGated(gated);
        }

        /** Without a sampler, the least value: enough to read an account's scope and kind. */
        private static long value(Sampler sampler, Value value) {
            if (value == null) return 0;
            return sampler == null ? value.lower() : sampler.draw(value.segments);
        }
    }

    /** The members of an object whose names are those of accounts or charges; null members are absent. */
    private static Map<String, Object> byName(Object x, String what) throws DefinitionException {
        if (!(x instanceof Map<?, ?> raw)) throw err(TYPE, what);
        Map<String, Object> out = new LinkedHashMap<>();
        for (var e : raw.entrySet()) {
            String name = name(e.getKey(), what);
            if (e.getValue() != null) out.put(name, e.getValue());
        }
        if (out.size() > ShapingBudget.MAX_NAMES) throw err(LIMIT, what + ": more than " + ShapingBudget.MAX_NAMES);
        return out;
    }

    /** One account; tables is null for a local account, whose numbers are constants and which is never open or gated. */
    private static AccountSpec account(Object x, Tables tables) throws DefinitionException {
        if (!(x instanceof Map<?, ?> raw)) throw err(TYPE, "account");
        Account.Scope scope = named(Account.Scope.class, raw.get("scope"), "account.scope");
        Account.Kind kind = named(Account.Kind.class, raw.get("kind"), "account.kind");
        boolean local = tables == null;
        return switch (kind) {
            case OPEN -> {
                if (local) throw err(TYPE, "local account is open");
                members(x, OPEN, "account");
                yield new AccountSpec(scope, kind, false, null, Account.open(scope));
            }
            case WINDOW -> {
                Map<String, Object> d = members(x, WINDOW, "account");
                long seconds = constant(d, "window_seconds", 1, 0xffff_ffffL);
                long ppm = constant(d, "extra_bytes_ppm", 0, 1_000_000);
                long floor = constant(d, "floor_bytes", 0, Account.MAX_BYTES);
                yield new AccountSpec(scope, kind, false, null, Account.window(scope, seconds, (int) ppm, floor));
            }
            case BALANCE -> {
                Map<String, Object> d = members(x, local ? LOCAL_BALANCE : BALANCE, "account");
                required(d, "ceiling", "account");
                Value[] values = new Value[BALANCE_FIELDS.size()];
                for (int i = 0; i < values.length; i++) {
                    String key = BALANCE_FIELDS.get(i);
                    Family family = i < 2 ? Family.COUNTER : Family.RATE;
                    if (!d.containsKey(key)) continue;
                    if (local) {
                        long n = constant(d, key, family.lo, family.hi);
                        values[i] = new Value(new long[] {1, n, n}, Scope.SESSION, n);
                    } else {
                        values[i] = value(d.get(key), family, tables, SESSION_SCOPE, key);
                    }
                }
                if (values[1] != null && values[1].reachableUpper() > values[0].reachableLower()) throw err(RANGE, "initial exceeds ceiling");
                yield new AccountSpec(scope, kind, flag(d, "gated"), values, null);
            }
        };
    }

    private static TreeMap<String, AccountSpec> accounts(Object x, Tables tables) throws DefinitionException {
        // A session draws the accounts in the byte order of their names, which are ASCII.
        var out = new TreeMap<String, AccountSpec>();
        for (var e : byName(x, "accounts").entrySet()) out.put(e.getKey(), account(e.getValue(), tables));
        return out;
    }

    private static Map<String, List<List<String>>> charges(Object x, Map<String, AccountSpec> accounts) throws DefinitionException {
        var out = new LinkedHashMap<String, List<List<String>>>();
        for (var e : byName(x, "charges").entrySet()) {
            out.put(e.getKey(), charge(e.getValue(), accounts));
        }
        return out;
    }

    private static List<List<String>> charge(Object value, Map<String, AccountSpec> accounts) throws DefinitionException {
        List<?> raw = list(value, "charge");
        if (raw.isEmpty()) throw err(TYPE, "charge without a chain");
        var chains = new ArrayList<List<String>>();
        var seen = new java.util.HashSet<String>();
        for (Object c : raw) {
            List<?> chain = list(c, "chain");
            if (chain.isEmpty()) throw err(TYPE, "empty chain");
            var names = new ArrayList<String>();
            for (Object n : chain) names.add(name(n, "chain"));
            for (String n : names) {
                AccountSpec account = accounts.get(n);
                if (account == null) throw err(REFERENCE, "undefined account: " + n);
                if (!seen.add(n)) throw err(CONFLICT, "account twice in a charge: " + n);
                if (account.kind() == Account.Kind.OPEN && names.size() != 1) throw err(CONFLICT, "open account shares a chain: " + n);
            }
            chains.add(List.copyOf(names));
        }
        return List.copyOf(chains);
    }

    private static final Set<String> CLASSES = Set.of("record", "datagram", "cover", "handshake");

    static Budget budget(Object x, Tables tables) throws DefinitionException {
        Map<String, Object> d = members(x, Set.of("max_added_delay", "accounts", "charges", "defaults", "no_injection"), "budget");
        long delay = bounded(d, "max_added_delay", Family.TIME);
        var accounts = accounts(required(d, "accounts", "budget"), tables);
        var charges = charges(required(d, "charges", "budget"), accounts);
        var defaults = new java.util.EnumMap<UnitClass, String>(UnitClass.class);
        for (var e : members(required(d, "defaults", "budget"), CLASSES, "defaults").entrySet()) {
            String charge = name(e.getValue(), "defaults." + e.getKey());
            if (!charges.containsKey(charge)) throw err(REFERENCE, "undefined charge: " + charge);
            defaults.put(named(UnitClass.class, e.getKey(), "defaults"), charge);
        }
        return new Budget(delay, !flag(d, "no_injection"), accounts, charges, defaults);
    }

    /** A direction budget before a session draws it. */
    record Budget(long delayMicros, boolean injection, TreeMap<String, AccountSpec> accounts,
                  Map<String, List<List<String>>> charges, Map<UnitClass, String> defaults) {
        /** One session's budget; without a sampler every balance takes its least values. */
        ShapingBudget draw(Sampler s) {
            var drawn = new LinkedHashMap<String, Account>();
            accounts.forEach((name, account) -> drawn.put(name, account.draw(s)));
            return new ShapingBudget(Duration.ofNanos(delayMicros * 1000), injection, drawn, charges, defaults);
        }
    }

    static ShapingLimits limits(Object x) throws DefinitionException {
        Map<String, Object> d = members(x, Set.of("accounts", "require", "max_added_delay", "no_padding", "no_pause", "no_injection"), "limits");
        var accounts = new LinkedHashMap<String, Account>();
        if (d.containsKey("accounts")) accounts(d.get("accounts"), null).forEach((name, account) -> accounts.put(name, account.draw(null)));
        var require = new ArrayList<ShapingLimits.Require>();
        if (d.containsKey("require")) {
            for (Object entry : list(d.get("require"), "require")) {
                Map<String, Object> r = members(entry, Set.of("account", "classes"), "require");
                String account = name(required(r, "account", "require"), "require.account");
                if (!accounts.containsKey(account)) throw err(REFERENCE, "undefined local account: " + account);
                var classes = java.util.EnumSet.noneOf(UnitClass.class);
                if (r.containsKey("classes")) {
                    List<?> raw = list(r.get("classes"), "classes");
                    if (raw.isEmpty()) throw err(TYPE, "classes");
                    for (Object c : raw) {
                        var unit = named(UnitClass.class, c, "classes");
                        if (!classes.add(unit)) throw err(CONFLICT, "local account required twice for " + unit + ": " + account);
                    }
                }
                require.add(new ShapingLimits.Require(account, classes));
            }
        }
        Duration delay = d.containsKey("max_added_delay") ? Duration.ofNanos(bounded(d, "max_added_delay", Family.TIME) * 1000) : null;
        boolean padding = !flag(d, "no_padding"), pause = !flag(d, "no_pause"), injection = !flag(d, "no_injection");
        try {
            return new ShapingLimits(padding, pause, injection, delay, accounts, require);
        } catch (IllegalArgumentException duplicate) {
            // The parsed fields are valid individually; overlapping requirements are checked by ShapingLimits.
            throw err(CONFLICT, duplicate.getMessage());
        }
    }

    /** A required integer constant within [lo, hi]. */
    private static long constant(Map<String, Object> d, String key, long lo, long hi) throws DefinitionException {
        long n = integer(required(d, key, "account"), key);
        if (n < lo || n > hi) throw err(RANGE, key);
        return n;
    }

    private static long bounded(Map<String, Object> d, String key, Family family) throws DefinitionException {
        long n = integer(required(d, key, "shaping"), key);
        if (n < family.lo || n > family.hi) throw err(RANGE, key);
        return n;
    }

    static boolean flag(Map<String, Object> d, String k) throws DefinitionException {
        if (!d.containsKey(k)) return false;
        if (d.get(k) instanceof Boolean b) return b;
        throw err(TYPE, k);
    }

    /** RFC 8259 JSON, with a duplicate member an error wherever it is. Nesting beyond any form read here is a syntax error. */
    private static final class Parser extends JsonReader<Object> {
        /** The digits of the largest integer here, 2^64 - 1. */
        private static final int MAX_DIGITS = 20;
        private static final BigInteger BEYOND = BigInteger.ONE.shiftLeft(64);

        Parser(String text) { super(text, false); }

        @Override protected ObjectBuilder<Object> newObject() {
            return new ObjectBuilder<>() {
                private final Map<String, Object> members = new LinkedHashMap<>();
                @Override public void checkName(String name) {
                    if (members.containsKey(name)) throw err(DUPLICATE_KEY, name);
                }
                @Override public void add(String name, Object value) { members.put(name, value); }
                @Override public Object finish() { return members; }
            };
        }

        @Override protected Object array(List<Object> values) { return values; }
        @Override protected Object string(String value) { return value; }
        @Override protected Object bool(boolean value) { return value; }
        @Override protected Object nil() { return null; }

        @Override protected Number number(String text, int start, int end, boolean integral) {
            if (!integral) return Double.valueOf(text.substring(start, end));
            boolean negative = text.charAt(start) == '-';
            // Parsing an integer larger than any field permits would have quadratic cost.
            if (end - start - (negative ? 1 : 0) > MAX_DIGITS) return negative ? BEYOND.negate() : BEYOND;
            BigInteger n = new BigInteger(text.substring(start, end));
            return n.bitLength() < 64 ? (Number) n.longValue() : n;
        }

        @Override protected DefinitionException syntax(String message, int offset) {
            return err(SYNTAX, message + " at offset " + offset);
        }
    }
}
