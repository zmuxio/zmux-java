package io.zmux.shaping.machine;


import static io.zmux.shaping.machine.DefinitionException.Category.*;
import static io.zmux.shaping.machine.DefinitionJson.err;

import io.zmux.CarrierKind;
import io.zmux.PoolPolicy;
import io.zmux.Role;
import io.zmux.carrier.HandshakeShaper;
import io.zmux.shaping.GateRequirement;
import io.zmux.shaping.ShaperFactory;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.machine.Definition.Scope;
import io.zmux.shaping.machine.Definition.Value;
import io.zmux.shaping.machine.DefinitionJson.Family;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A configuration bundle: for each kind of carrier the first candidate whose {@code requires} are all known, with its
 * handshake plans, machines and pool policy. Session budgets apply across carriers in each send direction.
 * Anything wrong in what is read fails the whole bundle. A kind with no entry, and a pipe of no declared kind,
 * takes {@code default}.
 */
public final class Bundle {
    private static final List<String> KINDS = List.of("default", "websocket", "streaming", "split", "exchange", "quic", "http3", "webtransport");
    private static final Map<String, Set<String>> HANDSHAKES = Map.of(
            "establish", Set.of("hello", "reply", "finish"),
            "join", Set.of("hello", "hello_early", "reply", "confirm"));

    private final Map<String, Kind> kinds;
    private final Map<String, Integer> selected;
    private final List<String> unshaped;

    private final GateRequirement gates;
    private final Supplier<ShapingBudget> up, down;

    private Bundle(Map<String, Kind> kinds, Map<String, Integer> selected, List<String> unshaped, GateRequirement gates,
                   Supplier<ShapingBudget> up, Supplier<ShapingBudget> down) {
        this.gates = gates;
        this.up = up;
        this.down = down;
        this.kinds = kinds;
        this.selected = selected;
        this.unshaped = unshaped;
    }

    /** One message's plan as values. */
    private record Unit(Value padTo, Value padMultiple, Value pad, Value delay, String charge) {
        List<Value> values() {
            List<Value> out = new ArrayList<>(4);
            for (Value v : new Value[] {padTo, padMultiple, pad, delay}) if (v != null) out.add(v);
            return out;
        }
    }

    /** A selected candidate before its shared values are drawn. */
    record Candidate(Map<String, Unit> units, Definition machines, MachinePoolPolicy.Spec pool, Definition.Names names) {
        private static final Set<String> FIELDS = Set.of("requires", "handshakes", "machines", "pool", "include_control");

        static Candidate read(Object c, DefinitionJson.Tables tables) throws DefinitionException {
            Map<String, Object> d = DefinitionJson.members(c, FIELDS, "candidate");
            Map<String, Unit> units = d.containsKey("handshakes") ? handshakes(d.get("handshakes"), tables) : Map.of();
            boolean includeControl = DefinitionJson.flag(d, "include_control");
            Definition machines = d.containsKey("machines") ? DefinitionJson.machines(d.get("machines"), tables, includeControl) : null;
            MachinePoolPolicy.Spec pool = d.containsKey("pool") ? MachinePoolPolicy.Spec.read(d.get("pool"), tables) : null;
            return new Candidate(units, machines, pool, tables.names);
        }

        private static Map<String, Unit> handshakes(Object x, DefinitionJson.Tables tables) throws DefinitionException {
            if (!(x instanceof Map<?, ?> hs)) throw err(TYPE, "handshakes");
            Map<String, Unit> out = new TreeMap<>(); // byte order of "handshake/message": the names are ASCII, and '/' sorts below them
            for (var e : hs.entrySet()) {
                Set<String> names = HANDSHAKES.get((String) e.getKey());
                if (names == null) continue;
                if (!(e.getValue() instanceof Map<?, ?> msgs)) throw err(TYPE, (String) e.getKey());
                for (var m : msgs.entrySet()) {
                    if (!names.contains((String) m.getKey())) continue;
                    Map<String, Object> u = DefinitionJson.members(m.getValue(), Set.of("pad_to", "pad_multiple", "pad", "delay", "charge"), "message");
                    int charge = DefinitionJson.charge(u, tables);
                    out.put(e.getKey() + "/" + m.getKey(), new Unit(unit(u, "pad_to", Family.LENGTH, tables), unit(u, "pad_multiple", Family.LENGTH, tables),
                            unit(u, "pad", Family.LENGTH, tables), unit(u, "delay", Family.TIME, tables),
                            charge < 0 ? null : tables.names.charges().get(charge)));
                }
            }
            return out;
        }

        private static Value unit(Map<String, Object> u, String k, Family f, DefinitionJson.Tables tables) throws DefinitionException {
            return u.containsKey(k) ? DefinitionJson.value(u.get(k), f, tables, DefinitionJson.NO_PIPE, k) : null;
        }

        /** Fails unless budget defines every name the candidate uses, with accounts of the kinds its actions need. */
        void resolve(ShapingBudget budget, String direction) throws DefinitionException {
            for (String charge : names.charges()) {
                if (!budget.charges().containsKey(charge)) throw err(REFERENCE, direction + ": undefined charge: " + charge);
            }
            for (int i = 0; i < names.accounts().size(); i++) {
                String wrong = names.misuse(i, budget.accounts().get(names.accounts().get(i)));
                if (wrong != null) throw err(REFERENCE, direction + ": " + wrong);
            }
        }

        /** Draws the shared values in order: handshakes, machines, pool. */
        Kind compile(Sampler compile, MachineOptions o) {
            @SuppressWarnings({"IdentityHashMapUsage", "ValueClassIdentity"}) // keys are told apart by identity: equal values of different declarations are distinct; the Long values are not compared
            Map<Value, Long> kept = new java.util.IdentityHashMap<>();
            for (Unit u : units.values()) {
                for (Value v : u.values()) {
                    if (v.scope == Scope.SHARED) {
                        kept.put(v, compile.draw(v.segments));
                    }
                }
            }
            Machines.Compiled machineCode = machines == null ? null : new Machines.Compiled(machines, compile, o);
            MachinePoolPolicy policy = null;
            // Its own source for what it draws at run time: the policy and the handshake hook each hold a lock of their own.
            if (pool != null) policy = new MachinePoolPolicy(pool, compile, Sampler.of(o));
            return new Kind(this, kept, machineCode, policy, compile);
        }
    }

    /** A selected candidate compiled. Its hook may be called concurrently. */
    static final class Kind {
        private final Candidate c;
        private final Map<Value, Long> kept;
        final Machines.Compiled machines;
        final MachinePoolPolicy pool;
        private final Sampler sampler;

        Kind(Candidate c, Map<Value, Long> kept, Machines.Compiled machines, MachinePoolPolicy pool, Sampler sampler) {
            this.c = c;
            this.kept = kept;
            this.machines = machines;
            this.pool = pool;
            this.sampler = sampler;
        }

        List<Long> sharedInOrder() {
            List<Long> values = new ArrayList<>();
            for (Unit unit : c.units.values()) {
                for (Value value : unit.values()) {
                    if (value.scope == Scope.SHARED) values.add(kept.get(value));
                }
            }
            if (machines != null) for (long value : machines.shared) values.add(value);
            if (pool != null) values.addAll(pool.sharedInOrder());
            return values;
        }

        private long val(Value v) {
            return v == null ? 0 : v.scope == Scope.SHARED ? kept.get(v) : sampler.draw(v.segments);
        }

        /** The plan of a message, null without an entry. */
        HandshakeShaper.UnitPlan plan(String handshake, String message) {
            Unit u = c.units.get(handshake + "/" + message);
            if (u == null) return null;
            synchronized (sampler) {
                int to = (int) val(u.padTo), multiple = (int) val(u.padMultiple), pad = (int) val(u.pad);
                long delay = val(u.delay);
                return new HandshakeShaper.UnitPlan(to, multiple, pad, delay == 0 ? null : Duration.ofNanos(delay * 1000), u.charge);
            }
        }
    }

    /** Reads a bundle. */
    public static Bundle parse(byte[] json, MachineOptions o) throws DefinitionException {
        o.limits().check(json.length);
        return compile(DefinitionJson.parse(new String(json, StandardCharsets.UTF_8)), o);
    }

    static Bundle compile(Object root, MachineOptions o) {
        Map<String, Object> d = DefinitionJson.members(root,
                Set.of("generated_at", "next_change", "tables", "kinds", "session_budget"), "bundle");
        for (String key : List.of("generated_at", "next_change")) {
            if (d.containsKey(key) && !(d.get(key) instanceof String)) throw err(TYPE, key);
        }
        Map<String, Object> tables = DefinitionJson.tableSources(d.get("tables"));
        if (!(d.get("kinds") instanceof Map<?, ?> raw)) throw err(TYPE, "kinds");
        if (raw.get("default") == null) throw err(NO_DEFAULT, "kinds.default");
        Map<String, Kind> kinds = new LinkedHashMap<>();
        List<Candidate> candidates = new ArrayList<>();
        Map<String, Integer> selected = new LinkedHashMap<>();
        List<String> unshaped = new ArrayList<>();
        for (String kind : KINDS) {
            Object cands = raw.get(kind);
            if (cands == null) continue;
            List<?> list = DefinitionJson.list(cands, kind);
            boolean chosen = false;
            for (int i = 0; i < list.size() && !chosen; i++) {
                if (!(list.get(i) instanceof Map<?, ?> c)) throw err(TYPE, "candidate");
                Object rq = c.get("requires");
                if (rq != null) {
                    if (!(rq instanceof List<?> names)) throw err(TYPE, "requires");
                    boolean known = true;
                    for (Object n : names) {
                        if (!(n instanceof String s)) throw err(TYPE, "requires");
                        known &= o.features().contains(s);
                    }
                    if (!known) continue;
                }
                Candidate candidate = Candidate.read(c, new DefinitionJson.Tables(tables, o.limits()));
                candidates.add(candidate);
                kinds.put(kind, candidate.compile(Sampler.of(o), o));
                selected.put(kind, i);
                chosen = true;
            }
            if (!chosen) {
                if (!o.allowUnshaped()) throw err(NO_CANDIDATE, kind);
                unshaped.add(kind);
                selected.put(kind, null);
            }
        }
        // Both send directions can use every selected carrier, including those attached later.
        var gates = kinds.values().stream().filter(k -> k.machines != null).map(k -> k.machines.d.gates)
                .reduce(GateRequirement.NONE, GateRequirement::combine).withMaxPreamble();
        Map<String, Object> directions = d.containsKey("session_budget")
                ? DefinitionJson.members(d.get("session_budget"), Set.of("up", "down"), "session_budget") : Map.of();
        var budgetTables = new DefinitionJson.Tables(tables, o.limits());
        return new Bundle(kinds, selected, List.copyOf(unshaped), gates,
                directionBudget("up", directions, budgetTables, gates, candidates, o),
                directionBudget("down", directions, budgetTables, gates, candidates, o));
    }

    /** A direction's budget, checked against the gates and the names of every selected candidate; absent: Lightweight. */
    private static Supplier<ShapingBudget> directionBudget(String direction, Map<String, Object> directions,
            DefinitionJson.Tables tables, GateRequirement gates, List<Candidate> candidates, MachineOptions options) {
        var budget = directions.containsKey(direction) ? DefinitionJson.budget(directions.get(direction), tables) : null;
        // Names, scopes and kinds are the same in every session's draw.
        ShapingBudget shape = budget == null ? ShapingBudget.LIGHTWEIGHT : budget.draw(null);
        long limit = shape.maxAddedDelay().toNanos() / 1000;
        if (gates.waitMicros() > limit) {
            throw err(CONFLICT, direction + " gates require " + gates.waitMicros() + " us, max_added_delay is " + limit);
        }
        for (Candidate candidate : candidates) candidate.resolve(shape, direction);
        if (budget == null) return null;
        Sampler session = Sampler.of(options);
        return () -> {
            synchronized (session) { return budget.draw(session); }
        };
    }

    /** The index of the candidate selected for each kind in the bundle; null for a kind without one. */
    public Map<String, Integer> selected() { return java.util.Collections.unmodifiableMap(selected); }

    /** The kinds without a usable candidate. */
    public List<String> unshaped() { return unshaped; }

    private Kind of(CarrierKind k) { return kinds.get(resolve(k == null ? "" : k.toString())); }

    /** The name of the entry a carrier of this kind uses. */
    String resolve(String kind) {
        return kinds.containsKey(kind) ? kind : "default";
    }

    Kind kind(String name) { return kinds.get(name); }

    /** The plans of handshake messages; a message without an entry has none. */
    public HandshakeShaper handshakeShaper() {
        return view -> {
            Kind k = of(view.kind());
            return k == null ? null : k.plan(view.handshake(), view.message());
        };
    }

    /** The shapers of pipes; a kind without machines is not shaped. */
    public ShaperFactory shaperFactory() {
        return new ShaperFactory() {
            @Override public GateRequirement gateRequirement() { return gates; }
            @Override public HandshakeShaper handshakeShaper() { return Bundle.this.handshakeShaper(); }
            @Override public Supplier<ShapingBudget> budget(Role role) { return role == Role.AUTO ? null : Bundle.this.budget(role); }
            @Override public void install(io.zmux.shaping.ShapingNames names) {
                for (Kind k : kinds.values()) if (k.machines != null) k.machines.resolve(names);
            }
            @Override public io.zmux.shaping.Shaper create(io.zmux.shaping.ShapedPipe pipe) {
                Kind k = of(pipe.carrier());
                return k == null || k.machines == null ? null : k.machines.newShaper();
            }
        };
    }

    /**
     * The session budget for the local sender. Clients use {@code up} and servers use {@code down}.
     * Each call to the supplier draws a new session's values. A missing direction returns null.
     *
     * @throws IllegalArgumentException if the role is {@link Role#AUTO}
     * @see io.zmux.ShapingConfig.Builder#budget(java.util.function.Supplier)
     * @see io.zmux.ZmuxSession.Shaping#setShaper
     */
    public Supplier<ShapingBudget> budget(Role role) {
        return switch (role) {
            case CLIENT -> up;
            case SERVER -> down;
            case AUTO -> throw new IllegalArgumentException("session budget requires a resolved role");
        };
    }

    /** The pool policy of a kind; null: the pool keeps its own behaviour. */
    public PoolPolicy poolPolicy(CarrierKind kind) {
        Kind k = of(kind);
        return k == null ? null : k.pool;
    }
}
