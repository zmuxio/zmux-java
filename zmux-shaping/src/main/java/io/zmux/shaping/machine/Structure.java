package io.zmux.shaping.machine;

import static io.zmux.shaping.machine.DefinitionException.Category.*;

import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Seq;
import io.zmux.shaping.machine.Definition.*;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;

/** Validates the causal paths that can repeat without external progress. */
final class Structure {
    private static final Set<Trigger> ORDINARY = Set.of(Trigger.RECORD_PLAN, Trigger.DATAGRAM_PLAN, Trigger.OUTBOUND);
    private static final Set<Trigger> EXTERNAL = Set.of(Trigger.RECORD_PLAN, Trigger.DATAGRAM_PLAN, Trigger.OUTBOUND,
            Trigger.STREAM_OPEN, Trigger.STREAM_END, Trigger.TIMER);

    private Structure() {}

    static void validate(List<Machine> machines, Set<Trigger> layoutEntries) throws DefinitionException {
        if (!ORDINARY.containsAll(layoutEntries)) throw DefinitionJson.err(TYPE, "cover layout entries");
        int publishers = 0, immediate = 0;
        boolean external = false;
        for (Machine m : machines) {
            var actions = m.states().stream().flatMap(s -> played(s).stream()).filter(Structure::publishes).collect(Lists.toList());
            if (!actions.isEmpty()) publishers++;
            if (actions.stream().anyMatch(Structure::zeroAccept)) immediate++;
            external |= m.states().stream().flatMap(s -> s.next().stream()).anyMatch(t -> EXTERNAL.contains(t.on()));
        }
        for (Machine m : machines) validate(m, publishers > 1 && external, immediate > 1, layoutEntries);
    }

    private static void validate(Machine m, boolean sharedSlot, boolean sharedAccept,
                                 Set<Trigger> layoutEntries) throws DefinitionException {
        var states = m.states();
        int n = states.size();
        if (!allReachable(DefinitionJson.graph(m, Set.of(Trigger.values())), m.start())) {
            throw DefinitionJson.err(UNREACHABLE, "state");
        }
        if (!cycles(DefinitionJson.graph(m, Set.of(Trigger.ENTER, Trigger.ZERO))).isEmpty()) {
            throw DefinitionJson.err(CYCLE, "enter, zero or restart");
        }

        var summaries = states.stream().map(Structure::played).collect(Lists.toList());
        var timers = new ArrayList<Map<Integer, Action>>(n);
        var intents = summaries.stream().map(Structure::lastInject).toArray(Action[]::new);
        var chain = empty(n);
        var terminal = new BitSet();
        for (int i = 0; i < n; i++) {
            var actions = summaries.get(i);
            var arms = new HashMap<Integer, Action>();
            for (Action a : actions) {
                if (a.op() == Op.TIMER) arms.put(a.slot(), a);
            }
            timers.add(arms);
            if (has(actions, Op.STOP)) continue;
            if (has(actions, Op.RESTART)) {
                chain[i].set(m.start());
                continue;
            }
            var entries = possible(states.get(i), Trigger.ENTER, -1);
            if (entries.isEmpty() || !unconditional(Seq.last(entries))) terminal.set(i);
            edges(chain[i], entries);
            for (Action a : actions) if (enqueuesZero(a)) edges(chain[i], possible(states.get(i), Trigger.ZERO, a.slot()));
        }

        var arms = empty(n);
        var destinations = empty(n);
        var pending = new BitSet();
        var publishers = new BitSet();
        var immediate = new BitSet();
        var graph = copy(chain);
        var layout = empty(n);
        for (int i = 0; i < n; i++) {
            for (var arm : timers.get(i).entrySet()) {
                int slot = arm.getKey();
                Action action = arm.getValue();
                if (!action.cancel() && action.after().lower() == 0
                        && !publication(chain, terminal, i, j -> timers.get(j).containsKey(slot)).isEmpty()) arms[i].set(slot);
            }
            Action a = intents[i];
            if (!publishes(a)) continue;
            var ops = summaries.get(i);
            if (a.to() != null && has(ops.subList(ops.lastIndexOf(a) + 1, ops.size()), Op.RESET)) continue;
            destinations[i] = publication(chain, terminal, i, j ->
                    (intents[j] != null && !firstFrame(intents[j])) || (a.to() != null && has(summaries.get(j), Op.RESET)));
            if (destinations[i].isEmpty()) continue;
            publishers.set(i);
            pending.or(destinations[i]);
            if (zeroAccept(a)) immediate.set(i);
            for (int j : destinations[i].stream().toArray()) {
                State st = states.get(j);
                if (zeroAccept(a)) edges(graph[i], possible(st, Trigger.INJECTION_ACCEPTED, -1));
                if (zeroAccept(a) || (a.after().lower() == 0 && a.to() != null) || firstFrame(a)) {
                    edges(graph[i], possible(st, Trigger.INJECTION_REJECTED, -1));
                }
                if (!firstFrame(a)) for (Trigger t : layoutEntries) edges(layout[i], possible(st, t, -1));
            }
            graph[i].or(layout[i]);
        }
        boolean supersede = sharedSlot;
        if (!supersede && !pending.isEmpty()) {
            var pendingGraph = copy(chain);
            for (int i = 0; i < n; i++) {
                for (Transition t : states.get(i).next()) if (EXTERNAL.contains(t.on())) pendingGraph[i].set(t.to());
            }
            search:
            for (int j : reachable(pendingGraph, pending, i -> false).stream().toArray()) {
                for (Transition t : states.get(j).next()) {
                    if (EXTERNAL.contains(t.on()) && reachable(chain, singleton(t.to()), i -> false).intersects(publishers)) {
                        supersede = true;
                        break search;
                    }
                }
            }
        }
        if (supersede) for (int i : publishers.stream().toArray()) {
            for (int j : destinations[i].stream().toArray()) edges(graph[i], possible(states.get(j), Trigger.INJECTION_REJECTED, -1));
        }
        check(states, summaries, graph, arms, layout, null);
        if (sharedAccept && !immediate.isEmpty()) check(states, summaries, graph, arms, layout, immediate);
    }

    private static void check(List<State> states, List<List<Action>> summaries, BitSet[] graph, BitSet[] arms,
                              BitSet[] layout, BitSet producers) throws DefinitionException {
        var todo = new ArrayDeque<BitSet>();
        var all = new BitSet();
        all.set(0, states.size());
        todo.add(all);
        var slots = new BitSet();
        while (!todo.isEmpty()) {
            var nodes = todo.removeLast();
            slots.clear();
            for (int i : nodes.stream().toArray()) slots.or(arms[i]);
            int[] activeSlots = slots.stream().toArray();
            var causal = empty(states.size());
            for (int i : nodes.stream().toArray()) {
                causal[i].or(graph[i]);
                for (int slot : activeSlots) edges(causal[i], possible(states.get(i), Trigger.TIMER, slot));
                if (producers != null) edges(causal[i], possible(states.get(i), Trigger.INJECTION_ACCEPTED, -1));
                causal[i].and(nodes);
            }
            for (BitSet group : cycles(adjacency(causal))) {
                for (int i : group.stream().toArray()) if (layout[i].intersects(group)) throw busy();
                if (producers != null && !group.intersects(producers)) continue;
                if (!group.equals(nodes)) todo.add(group);
                else if (!countdown(states, summaries, causal, group)) throw busy();
            }
        }
    }

    private static boolean countdown(List<State> states, List<List<Action>> summaries, BitSet[] graph, BitSet group) {
        int[] members = group.stream().toArray();
        var slots = new BitSet();
        for (int i : members) for (Action a : summaries.get(i)) if (a.op() == Op.SUB) slots.set(a.slot());
        for (int slot : slots.stream().toArray()) {
            boolean replenished = false;
            var remainder = (BitSet) group.clone();
            for (int i : members) {
                var ops = summaries.get(i);
                if (ops.stream().anyMatch(a -> (a.op() == Op.SET || a.op() == Op.ADD) && a.slot() == slot)) {
                    replenished = true;
                    break;
                }
                var state = states.get(i);
                var zero = possible(state, Trigger.ZERO, slot);
                if (zero.isEmpty() || !unconditional(Seq.last(zero)) || zero.stream().anyMatch(t -> group.get(t.to()))
                        || has(ops, Op.RESTART)) continue;
                for (Action a : ops) {
                    if (a.op() == Op.SUB && a.slot() == slot && a.value().lower() > 0) {
                        remainder.clear(i);
                        break;
                    }
                    if (enqueuesZero(a) && !possible(state, Trigger.ZERO, a.slot()).isEmpty()) break;
                }
            }
            if (replenished) continue;
            var reduced = empty(graph.length);
            for (int i : remainder.stream().toArray()) {
                reduced[i].or(graph[i]);
                reduced[i].and(remainder);
            }
            if (cycles(adjacency(reduced)).isEmpty()) return true;
        }
        return false;
    }

    private static DefinitionException busy() { return DefinitionJson.err(ZERO_DELAY_CYCLE, "causal feedback"); }

    private static List<Action> played(State s) {
        var actions = s.enter();
        for (int i = 0; i < actions.size(); i++) if (actions.get(i).op() == Op.RESTART) return actions.subList(0, i + 1);
        return actions;
    }

    private static Action lastInject(List<Action> actions) {
        for (int i = actions.size() - 1; i >= 0; i--) if (actions.get(i).op() == Op.INJECT) return actions.get(i);
        return null;
    }

    private static boolean has(List<Action> ops, Op op) { return ops.stream().anyMatch(a -> a.op() == op); }

    private static boolean publishes(Action a) { return a != null && a.op() == Op.INJECT && !a.cancel(); }

    private static boolean firstFrame(Action a) { return a.place() == io.zmux.shaping.CoverIntent.Placement.MERGE_STREAM_FIRST_FRAME; }

    private static boolean zeroAccept(Action a) {
        return a.after().lower() == 0 && switch (a.place()) {
            case MERGE_OPPORTUNISTIC, STANDALONE -> true;
            default -> false;
        };
    }

    private static boolean enqueuesZero(Action a) {
        return a.op() == Op.SUB || ((a.op() == Op.SET || a.op() == Op.ADD) && a.value().lower() == 0);
    }

    private static boolean unconditional(Transition t) { return t.cond() == null && t.prob() == null; }

    private static List<Transition> possible(State s, Trigger on, int slot) {
        var edges = new ArrayList<Transition>();
        for (Transition t : s.next()) {
            if (t.on() != on || t.slot() != slot) continue;
            edges.add(t);
            if (unconditional(t)) break;
        }
        return edges;
    }

    private static void edges(BitSet set, List<Transition> transitions) {
        for (Transition t : transitions) set.set(t.to());
    }

    private static BitSet publication(BitSet[] chain, BitSet terminal, int start, IntPredicate overwrites) {
        var result = reachable(chain, singleton(start), i -> i != start && overwrites.test(i));
        result.and(terminal);
        return result;
    }

    private static BitSet reachable(BitSet[] graph, BitSet starts, IntPredicate blocked) {
        var seen = new BitSet();
        var todo = new ArrayDeque<Integer>();
        starts.stream().forEach(todo::addLast);
        while (!todo.isEmpty()) {
            int i = todo.removeLast();
            if (seen.get(i) || blocked.test(i)) continue;
            seen.set(i);
            graph[i].stream().forEach(todo::addLast);
        }
        return seen;
    }

    private static boolean allReachable(int[][] graph, int start) {
        var seen = new BitSet(graph.length);
        var todo = new ArrayDeque<Integer>();
        seen.set(start);
        todo.addLast(start);
        while (!todo.isEmpty()) {
            for (int next : graph[todo.removeLast()]) {
                if (seen.get(next)) continue;
                seen.set(next);
                todo.addLast(next);
            }
        }
        return seen.cardinality() == graph.length;
    }

    private static BitSet singleton(int i) {
        var set = new BitSet();
        set.set(i);
        return set;
    }

    private static BitSet[] empty(int n) {
        var result = new BitSet[n];
        java.util.Arrays.setAll(result, i -> new BitSet());
        return result;
    }

    private static BitSet[] copy(BitSet[] graph) {
        var result = empty(graph.length);
        for (int i = 0; i < graph.length; i++) result[i].or(graph[i]);
        return result;
    }

    private static int[][] adjacency(BitSet[] graph) {
        return java.util.Arrays.stream(graph).map(s -> s.stream().toArray()).toArray(int[][]::new);
    }

    /** The states on a cycle: strongly connected components without recursion, in time linear in the graph. */
    private static List<BitSet> cycles(int[][] adj) {
        int n = adj.length, clock = 0, calls = 0, open = 0;
        List<BitSet> out = new ArrayList<>();
        BitSet inOpen = new BitSet(n);
        int[] index = new int[n], low = new int[n], next = new int[n], call = new int[n], comp = new int[n];
        for (int s = 0; s < n; s++) {
            if (index[s] != 0) continue;
            index[s] = low[s] = ++clock;
            inOpen.set(s);
            comp[open++] = s;
            call[calls++] = s;
            while (calls > 0) {
                int v = call[calls - 1];
                if (next[v] < adj[v].length) {
                    int w = adj[v][next[v]++];
                    if (index[w] == 0) {
                        index[w] = low[w] = ++clock;
                        inOpen.set(w);
                        comp[open++] = w;
                        call[calls++] = w;
                    } else if (inOpen.get(w)) low[v] = Math.min(low[v], index[w]);
                    continue;
                }
                calls--;
                if (calls > 0) low[call[calls - 1]] = Math.min(low[call[calls - 1]], low[v]);
                if (low[v] != index[v]) continue;
                int first = open - 1;
                while (comp[first] != v) first--;
                if (open - first > 1 || java.util.Arrays.stream(adj[v]).anyMatch(w -> w == v)) {
                    var group = new BitSet();
                    for (int i = first; i < open; i++) {
                        inOpen.clear(comp[i]);
                        group.set(comp[i]);
                    }
                    out.add(group);
                } else {
                    inOpen.clear(v);
                }
                open = first;
            }
        }
        return out;
    }

}
