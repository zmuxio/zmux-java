package io.zmux.shaping.machine;

import io.zmux.internal.util.Seq;
import io.zmux.shaping.AccountRef;
import io.zmux.shaping.Capability;
import io.zmux.shaping.Charge;
import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.CoverIntent.Placement;
import io.zmux.shaping.EventKind;
import io.zmux.shaping.DatagramView;
import io.zmux.shaping.UnitPlan;
import io.zmux.shaping.Effects;
import io.zmux.shaping.Event;
import io.zmux.shaping.RecordCursor;
import io.zmux.shaping.RecordPlan;
import io.zmux.shaping.RecordView;
import io.zmux.shaping.Shaper;
import io.zmux.shaping.ShaperFactory;
import io.zmux.shaping.ShapingMeters;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.machine.Definition.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/** Factories of {@link Shaper}s that run the machines of a {@link Definition}, and the other JSON readers. */
public final class Machines {
    private Machines() {}

    private static final long NONE = -1;
    private static final long NANOS = 1000;

    /** A factory running d; its shared values are drawn here from the options' source. */
    public static ShaperFactory factory(Definition d, MachineOptions o) {
        Compiled c = new Compiled(d, Sampler.of(o), o);
        return new ShaperFactory() {
            @Override public Shaper create(io.zmux.shaping.ShapedPipe pipe) { return c.newShaper(); }
            @Override public io.zmux.shaping.GateRequirement gateRequirement() { return d.gates; }
            @Override public void install(io.zmux.shaping.ShapingNames names) { c.resolve(names); }
        };
    }

    /** Reads a JSON definition and returns its factory. */
    public static ShaperFactory factory(String json, MachineOptions o) throws DefinitionException {
        return factory(Definition.parse(json, o.limits()), o);
    }

    /** Reads a pool policy; see {@link MachinePoolPolicy}. */
    public static MachinePoolPolicy poolPolicy(byte[] json, MachineOptions o) throws DefinitionException {
        o.limits().check(json.length);
        return MachinePoolPolicy.read(new String(json, StandardCharsets.UTF_8), o);
    }

    /** Reads local limits: switches, a bound on one wait, local accounts and the classes that must pay from them. Durations in JSON are microseconds. */
    public static ShapingLimits limits(byte[] json, MachineOptions o) throws DefinitionException {
        o.limits().check(json.length);
        return DefinitionJson.limits(DefinitionJson.parse(new String(json, StandardCharsets.UTF_8)));
    }

    /** A definition with its shared values drawn: read only, shared by the pipes. */
    static final class Compiled {
        final Definition d;
        final long[] shared;
        /** Read only: every shaper of the definition returns it. */
        final Set<Capability> caps;
        private final MachineOptions o;
        /** The names as handles no budget knows, which a shaper holds until it is installed. */
        final Charge[] charges;
        final AccountRef[] accounts;

        Compiled(Definition d, Sampler compile, MachineOptions o) {
            this.d = d;
            this.o = o;
            charges = d.names.charges().stream().map(Unbound::new).toArray(Charge[]::new);
            accounts = d.names.accounts().stream().map(Unbound::new).toArray(AccountRef[]::new);
            shared = new long[d.sharedSlots];
            for (Value v : d.sites()) if (v.scope == Scope.SHARED) shared[v.slot] = compile.draw(v.segments);
            Set<Capability> caps = EnumSet.of(Capability.PLAN);
            if (d.includeControl) caps.add(Capability.INCLUDE_CONTROL);
            for (Machine m : d.machines) {
                for (State st : m.states()) {
                    if (st.datagram() != null) caps.add(Capability.DATAGRAM_PLAN);
                    if (st.enter().stream().anyMatch(a -> a.op() == Op.RESET || (a.op() == Op.INJECT && a.to() != null))) caps.add(Capability.BUDGET);
                    for (Transition t : st.next()) {
                        switch (t.on()) {
                            case OUTBOUND -> caps.add(Capability.OUTBOUND);
                            case DATAGRAM_PLAN -> caps.add(Capability.DATAGRAM_PLAN);
                            case STREAM_OPEN, STREAM_END -> caps.add(Capability.STREAMS);
                            default -> { }
                        }
                        if (t.cond() != null && t.cond().what().metered()) caps.add(Capability.BUDGET);
                    }
                }
            }
            this.caps = java.util.Collections.unmodifiableSet(caps);
        }

        MachineShaper newShaper() { return new MachineShaper(this, Sampler.of(o)); }

        /**
         * The handles of the names the machines use under the budget, charges first; a name it lacks or an account of
         * the wrong kind fails the installation.
         */
        Resolved resolve(io.zmux.shaping.ShapingNames names) {
            Names used = d.names;
            Charge[] resolvedCharges = new Charge[used.charges().size()];
            for (int i = 0; i < resolvedCharges.length; i++) resolvedCharges[i] = names.charge(used.charges().get(i));
            AccountRef[] resolvedAccounts = new AccountRef[used.accounts().size()];
            for (int i = 0; i < resolvedAccounts.length; i++) {
                String wrong = used.misuse(i, names.definition(used.accounts().get(i)));
                if (wrong != null) throw new IllegalArgumentException(wrong);
                resolvedAccounts[i] = names.account(used.accounts().get(i));
            }
            return new Resolved(resolvedCharges, resolvedAccounts);
        }
    }

    /** The handles of a definition's names under one budget. */
    record Resolved(Charge[] charges, AccountRef[] accounts) {}

    /** A name before a budget resolves it: an engine moves nothing for it and admits nothing under it. */
    private record Unbound(String name) implements Charge, AccountRef {}

    /** The shaper of one pipe. Times inside are microseconds of the session clock. */
    static final class MachineShaper implements Shaper {
        private final Sampler source;
        // An injected generator need not be copyable. Keep unread words from discarded previews.
        private final ArrayList<Long> unread = new ArrayList<>();
        private final Sampler live;
        private MachineState state;

        MachineShaper(Compiled c, Sampler source) {
            this.source = source;
            live = new Sampler(() -> unread.isEmpty() ? source.next() : Seq.removeFirst(unread));
            state = new MachineState(c, live);
        }

        @Override public io.zmux.shaping.GateRequirement gateRequirement() { return state.c.d.gates; }

        /** Resolves the names the machines use under the budget; a name it lacks or an account of the wrong kind fails the installation. */
        @Override public void install(io.zmux.shaping.ShapingNames names) {
            Resolved resolved = state.c.resolve(names);
            state.charges = resolved.charges();
            state.accounts = resolved.accounts();
        }
        @Override public Set<Capability> capabilities() { return state.c.caps; }
        @Override public void onEvent(Event e, Effects effects) { state.onEvent(e, effects); }
        @Override public void planDatagram(DatagramView v, UnitPlan p, Effects e) { state.planDatagram(v, p, e); }
        int state(int machine) { return state.cur[machine]; }
        long window(int machine) { return state.windows[machine]; }
        long recordSequence() { return state.seq; }
        long[] counters(int machine) { return state.counters[machine]; }

        @Override public RecordCursor beginRecords() {
            return new RecordCursor() {
                private int words, firstWords, samples;
                private final Sampler random = new Sampler(() -> {
                    if (words == unread.size()) unread.add(source.next());
                    return unread.get(words++);
                });
                private final MachineState working = new MachineState(state, random);
                private MachineState first;

                @Override public RecordPlan sample(RecordView view) {
                    if (samples == 1) first = new MachineState(working, random);
                    var p = new RecordPlan();
                    working.plan(view, p);
                    if (++samples == 1) firstWords = words;
                    return p;
                }

                @Override public void finish(int accepted) {
                    if (accepted == 0) return;
                    state = accepted == samples ? working : first;
                    state.s = live;
                    unread.subList(0, accepted == samples ? words : firstWords).clear();
                }
            };
        }
    }

    private static final class MachineState {
        private final Compiled c;
        private final List<Machine> ms;
        private Sampler s;
        private final int[] cur, gen;
        private final long[][] counters, timers;
        private final long[] rate, burst, weight;
        private final UnitPlan sizes = new UnitPlan();
        private long pauseUntil, seq;
        /** Length of the triggering event. */
        private long len;
        private long now, entryNanos;
        private boolean stopped;
        /** The readings of this entrance. */
        private ShapingMeters meters = ShapingMeters.ZERO;
        private final long[] pipeKept;
        private final BitsOf pipeHas;
        /** The handles of the names the machines use: those of the budget once installed, their bare names before. */
        private Charge[] charges;
        private AccountRef[] accounts;
        /** The releases and credits of this entrance, four words each: kind, account, bytes, period. */
        private long[] transfers = new long[8];
        private int transferWords;
        /** The FIFO of triggers, four ints each: machine, trigger, slot, generation. */
        private int[] q = new int[64];
        private int qHead, qTail;
        private final long[] windows;
        private final java.util.BitSet resetWindows = new java.util.BitSet();
        private CoverIntent intent;
        private long requestSeq, lastInjection;
        private Long stream;
        private boolean peerUni, consumedWake;
        private long lastWake = NONE, lastUntil, lastRate, lastBurst, lastWeight;

        MachineState(Compiled c, Sampler s) {
            this.c = c;
            this.ms = c.d.machines;
            this.s = s;
            int n = ms.size();
            cur = new int[n];
            gen = new int[n];
            counters = new long[n][];
            timers = new long[n][];
            rate = new long[n];
            burst = new long[n];
            weight = new long[n];
            windows = new long[n];
            for (int i = 0; i < n; i++) {
                cur[i] = ms.get(i).start();
                counters[i] = new long[ms.get(i).counters()];
                timers[i] = new long[ms.get(i).timers()];
                Arrays.fill(timers[i], NONE);
            }
            pipeKept = new long[c.d.pipeSlots];
            pipeHas = new BitsOf(c.d.pipeSlots);
            charges = c.charges;
            accounts = c.accounts;
        }

        MachineState(MachineState from, Sampler random) {
            this(from.c, random);
            for (int i = 0; i < cur.length; i++) {
                cur[i] = from.cur[i];
                gen[i] = from.gen[i];
                windows[i] = from.windows[i];
                rate[i] = from.rate[i];
                burst[i] = from.burst[i];
                weight[i] = from.weight[i];
                System.arraycopy(from.counters[i], 0, counters[i], 0, counters[i].length);
                System.arraycopy(from.timers[i], 0, timers[i], 0, timers[i].length);
            }
            System.arraycopy(from.pipeKept, 0, pipeKept, 0, pipeKept.length);
            System.arraycopy(from.pipeHas.words, 0, pipeHas.words, 0, pipeHas.words.length);
            charges = from.charges;
            accounts = from.accounts;
            seq = from.seq;
            stopped = from.stopped;
            pauseUntil = from.pauseUntil;
            intent = from.intent;
            requestSeq = from.requestSeq;
            lastInjection = from.lastInjection;
            lastWake = from.lastWake;
            lastUntil = from.lastUntil;
            lastRate = from.lastRate;
            lastBurst = from.lastBurst;
            lastWeight = from.lastWeight;
        }

        void plan(RecordView view, RecordPlan p) {
            if (stopped) return;
            begin(view.nowNanos(), view.meters(), null, false);
            sizes.clear();
            int maxLen = 0;
            boolean flush = false;
            for (int i = 0; i < ms.size(); i++) {
                RecordRule rule = ms.get(i).states().get(cur[i]).record();
                if (rule == null) continue;
                int target = drawUnit(rule, sizes);
                if (target > 0 && (maxLen == 0 || target < maxLen)) maxLen = target;
                flush |= rule.flush();
            }
            p.maxLength(maxLen).padTo(sizes.padTo()).padMultiple(sizes.padMultiple()).pad(sizes.pad())
                    .delayNanos(sizes.delayNanos()).flush(flush).charge(sizes.charge());
            fire(Trigger.RECORD_PLAN, -1, 0, -1);
            seq++;
            p.stop(stopped);
            effects(p.effects());
        }

        void planDatagram(DatagramView view, UnitPlan p, Effects out) {
            if (stopped) return;
            begin(view.nowNanos(), view.meters(), null, false);
            for (int i = 0; i < ms.size(); i++) {
                RecordRule rule = ms.get(i).states().get(cur[i]).datagram();
                if (rule != null) drawUnit(rule, p);
            }
            fire(Trigger.DATAGRAM_PLAN, -1, view.length(), -1);
            effects(out);
            consumedWake = false;
            if (stopped) out.stop();
        }

        private int drawUnit(RecordRule rule, UnitPlan p) {
            int maxLen = 0;
            if (rule.target() != null) {
                maxLen = (int) val(rule.target());
                p.padTo(Math.max(p.padTo(), maxLen));
            } else if (rule.maxLen() != null) {
                maxLen = (int) val(rule.maxLen());
            }
            if (rule.padTo() != null) p.padTo(Math.max(p.padTo(), (int) val(rule.padTo())));
            if (rule.padMultiple() != null) p.padMultiple(Math.max(p.padMultiple(), (int) val(rule.padMultiple())));
            if (rule.pad() != null) p.pad((int) Math.min(p.pad() + val(rule.pad()), Integer.MAX_VALUE));
            if (rule.delay() != null) p.delayNanos(Math.max(p.delayNanos(), val(rule.delay()) * NANOS));
            // The first machine that names a charge decides it.
            if (rule.charge() >= 0 && p.charge() == null) p.charge(charges[rule.charge()]);
            return maxLen;
        }

        private static final long RELEASE = 0, CREDIT = 1, CREDIT_TO = 2;

        private void transfer(long kind, int account, long bytes, long period) {
            if (bytes == 0) return;
            if (transferWords == transfers.length) transfers = Arrays.copyOf(transfers, 2 * transfers.length);
            transfers[transferWords] = kind;
            transfers[transferWords + 1] = account;
            transfers[transferWords + 2] = bytes;
            transfers[transferWords + 3] = period;
            transferWords += 4;
        }

        private void begin(long nanos, ShapingMeters snapshot, Long streamId, boolean peerUnidirectional) {
            now = nanos / NANOS;
            entryNanos = nanos;
            meters = snapshot;
            stream = streamId;
            peerUni = peerUnidirectional;
            resetWindows.clear();
            transferWords = 0;
            consumedWake = false;
        }

        void onEvent(Event e, Effects out) {
            if (stopped || !e.kind().mayInject()) return;
            boolean open = e.kind() == EventKind.STREAM_OPEN;
            begin(e.nowNanos(), e.meters(), open && e.hasStream() ? e.stream() : null, open && e.peerUnidirectional());
            consumedWake = e.kind() == EventKind.TIMER && lastWake != NONE && lastWake <= now;
            switch (e.kind()) {
                case START -> {
                    len = 0;
                    for (int i = 0; i < ms.size(); i++) enter(i, ms.get(i).start());
                    drain();
                }
                case OUTBOUND -> fire(Trigger.OUTBOUND, -1, e.length(), -1);
                case INJECTION_ACCEPTED, INJECTION_REJECTED -> {
                    if (e.requestId() == 0 || e.requestOwner() < 0 || e.requestOwner() >= ms.size()) return;
                    if (intent != null && e.requestId() == intent.id()) {
                        if (e.requestOwner() != intent.owner()) return;
                        intent = null;
                    }
                    if (e.kind() == EventKind.INJECTION_ACCEPTED) fire(Trigger.INJECTION_ACCEPTED, -1, e.length(), -1);
                    else fire(Trigger.INJECTION_REJECTED, -1, 0, e.requestOwner());
                }
                case TIMER -> wake();
                case STREAM_OPEN -> fire(Trigger.STREAM_OPEN, -1, 0, -1);
                case STREAM_END -> fire(Trigger.STREAM_END, -1, 0, -1);
                default -> throw new IllegalStateException("read-only entry");
            }
            effects(out);
            if (stopped) out.stop();
        }

        private void wake() {
            List<long[]> due = new ArrayList<>();
            for (int m = 0; m < timers.length; m++) {
                for (int k = 0; k < timers[m].length; k++) {
                    if (timers[m][k] != NONE && timers[m][k] <= now) due.add(new long[] {timers[m][k], m, k});
                }
            }
            due.sort((a, b) -> a[0] != b[0] ? Long.compare(a[0], b[0]) : a[1] != b[1] ? Long.compare(a[1], b[1]) : Long.compare(a[2], b[2]));
            for (long[] d : due) {
                int m = (int) d[1], k = (int) d[2];
                if (timers[m][k] != d[0]) continue;
                timers[m][k] = NONE;
                fire(Trigger.TIMER, k, 0, m);
            }
        }

        @SuppressWarnings("EnumOrdinal") // the queue is an int array; the trigger is stored by ordinal and read back from TRIGGERS
        private void push(int m, Trigger t, int slot) {
            if (qTail + 4 > q.length) {
                int live = qTail - qHead;
                int[] to = live * 2 >= q.length ? new int[q.length * 2] : q;
                System.arraycopy(q, qHead, to, 0, live);
                q = to;
                qHead = 0;
                qTail = live;
            }
            q[qTail] = m;
            q[qTail + 1] = t.ordinal();
            q[qTail + 2] = slot;
            q[qTail + 3] = gen[m];
            qTail += 4;
        }

        private static final Trigger[] TRIGGERS = Trigger.values();

        private void fire(Trigger t, int slot, long n, int only) {
            len = n;
            if (only >= 0) push(only, t, slot);
            else for (int m = 0; m < ms.size(); m++) push(m, t, slot);
            drain();
        }

        private void drain() {
            while (qHead < qTail) {
                int m = q[qHead], t = q[qHead + 1], slot = q[qHead + 2], g = q[qHead + 3];
                qHead += 4;
                if (g == gen[m]) step(m, TRIGGERS[t], slot);
            }
            qHead = qTail = 0;
        }

        private void step(int m, Trigger on, int slot) {
            for (Transition t : ms.get(m).states().get(cur[m]).next()) {
                if (t.on() != on || t.slot() != slot) continue;
                if (t.cond() != null && !holds(m, t.cond())) continue;
                if (t.prob() != null && !s.prob(val(t.prob()))) continue;
                enter(m, t.to());
                return;
            }
        }

        private boolean holds(int m, Cond k) {
            long x = switch (k.what()) {
                case COUNTER -> counters[m][k.slot()];
                case LEN -> len;
                case SEQ -> seq;
                case STALL_LEFT -> meters.stallLeft();
                case EARNED_BYTES -> meters.earnedBytes();
                case WIRE_OUT -> meters.wireOut();
                case LEFT -> meters.left(accounts[k.account()]);
                case CONSUMED -> meters.consumed(accounts[k.account()]);
                case PPM -> meters.ppm(accounts[k.account()]);
                case WINDOW_OUT -> resetWindows.get(m) ? 0 : meters.windowOut(m);
            };
            return k.cmp().holds(x, val(k.value()));
        }

        private void enter(int m, int to) {
            Machine machine = ms.get(m);
            for (;;) {
                cur[m] = to;
                gen[m]++;
                boolean restart = false;
                for (Action a : machine.states().get(to).enter()) {
                    if (a.op() == Op.RESTART) {
                        restart = true;
                        break;
                    }
                    act(m, a);
                }
                if (!restart) {
                    push(m, Trigger.ENTER, -1);
                    return;
                }
                to = machine.start();
            }
        }

        private void act(int m, Action a) {
            switch (a.op()) {
                case RELEASE -> {
                    long bytes = val(a.len());
                    transfer(RELEASE, a.name(), bytes, val(a.period()));
                }
                case CREDIT -> transfer(a.to() != null ? CREDIT_TO : CREDIT, a.name(), val(a.to() != null ? a.to() : a.len()), 0);
                case INJECT -> {
                    if (a.cancel()) {
                        if (intent != null && m == intent.owner()) intent = null;
                    } else {
                        long after = val(a.after());
                        boolean target = a.to() != null;
                        long amount = val(target ? a.to() : a.len());
                        boolean first = a.place() == Placement.MERGE_STREAM_FIRST_FRAME;
                        if (!first || !peerUni) {
                            long delay = after * NANOS;
                            long notBefore = entryNanos > Long.MAX_VALUE - delay ? Long.MAX_VALUE : entryNanos + delay;
                            intent = new CoverIntent(++requestSeq, notBefore, a.place(), amount,
                                    target, m, windows[m], first ? stream : null, a.name() < 0 ? null : charges[a.name()]);
                        }
                    }
                }
                case RESET -> {
                    windows[m]++;
                    resetWindows.set(m);
                    if (intent != null && intent.owner() == m && intent.target()) intent = null;
                }
                case PAUSE -> {
                    long delay = val(a.after());
                    if (delay != 0) pauseUntil = Math.max(pauseUntil, now + delay);
                }
                case RATE -> {
                    rate[m] = val(a.rate());
                    burst[m] = a.burst() == null ? 0 : val(a.burst());
                }
                case TIMER -> timers[m][a.slot()] = a.cancel() ? NONE : now + val(a.after());
                case SET, ADD, SUB -> {
                    long[] ct = counters[m];
                    long was = ct[a.slot()], x = val(a.value());
                    long v = switch (a.op()) {
                        case SET -> x;
                        case ADD -> Long.compareUnsigned(was + x, was) < 0 ? -1L : was + x;
                        default -> Long.compareUnsigned(was, x) > 0 ? was - x : 0;
                    };
                    ct[a.slot()] = v;
                    if (v == 0 && (was != 0 || a.op() != Op.SET)) push(m, Trigger.ZERO, a.slot());
                }
                case WEIGHT -> {
                    long w = val(a.value());
                    if (w != 0) weight[m] = w;
                }
                case STOP -> stopped = true;
                default -> { }
            }
        }

        private long val(Value v) {
            return switch (v.scope) {
                case SHARED -> c.shared[v.slot];
                case PIPE -> {
                    if (!pipeHas.get(v.slot)) {
                        pipeKept[v.slot] = s.draw(v.segments);
                        pipeHas.set(v.slot);
                    }
                    yield pipeKept[v.slot];
                }
                case EACH, SESSION -> s.draw(v.segments);
            };
        }

        /** What differs from the last report. */
        private void effects(Effects out) {
            for (int i = 0; i < transferWords; i += 4) {
                AccountRef account = accounts[(int) transfers[i + 1]];
                if (transfers[i] == RELEASE) out.release(account, transfers[i + 2], transfers[i + 3]);
                else if (transfers[i] == CREDIT) out.credit(account, transfers[i + 2]);
                else out.creditTo(account, transfers[i + 2]);
            }
            long requestId = intent == null ? 0 : intent.id();
            if (requestId != lastInjection) {
                if (intent == null) out.noInject();
                else out.inject(intent);
                lastInjection = requestId;
            }
            for (int m = resetWindows.nextSetBit(0); m >= 0; m = resetWindows.nextSetBit(m + 1)) {
                out.resetWindow(m, windows[m]);
            }
            long wake = NONE;
            for (long[] ts : timers) for (long t : ts) if (t != NONE && (wake == NONE || t < wake)) wake = t;
            if (wake != lastWake || (wake != NONE && wake <= now && consumedWake)) {
                if (wake == NONE) out.noWake();
                else out.wake(wake * NANOS);
                lastWake = wake;
            }
            long r = 0, b = 0;
            for (int m = 0; m < rate.length; m++) {
                if (rate[m] != 0 && (r == 0 || rate[m] < r)) { r = rate[m]; b = burst[m]; }
            }
            if (pauseUntil != lastUntil || r != lastRate || b != lastBurst) {
                out.gate(pauseUntil * NANOS, r, b);
                lastUntil = pauseUntil;
                lastRate = r;
                lastBurst = b;
            }
            long w = 0;
            for (long x : weight) if (x != 0 && (w == 0 || x < w)) w = x;
            if (w != lastWeight) {
                out.weight(w);
                lastWeight = w;
            }
        }
    }

    /** A fixed set of slots. */
    // A mutable bit set: a record would compare and expose its array as a value, which it is not.
    @SuppressWarnings("ClassCanBeRecord")
    private static final class BitsOf {
        private final long[] words;
        BitsOf(int n) { words = new long[(n + 63) / 64]; }
        boolean get(int i) { return (words[i >> 6] & 1L << i) != 0; }
        void set(int i) { words[i >> 6] |= 1L << i; }
    }
}
