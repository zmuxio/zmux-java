package io.zmux.internal.core;

import io.zmux.internal.util.Lists;
import io.zmux.shaping.Account;
import io.zmux.shaping.AccountRef;
import io.zmux.shaping.AccountStats;
import io.zmux.shaping.Charge;
import io.zmux.shaping.RuntimeReason;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.ShapingNames;
import io.zmux.shaping.UnitClass;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.LongSupplier;

/**
 * The accounts of one send direction and the one way an increment is paid: {@link #admit} reserves it from every
 * chain of its charge into a payment, {@link #commit} binds the payment to its dispatch second, and carrier progress
 * proves it, returns it or leaves it unresolved, the same for every kind of account and every class of unit. The
 * engine attaches no meaning to a name. Names are resolved when a budget is installed; admission and settlement look
 * none up and allocate nothing per unit: a payment is a pooled part table named by a handle, and a handle that
 * outlived its payment names nothing. Times are microseconds of the session clock. Owner thread only.
 */
public final class Accounts {
    /** The live tranches one gated balance holds. */
    public static final int MAX_TRANCHES = 16;
    /** The frozen accounts kept per scope and name space; beyond it the one frozen longest is discarded. */
    public static final int MAX_FROZEN = 64;
    /** No payment. */
    public static final long NONE = 0;

    private static final long SECOND = 1_000_000;
    private static final int CREDITED = 0, RELEASED = 1, EXPIRED = 2, VOID = 3, RESERVED = 4, CONSUMED = 5, UNRESOLVED = 6,
            SHORT = 7, METERS = 8;
    /** The meters a paying pipe keeps of a direction account, from {@link #RESERVED}. */
    private static final int USAGE = 4;

    private final LongSupplier clock;
    private final Scope direction = new Scope(false);
    private final ArrayList<Scope> pipes = new ArrayList<>();
    private final ArrayList<Slot> slots = new ArrayList<>();
    private final HashMap<String, Slot> identities = new HashMap<>();
    private final HashMap<String, Name> names = new HashMap<>(), localNames = new HashMap<>();
    private final HashMap<String, ChargeSlot> charges = new HashMap<>();
    private final EnumMap<UnitClass, Chains> defaults = new EnumMap<>(UnitClass.class);
    private final ArrayList<BalanceInstance> lingering = new ArrayList<>();
    private ShapingBudget budget;
    private long freezes, clipped, changes;

    /** clock: microseconds of the session clock, which may be negative before the session's origin. */
    public Accounts(LongSupplier clock) { this.clock = clock; }

    private long now() { return clock.getAsLong(); }

    private static long second(long us) { return Math.floorDiv(us, SECOND); }

    private static long sat(long a, long b) { return BalanceMeter.addSat(a, b); }

    // ---- Definitions -------------------------------------------------------------------------------------------

    /** One account: a name, a scope and a kind. def is null while the budget does not define it and it is frozen. */
    private static final class Slot {
        final String name;
        final boolean local;
        final Account.Scope scope;
        final Account.Kind kind;
        final int index;
        private Account def;
        private long frozen;
        /** Discarded: its index may name another account, and what its parts in flight settle is no longer read. */
        private boolean discarded;
        /** The sum over the instances of a pipe account, retired ones included. */
        final long[] sum;

        Slot(String name, boolean local, Account p, int index) {
            this.name = name;
            this.local = local;
            scope = p.scope();
            kind = p.kind();
            this.index = index;
            sum = scope == Account.Scope.PIPE ? new long[METERS] : null;
        }

        Account def() { return def; }

        /** The order it was frozen in; 0 while defined. */
        long frozen() { return frozen; }

        boolean discarded() { return discarded; }

        void define(Account next) {
            def = next;
            frozen = 0;
        }

        void freeze(long order) {
            def = null;
            frozen = order;
        }

        void discard() { discarded = true; }
    }

    /** A name of the budget: the account it defines now, or the one it defined last. */
    private static final class Name implements AccountRef {
        final String name;
        /** The accounts it belongs to; null once the name is forgotten. */
        private Accounts owner;
        private Slot current, last;

        Name(String name, Accounts owner) {
            this.name = name;
            this.owner = owner;
        }

        Accounts owner() { return owner; }

        /** The account it defines now; null while the budget does not define it. */
        Slot current() { return current; }

        /** The account it defines now, else the one it defined last; null when there is none. */
        Slot named() { return current != null ? current : last; }

        void define(Slot slot) { current = last = slot; }

        /** Stops naming its current account once that is frozen. */
        void dropFrozen() { if (current != null && current.def() == null) current = null; }

        /** The frozen slot is discarded; whether the name is then forgotten. */
        boolean discard(Slot slot) {
            if (last != slot) return false;
            last = null;
            if (current != null) return false;
            owner = null;
            return true;
        }

        @Override public String name() { return name; }
    }

    /** A charge by name, with the chains it is installed with for each unit class; none while the budget defines no such charge. */
    private static final class ChargeSlot implements Charge {
        final String name;
        final Accounts owner;
        final EnumMap<UnitClass, Chains> byClass = new EnumMap<>(UnitClass.class);

        ChargeSlot(String name, Accounts owner) {
            this.name = name;
            this.owner = owner;
        }

        @Override public String name() { return name; }
    }

    /** The chains one unit pays under, local chains included, and the width of its part table. */
    public static final class Chains {
        private final String charge;
        private final Slot[][] chains;
        private final int width;

        private Chains(String charge, Slot[][] chains) {
            this.charge = charge;
            this.chains = chains;
            int n = 0;
            for (Slot[] chain : chains) for (Slot slot : chain) n += slot.def().gated() ? MAX_TRANCHES : 1;
            width = n;
        }

        /** The account names of each chain, in paying order: the charge's chains, then one per local account. */
        public List<List<String>> names() {
            var out = new ArrayList<List<String>>();
            for (Slot[] chain : chains) out.add(Arrays.stream(chain).map(slot -> slot.name).collect(Lists.toList()));
            return out;
        }
    }

    private static String identity(boolean local, String name, Account p) {
        return (local ? "l:" : "p:") + p.scope() + ':' + p.kind() + ':' + name;
    }

    /** The names of candidate, which is not installed yet; the handles take effect when it is. */
    public ShapingNames names(ShapingBudget candidate) {
        return new ShapingNames() {
            @Override public Charge charge(String name) {
                if (!candidate.charges().containsKey(name)) throw new IllegalArgumentException("undefined charge: " + name);
                return charges.computeIfAbsent(name, n -> new ChargeSlot(n, Accounts.this));
            }

            @Override public AccountRef account(String name) {
                if (!candidate.accounts().containsKey(name)) throw new IllegalArgumentException("undefined account: " + name);
                return names.computeIfAbsent(name, n -> new Name(n, Accounts.this));
            }

            @Override public Account definition(String name) { return candidate.accounts().get(name); }
        };
    }

    /** The names of the installed budget. */
    public ShapingNames names() { return names(budget == null ? ShapingBudget.LIGHTWEIGHT : budget); }

    /** The installed budget; null while shaping is disabled. */
    public ShapingBudget budget() { return budget; }

    /**
     * Installs next under limits; a null budget disables shaping and freezes every account, the local ones included.
     * An account that keeps its name, scope and kind continues, a new one starts on every instance of its scope, and
     * one the budget no longer defines is frozen.
     */
    public void install(ShapingBudget next, ShapingLimits limits) {
        long now = now();
        // Prune against the old horizon before a longer window can read it.
        long current = second(now);
        direction.pruneBeforeInstall(current);
        for (Scope pipe : pipes) pipe.pruneBeforeInstall(current);
        changes++;
        budget = next;
        var defined = new HashMap<String, Slot>();
        define(next == null ? Map.of() : next.accounts(), false, names, defined, now);
        define(next == null ? Map.of() : limits.accounts(), true, localNames, defined, now);
        var gone = new ArrayList<Slot>();
        for (Slot slot : slots) {
            if (slot != null && slot.def() != null && !defined.containsKey(identity(slot.local, slot.name, slot.def()))) gone.add(slot);
        }
        gone.sort(Comparator.comparing(slot -> slot.name));
        for (Slot slot : gone) {
            slot.freeze(++freezes);
            set(slot, now);
        }
        for (boolean local : new boolean[] {false, true}) {
            for (Name name : (local ? localNames : names).values()) name.dropFrozen();
            for (Account.Scope scope : Account.Scope.values()) discardFrozen(local, scope, now);
        }
        compile(next, limits);
        direction.horizon();
        for (Scope pipe : pipes) pipe.horizon();
    }

    private void define(Map<String, Account> accounts, boolean local, HashMap<String, Name> table, HashMap<String, Slot> defined, long now) {
        for (var entry : accounts.entrySet()) {
            String key = identity(local, entry.getKey(), entry.getValue());
            Slot slot = identities.get(key);
            if (slot == null) {
                int index = slots.indexOf(null);
                if (index < 0) {
                    index = slots.size();
                    slots.add(null);
                }
                slot = new Slot(entry.getKey(), local, entry.getValue(), index);
                slots.set(index, slot);
                identities.put(key, slot);
            }
            slot.define(entry.getValue());
            defined.put(key, slot);
            table.computeIfAbsent(entry.getKey(), n -> new Name(n, this)).define(slot);
            set(slot, now);
        }
    }

    /** Brings every instance of slot to its definition, creating the missing ones. */
    private void set(Slot slot, long now) {
        if (slot.scope == Account.Scope.DIRECTION) direction.set(slot, now);
        else for (Scope pipe : pipes) pipe.set(slot, now);
    }

    private void discardFrozen(boolean local, Account.Scope scope, long now) {
        while (true) {
            Slot oldest = null;
            int frozen = 0;
            for (Slot slot : slots) {
                if (slot == null || slot.def() != null || slot.local != local || slot.scope != scope) continue;
                frozen++;
                if (oldest == null || slot.frozen() < oldest.frozen()) oldest = slot;
            }
            if (frozen <= MAX_FROZEN) return;
            if (scope == Account.Scope.DIRECTION) direction.discard(oldest, now);
            else for (Scope pipe : pipes) pipe.discard(oldest, now);
            oldest.discard();
            slots.set(oldest.index, null);
            identities.values().remove(oldest);
            Name name = (local ? localNames : names).get(oldest.name);
            if (name != null && name.discard(oldest)) (local ? localNames : names).remove(oldest.name);
        }
    }

    private void compile(ShapingBudget next, ShapingLimits limits) {
        for (ChargeSlot charge : charges.values()) charge.byClass.clear();
        defaults.clear();
        if (next == null) return;
        var local = new EnumMap<UnitClass, List<Slot>>(UnitClass.class);
        for (UnitClass c : UnitClass.values()) local.put(c, new ArrayList<>());
        for (var require : limits.require()) {
            Slot slot = localNames.get(require.account()).current();
            for (UnitClass c : require.classes()) local.get(c).add(slot);
        }
        for (var entry : next.charges().entrySet()) {
            ChargeSlot charge = charges.computeIfAbsent(entry.getKey(), n -> new ChargeSlot(n, this));
            for (UnitClass c : UnitClass.values()) {
                charge.byClass.put(c, resolve(entry.getKey(), entry.getValue(), local.get(c)));
            }
        }
        next.defaults().forEach((c, name) -> defaults.put(c, charges.get(name).byClass.get(c)));
    }

    private Chains resolve(String charge, List<List<String>> chains, List<Slot> required) {
        var slots = new ArrayList<Slot[]>();
        for (var chain : chains) {
            Slot[] resolved = new Slot[chain.size()];
            for (int i = 0; i < resolved.length; i++) resolved[i] = names.get(chain.get(i)).current();
            slots.add(resolved);
        }
        for (Slot slot : required) slots.add(new Slot[] {slot});
        return new Chains(charge, slots.toArray(new Slot[0][]));
    }

    /**
     * The chains a unit of class c pays under: those of the charge it names, else, when it names none, of the class's
     * default; null when there is none, and the unit has no optional bytes. A charge that is not a name of the
     * installed budget, or one it no longer defines, admits nothing.
     */
    public Chains chains(Charge named, UnitClass c) {
        if (named == null) return defaults.get(c);
        return named instanceof ChargeSlot charge && charge.owner == this ? charge.byClass.get(c) : null;
    }

    /** The chains of the charge of this name for class c, or of the default when name is null; null when there is none. */
    public Chains chains(String name, UnitClass c) {
        if (name == null) return defaults.get(c);
        ChargeSlot charge = charges.get(name);
        return charge == null ? null : charge.byClass.get(c);
    }

    // ---- Scopes and instances ----------------------------------------------------------------------------------

    /** One-second bins in ascending order: a value and a part of it per second. */
    private static final long[] EMPTY_METERS = new long[0];
    private static final class Bins {
        private long[] seconds = EMPTY_METERS, a = EMPTY_METERS, b = EMPTY_METERS;
        private int n;
        private long totalA, totalB;

        void add(long second, long da, long db) {
            totalA = sat(totalA, da);
            totalB = sat(totalB, db);
            int i = n - 1;
            while (i >= 0 && seconds[i] > second) i--;
            if (i >= 0 && seconds[i] == second) {
                a[i] = sat(a[i], da);
                b[i] = sat(b[i], db);
                return;
            }
            if (n == seconds.length) {
                int next = Math.max(2, n * 2);
                seconds = Arrays.copyOf(seconds, next);
                a = Arrays.copyOf(a, next);
                b = Arrays.copyOf(b, next);
            }
            int at = i + 1;
            System.arraycopy(seconds, at, seconds, at + 1, n - at);
            System.arraycopy(a, at, a, at + 1, n - at);
            System.arraycopy(b, at, b, at + 1, n - at);
            seconds[at] = second;
            a[at] = da;
            b[at] = db;
            n++;
        }

        /** Drops the bins before first; the latest second dropped that held anything, else {@link Long#MIN_VALUE}. */
        long prune(long first) {
            int drop = 0;
            long latest = Long.MIN_VALUE;
            while (drop < n && seconds[drop] < first) {
                if (a[drop] != 0) latest = seconds[drop];
                totalA -= a[drop];
                totalB -= b[drop];
                drop++;
            }
            if (drop != 0) {
                n -= drop;
                System.arraycopy(seconds, drop, seconds, 0, n);
                System.arraycopy(a, drop, a, 0, n);
                System.arraycopy(b, drop, b, 0, n);
                if (n == 0) totalA = totalB = 0;
            }
            return latest;
        }

        long sum(long from) {
            if (n == 0 || seconds[0] >= from) return totalA;
            long sum = 0;
            for (int i = n - 1; i >= 0 && seconds[i] >= from; i--) sum = sat(sum, a[i]);
            return sum;
        }

        long part(long from) {
            if (n == 0 || seconds[0] >= from) return totalB;
            long sum = 0;
            for (int i = n - 1; i >= 0 && seconds[i] >= from; i--) sum = sat(sum, b[i]);
            return sum;
        }

        /** The sum of the bins from lo to hi, both included. */
        long range(long lo, long hi) {
            int low = 0, high = n;
            while (low < high) {
                int mid = (low + high) >>> 1;
                if (seconds[mid] < lo) low = mid + 1;
                else high = mid;
            }
            long sum = 0;
            for (int i = low; i < n && seconds[i] <= hi; i++) sum = sat(sum, a[i]);
            return sum;
        }
    }

    private static final Slot[] EMPTY_OWNERS = new Slot[0];
    private static final Instance[] EMPTY_INSTANCES = new Instance[0];
    /** What every account of the direction or of one outbound attachment sees, and the instances that live there. */
    public final class Scope {
        private long own, clipped, longest;
        private long retainedFrom = Long.MIN_VALUE;
        /** Only published attachments contribute to the totals across pipes. */
        private boolean published;
        private final Bins baseline = new Bins();
        private Instance[] at = EMPTY_INSTANCES;
        /** The window instances, which keep running sums of the baseline. */
        private final ArrayList<WindowInstance> windows = new ArrayList<>();
        /** What this attachment's units paid from each account, four meters per slot index, and the slot they belong to. */
        private long[] usage;
        private Slot[] usageOwner;
        private boolean ended;

        private Scope(boolean pipe) {
            usage = pipe ? EMPTY_METERS : null;
            usageOwner = pipe ? EMPTY_OWNERS : null;
        }

        /** The instance of slot here; null when there is none, also when the slot's index names another account now. */
        private Instance get(Slot slot) {
            int index = slot.index;
            Instance instance = index < at.length ? at[index] : null;
            return instance != null && instance.slot == slot ? instance : null;
        }

        private void set(Slot slot, long now) {
            if (ended) return;
            Instance instance = get(slot);
            if (instance == null) {
                if (slot.def() == null) return;
                if (slot.index >= at.length) at = Arrays.copyOf(at, Math.max(slot.index + 1, at.length * 2));
                instance = at[slot.index] = switch (slot.kind) {
                    case BALANCE -> new BalanceInstance(slot, this, now);
                    case WINDOW -> new WindowInstance(slot, this);
                    case OPEN -> new OpenInstance(slot, this);
                };
            }
            instance.set(slot.def(), now);
        }

        private void discard(Slot slot, long now) {
            Instance instance = get(slot);
            if (instance != null) {
                instance.end(now);
                at[slot.index] = null;
            }
            if (usage != null && slot.index < usageOwner.length && usageOwner[slot.index] == slot) usageOwner[slot.index] = null;
        }

        private void horizon() {
            longest = 0;
            windows.clear();
            for (Instance instance : at) {
                if (instance instanceof WindowInstance window) {
                    longest = Math.max(longest, window.seconds);
                    windows.add(window);
                }
            }
        }

        private void proved(long second, long ordinary, long now) {
            if (ordinary == 0) return;
            pruneBaseline(second(now));
            if (second < retainedFrom) return;
            baseline.add(second, ordinary, 0);
            for (WindowInstance window : windows) window.added(second, ordinary);
        }

        private void pruneBaseline(long current) {
            long first = current - longest;
            if (first <= retainedFrom) return;
            // Every window leaves the bins it no longer reads before the shared history drops them.
            for (WindowInstance window : windows) window.roll(current);
            baseline.prune(first);
            retainedFrom = first;
        }

        /** Preserve the old retention boundary on replacement, leaving an unused scope open to its first receipts. */
        private void pruneBeforeInstall(long current) {
            if (!windows.isEmpty() || retainedFrom != Long.MIN_VALUE) pruneBaseline(current);
        }

        private void use(Slot slot, int meter, long n) {
            if (usage == null || slot.discarded()) return;
            int index = slot.index;
            if (index >= usageOwner.length) {
                int size = Math.max(index + 1, usageOwner.length * 2);
                usageOwner = Arrays.copyOf(usageOwner, size);
                usage = Arrays.copyOf(usage, size * USAGE);
            }
            if (usageOwner[index] != slot) {
                usageOwner[index] = slot;
                Arrays.fill(usage, index * USAGE, (index + 1) * USAGE, 0);
            }
            int i = index * USAGE + meter - RESERVED;
            usage[i] = n < 0 ? usage[i] + n : sat(usage[i], n);
        }

        /** Copies what this attachment's units paid from slot into the meters from {@link #RESERVED}. */
        private void paid(Slot slot, long[] meters) {
            Arrays.fill(meters, 0);
            int index = slot.index;
            if (usage != null && index < usageOwner.length && usageOwner[index] == slot) {
                System.arraycopy(usage, index * USAGE, meters, RESERVED, USAGE);
            }
        }

        /** The attachment ended: its balances are void, and its parts in flight settle into its readings. */
        public void end() { Accounts.this.end(this); }

        /** Publishes an attachment prepared for handshake transfer and includes its readings in the totals. */
        public void publish() {
            if (published || ended) return;
            published = true;
            changes++;
            for (Instance instance : at) {
                if (instance == null) continue;
                var sum = instance.slot.sum;
                for (int i = 0; i < METERS; i++) sum[i] = sat(sum[i], instance.m[i]);
            }
        }

        /** Own bytes proved in this scope. */
        public long own() { return own; }
    }

    /** One account in one scope. */
    private abstract static class Instance {
        final Slot slot;
        final Scope scope;
        /** The parameters in force; null while frozen. */
        private Account p;
        private boolean ended;
        final long[] m = new long[METERS];

        Instance(Slot slot, Scope scope) {
            this.slot = slot;
            this.scope = scope;
        }

        final Account p() { return p; }

        final boolean ended() { return ended; }

        final boolean usable() { return p != null && !ended; }

        final void meter(int meter, long n) {
            m[meter] = n < 0 ? m[meter] + n : sat(m[meter], n);
            if (scope.published && slot.sum != null) slot.sum[meter] = n < 0 ? slot.sum[meter] + n : sat(slot.sum[meter], n);
        }

        /** Brings the instance to now before it is read or changed. */
        abstract void settle(long now);

        abstract long available(long now);

        /** Reserves n available bytes into the part table of payment. */
        void reserve(long n, Payment payment) {
            meter(RESERVED, n);
            payment.part(this, -1, n);
        }

        void prove(int tranche, long second, long n, long now) {
            meter(RESERVED, -n);
            meter(CONSUMED, n);
        }

        /** Unproved bytes of a known result return. */
        void back(int tranche, long n, long now) { meter(RESERVED, -n); }

        /** Unproved bytes of an unknown result stay as an upper estimate. */
        void unknown(int tranche, long second, long n, long now) {
            meter(RESERVED, -n);
            meter(UNRESOLVED, n);
        }

        final void set(Account next, long now) {
            settle(now);
            p = next;
            changed(next, now);
        }

        /** The parameters became next, null when frozen; the instance is settled to now. */
        abstract void changed(Account next, long now);

        void end(long now) {
            set(null, now);
            ended = true;
        }

        OptionalLong balance(long now) { return OptionalLong.empty(); }

        OptionalLong baseline(long now) { return OptionalLong.empty(); }

        OptionalLong inWindow(long now) { return OptionalLong.empty(); }
    }

    private static final class OpenInstance extends Instance {
        OpenInstance(Slot slot, Scope scope) { super(slot, scope); }

        @Override void settle(long now) { /* Open accounts have no timed balance. */ }
        @Override void changed(Account next, long now) { /* No parameters to refresh. */ }

        @Override long available(long now) { return usable() ? Long.MAX_VALUE : 0; }
    }

    private static final class WindowInstance extends Instance {
        /** Consumed and unresolved bytes by dispatch second, and the unresolved part of them. */
        private final Bins used = new Bins();
        private long seconds, discarded = Long.MIN_VALUE;
        /** The scope's proved ordinary bytes in the bins after edge; valid once rolled. */
        private long base, edge;
        private boolean rolled;

        WindowInstance(Slot slot, Scope scope) { super(slot, scope); }

        @Override void settle(long now) { /* Windows roll on demand. */ }

        @Override void changed(Account next, long now) {
            if (next != null && next.windowSeconds() != seconds) {
                if (seconds != 0) first(now);
                seconds = next.windowSeconds();
                rolled = false;
            }
        }

        /** Moves the window to the second current: the bins it leaves drop out of the running baseline sum. */
        void roll(long current) {
            long first = current - seconds;
            if (!rolled || first < edge) {
                base = scope.baseline.sum(first + 1);
                rolled = true;
            } else if (first > edge) {
                base -= scope.baseline.range(edge + 1, first);
            }
            edge = first;
        }

        /** Ordinary bytes were proved in the bin of second. */
        void added(long second, long n) {
            if (rolled && second > edge) base = sat(base, n);
        }

        private long first(long now) {
            long first = second(now) - seconds;
            discarded = Math.max(discarded, used.prune(first));
            return first;
        }

        private long base(long now) {
            roll(second(now));
            return base;
        }

        @Override long available(long now) {
            if (!usable()) return 0;
            long first = first(now);
            // A longer window that reaches back into discarded history admits nothing until it has passed.
            if (discarded >= first) return 0;
            long spent = sat(used.sum(first), m[RESERVED]);
            long allowance = p().allowance(base(now));
            if (Long.compareUnsigned(spent, allowance) >= 0) return 0;
            long left = allowance - spent;
            return left < 0 ? Long.MAX_VALUE : left;
        }

        private void charge(long second, long n, long unresolved, long now) {
            if (second < first(now)) discarded = Math.max(discarded, second);
            else used.add(second, n, unresolved);
        }

        @Override void prove(int tranche, long second, long n, long now) {
            super.prove(tranche, second, n, now);
            charge(second, n, 0, now);
        }

        @Override void unknown(int tranche, long second, long n, long now) {
            super.unknown(tranche, second, n, now);
            charge(second, n, n, now);
        }

        boolean unresolved(long now) { return used.part(first(now)) != 0; }

        @Override OptionalLong balance(long now) { return OptionalLong.of(usable() ? p().allowance(base(now)) : 0); }

        @Override OptionalLong baseline(long now) { return usable() ? OptionalLong.of(base(now)) : OptionalLong.empty(); }

        @Override OptionalLong inWindow(long now) { return usable() ? OptionalLong.of(used.sum(first(now))) : OptionalLong.empty(); }
    }

    private final class BalanceInstance extends Instance {
        private final BalanceMeter meter;
        private long lastOwn;
        // The tranches of a gated balance. A slot is free while its amount is 0; held: reserved bytes not yet settled.
        private long[] until, amount, used, held, order;
        private boolean[] expired;
        private long released;

        BalanceInstance(Slot slot, Scope scope, long now) {
            super(slot, scope);
            meter = new BalanceMeter(now);
            lastOwn = scope.own;
        }

        private boolean gated() { return usable() && p().gated(); }

        private boolean live(int t) { return amount[t] != 0 && !expired[t] && used[t] < amount[t]; }

        /** Whether any unspent tranche will still contribute to the expiry readings. */
        boolean lingers() {
            if (amount != null) for (int t = 0; t < amount.length; t++) if (live(t)) return true;
            return false;
        }

        @Override void settle(long now) {
            long before = meter.level();
            meter.accrue(now, scope.own - lastOwn);
            lastOwn = scope.own;
            meter(CREDITED, meter.level() - before);
            if (amount == null) return;
            for (int t = 0; t < amount.length; t++) {
                if (amount[t] != 0 && !expired[t] && now >= until[t]) {
                    expired[t] = true;
                    meter(EXPIRED, amount[t] - used[t]);
                    free(t);
                }
            }
        }

        private void free(int t) {
            if (held[t] == 0 && (expired[t] || used[t] == amount[t])) amount[t] = 0;
        }

        @Override long available(long now) {
            settle(now);
            if (!usable()) return 0;
            if (!p().gated()) return meter.level();
            long sum = 0;
            if (amount != null) for (int t = 0; t < amount.length; t++) if (live(t)) sum += amount[t] - used[t];
            return sum;
        }

        @Override void changed(Account next, long now) {
            boolean fresh = !meter.initialized() && next != null && next.ceiling() > 0;
            long before = fresh ? next.initial() : meter.level();
            meter.set(now, next);
            if (fresh) meter(CREDITED, before);
            // A lower ceiling discards the balance above it.
            meter(VOID, before - meter.level());
        }

        @Override void end(long now) {
            settle(now);
            meter(VOID, meter.drain());
            super.end(now);
            if (scope.published && lingers()) lingering.add(this);
        }

        @Override void reserve(long n, Payment payment) {
            if (p() == null || !p().gated()) {
                super.reserve(meter.take(n), payment);
                return;
            }
            meter(RESERVED, n);
            if (n == 0) payment.part(this, -1, 0);
            while (n != 0) {
                int oldest = -1;
                for (int t = 0; t < amount.length; t++) if (live(t) && (oldest < 0 || order[t] < order[oldest])) oldest = t;
                long part = Math.min(n, amount[oldest] - used[oldest]);
                used[oldest] += part;
                held[oldest] += part;
                payment.part(this, oldest, part);
                n -= part;
            }
        }

        @Override void prove(int tranche, long second, long n, long now) {
            super.prove(tranche, second, n, now);
            if (tranche >= 0) {
                held[tranche] -= n;
                free(tranche);
            }
        }

        @Override void unknown(int tranche, long second, long n, long now) {
            super.unknown(tranche, second, n, now);
            if (tranche >= 0) {
                held[tranche] -= n;
                free(tranche);
            }
        }

        @Override void back(int tranche, long n, long now) {
            settle(now);
            meter(RESERVED, -n);
            if (tranche >= 0) {
                held[tranche] -= n;
                if (!usable()) {
                    // Keep these bytes out of the tranche, including after the account thaws.
                    meter(VOID, n);
                } else {
                    used[tranche] -= n;
                    if (expired[tranche]) meter(EXPIRED, n);
                }
                free(tranche);
                return;
            }
            // A frozen or ended account takes nothing back.
            long kept = usable() ? meter.put(n) : 0;
            meter(VOID, n - kept);
        }

        void release(long length, long span, long now) {
            settle(now);
            if (!gated()) return;
            long take = Math.min(length, meter.level());
            if (take == 0) return;
            if (amount == null) {
                until = new long[MAX_TRANCHES];
                amount = new long[MAX_TRANCHES];
                used = new long[MAX_TRANCHES];
                held = new long[MAX_TRANCHES];
                order = new long[MAX_TRANCHES];
                expired = new boolean[MAX_TRANCHES];
            }
            int live = 0, free = -1;
            for (int t = 0; t < amount.length; t++) {
                if (live(t)) live++;
                else if (amount[t] == 0 && free < 0) free = t;
            }
            if (live >= MAX_TRANCHES) return;
            if (free < 0) {
                // Tranches that are spent or expired but still hold unsettled parts keep their slots.
                free = amount.length;
                int size = free * 2;
                until = Arrays.copyOf(until, size);
                amount = Arrays.copyOf(amount, size);
                used = Arrays.copyOf(used, size);
                held = Arrays.copyOf(held, size);
                order = Arrays.copyOf(order, size);
                expired = Arrays.copyOf(expired, size);
            }
            meter.take(take);
            meter(RELEASED, take);
            until[free] = now + span < now ? Long.MAX_VALUE : now + span;
            amount[free] = take;
            used[free] = held[free] = 0;
            expired[free] = false;
            order[free] = ++released;
        }

        void credit(long bytes, boolean to, long now) {
            settle(now);
            if (!usable()) return;
            long add = to ? Math.max(0, Math.min(bytes, p().ceiling()) - meter.level()) : bytes;
            meter(CREDITED, meter.put(add));
        }

        @Override OptionalLong balance(long now) { return OptionalLong.of(meter.level()); }
    }

    private Instance at(Scope pipe, Slot slot) {
        if (slot == null) return null;
        if (slot.scope == Account.Scope.DIRECTION) return direction.get(slot);
        return pipe == null ? null : pipe.get(slot);
    }

    /** The scope of a new outbound attachment: its pipe accounts start here. */
    public Scope attach() {
        Scope scope = prepareAttachment();
        scope.publish();
        return scope;
    }

    /** Prepares pipe accounts for receipt transfer. A failed attachment ends without publishing any readings. */
    public Scope prepareAttachment() {
        Scope scope = new Scope(true);
        long now = now();
        pruneLingering(now);
        for (Slot slot : slots) {
            if (slot != null && slot.def() != null && slot.scope == Account.Scope.PIPE) scope.set(slot, now);
        }
        scope.horizon();
        pipes.add(scope);
        return scope;
    }

    private void end(Scope pipe) {
        if (pipe.ended) return;
        changes++;
        long now = now();
        for (Instance instance : pipe.at) if (instance != null) instance.end(now);
        pipe.ended = true;
        pipes.remove(pipe);
        pruneLingering(now);
    }

    /** Retired balances report expiry of the tranche bytes that were never reserved. */
    private void pruneLingering(long now) {
        lingering.removeIf(balance -> {
            balance.settle(now);
            return !balance.lingers();
        });
    }

    /** Own bytes were proved on the direction and, when pipe is not null, on that attachment. */
    public void earn(Scope pipe, long bytes) {
        if (bytes == 0) return;
        changes++;
        direction.own = sat(direction.own, bytes);
        if (pipe != null) pipe.own = sat(pipe.own, bytes);
    }

    // ---- Transfers and conditions ------------------------------------------------------------------------------

    private Instance of(Scope pipe, AccountRef account) {
        return account instanceof Name name && name.owner() == this ? at(pipe, name.current()) : null;
    }

    /** Moves up to bytes of a gated balance into a tranche that expires after forUs microseconds. */
    public void release(Scope pipe, AccountRef account, long bytes, long forUs) {
        changes++;
        if (of(pipe, account) instanceof BalanceInstance balance) balance.release(bytes, forUs, now());
    }

    /** Adds bytes to a balance, or raises it to bytes when to is set. */
    public void credit(Scope pipe, AccountRef account, long bytes, boolean to) {
        changes++;
        if (of(pipe, account) instanceof BalanceInstance balance) balance.credit(bytes, to, now());
    }

    /** What the account can pay now for a unit of pipe: 2^64-1 for an open account. */
    public long left(Scope pipe, AccountRef account) {
        Instance instance = of(pipe, account);
        if (instance == null) return 0;
        return instance instanceof OpenInstance && instance.usable() ? -1L : instance.available(now());
    }

    /** The proved bytes the account paid. */
    public long consumed(Scope pipe, AccountRef account) {
        Instance instance = of(pipe, account);
        return instance == null ? 0 : instance.m[CONSUMED];
    }

    /** The own bytes proved in the account's scope. */
    public long earned(Scope pipe, AccountRef account) {
        Instance instance = of(pipe, account);
        return instance == null ? 0 : instance.scope.own;
    }

    // ---- Admission ---------------------------------------------------------------------------------------------

    /** What the chains admit for a unit of pipe: every chain must pay the whole increment. */
    public long room(Scope pipe, Chains chains) { return room(pipe, chains, now()); }

    private long room(Scope pipe, Chains chains, long now) {
        if (chains == null) return 0;
        long room = Long.MAX_VALUE;
        for (Slot[] chain : chains.chains) {
            long sum = 0;
            for (Slot slot : chain) {
                Instance instance = at(pipe, slot);
                if (instance != null) sum = Time.add(sum, instance.available(now));
            }
            room = Math.min(room, sum);
        }
        return room;
    }

    /**
     * Why the chains cannot pay want for a unit of pipe: the kind of the last account of the first chain that falls
     * short; null when they can.
     */
    public RuntimeReason shortfall(Scope pipe, Chains chains, long want) {
        if (chains == null) return want > 0 ? RuntimeReason.INSUFFICIENT_CREDIT : null;
        long now = now();
        for (Slot[] chain : chains.chains) {
            long sum = 0;
            for (Slot slot : chain) {
                Instance instance = at(pipe, slot);
                if (instance != null) sum = Time.add(sum, instance.available(now));
            }
            if (sum < want) {
                return chain[chain.length - 1].kind == Account.Kind.WINDOW ? RuntimeReason.OVERHEAD_LIMIT : RuntimeReason.INSUFFICIENT_CREDIT;
            }
        }
        return null;
    }

    // ---- Payments ----------------------------------------------------------------------------------------------

    private static final byte FREE = 0, OPEN = 1, COMMITTED = 2;

    private Payment[] payments = new Payment[8];
    private int paymentCount;
    private int[] free = new int[8];
    private int freeCount;

    /**
     * Opens a payment for units of pipe, null for the direction alone: their increments, in the order of their keys,
     * and the ordinary bytes of the dispatch that carries them. The handle names it until it is released or settled.
     */
    public long open(Scope pipe) {
        return beginPayment(pipe).handle();
    }

    private Payment beginPayment(Scope pipe) {
        Payment payment;
        if (freeCount != 0) {
            payment = payments[free[--freeCount]];
        } else {
            if (paymentCount == payments.length) payments = Arrays.copyOf(payments, paymentCount * 2);
            payment = payments[paymentCount] = new Payment(paymentCount);
            paymentCount++;
        }
        payment.open(pipe);
        return payment;
    }

    /** The payment handle names while it is in use; null for a handle it outlived. */
    private Payment payment(long handle) {
        int index = (int) handle - 1;
        if (index < 0 || index >= paymentCount) return null;
        Payment payment = payments[index];
        return payment.state != FREE && payment.handle() == handle ? payment : null;
    }

    private Payment open(long handle, String operation) {
        Payment payment = payment(handle);
        if (payment == null || payment.state != OPEN) throw new IllegalStateException("cannot " + operation + " a payment that is not open");
        return payment;
    }

    private void recycle(Payment payment) {
        payment.close();
        if (freeCount == free.length) free = Arrays.copyOf(free, freeCount * 2);
        free[freeCount++] = payment.index;
    }

    /**
     * The one payment entry: reserves the increment of one unit from every chain, its accounts in order, into payment.
     * An atomic increment is admitted whole or not at all; another is cut to what the chains admit. Accompanying
     * padding the unit asked for and its charge did not admit is clipped; it is counted when the payment is committed.
     * key: the unit's place in the dispatch, a unit following those with lower keys and those with its key admitted
     * before it. Returns the increment admitted.
     */
    public long admit(long payment, Chains chains, long want, boolean atomic, int key, long clipped) {
        if (want < 0 || clipped < 0) throw new IllegalArgumentException("negative increment");
        Payment into = open(payment, "admit into");
        changes++;
        long now = now();
        long take = want == 0 || chains == null ? 0 : room(into.pipe, chains, now);
        take = atomic ? (want <= take ? want : 0) : Math.min(want, take);
        if (take == 0 && clipped == 0) return 0;
        reserve(into, take == 0 ? null : chains, take, key, clipped, null, now);
        return take;
    }

    /** Reserves a unit that its chains admit, each account paying what it can in turn or what shares, when given, says. */
    private void reserve(Payment into, Chains chains, long take, int key, long clipped, List<ShapingReceipt.Share> shares, long now) {
        into.begin(key, take, clipped, chains);
        int next = 0;
        if (chains != null) {
            for (Slot[] chain : chains.chains) {
                long need = take;
                for (Slot slot : chain) {
                    var share = shares == null || slot.local ? null : shares.get(next++);
                    Instance instance = at(into.pipe, slot);
                    if (instance == null) continue;
                    long part = share != null ? share.paid() : Math.min(need, instance.available(now));
                    instance.reserve(part, into);
                    into.use(slot, RESERVED, part);
                    need -= part;
                }
                into.endChain();
            }
        }
        into.endUnit();
    }

    /** What the one unit of payment paid, for the accounts that take it over; null when it paid nothing. */
    public ShapingReceipt receipt(long payment) {
        Payment p = payment(payment);
        if (p == null || p.total == 0) return null;
        if (p.units != 1) throw new IllegalStateException("a receipt is for one unit");
        Chains chains = p.under[0];
        var shares = new ArrayList<ShapingReceipt.Share>();
        int at = 0;
        for (int c = 0; c < chains.chains.length; c++) {
            for (Slot slot : chains.chains[c]) {
                long paid = 0;
                while (at < p.parts && p.who[at].slot == slot) paid += p.bytes[at++];
                if (!slot.local) shares.add(new ShapingReceipt.Share(c, slot.name, slot.scope, slot.kind, paid));
            }
        }
        return new ShapingReceipt(chains.charge, shares);
    }

    /**
     * Takes over an increment of extra bytes that other accounts paid before this attachment existed: the same bytes
     * from the accounts of the same names, and all of them from each local account its class requires here. Returns the
     * open payment, or {@link #NONE} with nothing reserved when the charge is not defined the way it was paid or an
     * account falls short; another account that could help never does.
     */
    public long redeem(Scope pipe, UnitClass c, ShapingReceipt receipt, long extra, long clipped) {
        Chains chains = null;
        long now = now();
        if (extra != 0) {
            if (receipt == null) return NONE;
            chains = chains(receipt.charge(), c);
            if (chains == null || !covers(pipe, chains, receipt.shares(), extra, now)) return NONE;
        }
        changes++;
        Payment into = beginPayment(pipe);
        if (extra != 0 || clipped != 0) reserve(into, chains, extra, 0, clipped, receipt == null ? null : receipt.shares(), now);
        return into.handle();
    }

    /** Whether shares are the accounts of chains, each able to pay its own, and every chain pays the whole increment. */
    private boolean covers(Scope pipe, Chains chains, List<ShapingReceipt.Share> shares, long extra, long now) {
        int next = 0;
        for (int c = 0; c < chains.chains.length; c++) {
            long left = extra;
            for (Slot slot : chains.chains[c]) {
                long paid = extra;
                if (!slot.local) {
                    if (next == shares.size()) return false;
                    var share = shares.get(next++);
                    if (share.chain() != c || !share.account().equals(slot.name) || share.scope() != slot.scope
                            || share.kind() != slot.kind) return false;
                    paid = share.paid();
                }
                if (paid < 0 || paid > left) return false;
                left -= paid;
                if (paid == 0) continue;
                Instance instance = at(pipe, slot);
                if (instance == null || instance.available(now) < paid) return false;
            }
            if (left != 0) return false;
        }
        return next == shares.size();
    }

    /**
     * Takes over the messages of the handshakes run before an attachment and the parameters record after them as one
     * unit, each after those before it. Returns the open payments in that order, or null when one cannot be taken over:
     * every reservation is then back, newest first.
     */
    public long[] redeem(Scope pipe, HandshakeReceipts receipts, OfferReceipt offer) {
        var messages = receipts.messages();
        long[] payments = new long[messages.size() + 1];
        for (int i = 0; i < payments.length; i++) {
            if (i < messages.size()) {
                var message = messages.get(i);
                payments[i] = redeem(pipe, UnitClass.HANDSHAKE, message.payment(), message.extraBytes(), 0);
            } else {
                payments[i] = redeem(pipe, UnitClass.RECORD, offer.payment(), offer.extra(), offer.clipped());
            }
            if (payments[i] != NONE) continue;
            while (--i >= 0) release(payments[i]);
            return null;
        }
        return payments;
    }

    /** The increment admitted into the payment; 0 for a handle it outlived. */
    public long amount(long payment) {
        Payment p = payment(payment);
        return p == null ? 0 : p.total;
    }

    /** Whether the payment is open: it holds reservations that are neither committed nor released. */
    public boolean uncommitted(long payment) {
        Payment p = payment(payment);
        return p != null && p.state == OPEN;
    }

    /** Joins the units of other, which ends, into payment; they take key, and follow the units of payment with it. */
    public void absorb(long payment, long other, int key) {
        Payment into = open(payment, "absorb into");
        Payment from = open(other, "absorb");
        if (into == from || into.pipe != from.pipe) throw new IllegalStateException("payments have different owners");
        for (int u = 0; u < from.units; u++) into.copy(from, u, key);
        recycle(from);
    }

    /** Moves the units of payment with keys from lo up to hi, hi excluded, into a new payment, their keys less lo. */
    public long split(long payment, int lo, int hi) {
        Payment from = open(payment, "split");
        Payment into = beginPayment(from.pipe);
        for (int u = 0; u < from.units; u++) {
            if (from.key[u] >= lo && from.key[u] < hi) into.copy(from, u, from.key[u] - lo);
        }
        from.retain(lo, hi);
        return into.handle();
    }

    /** An uncommitted payment is withdrawn: everything returns, newest part first, and nothing is counted. */
    public void release(long payment) {
        Payment p = open(payment, "release");
        long now = now();
        changes++;
        for (int u = 0; u < p.units; u++) p.finish(u, 0, now);
        recycle(p);
    }

    /** Irreversible dispatch: the parts are bound to this second, and the shortfall and the clipped padding are counted. */
    public void commit(long payment) {
        Payment p = open(payment, "commit");
        changes++;
        p.order();
        p.second = second(now());
        p.state = COMMITTED;
        for (int u = 0; u < p.units; u++) {
            if (p.clip[u] != 0) {
                clipped = sat(clipped, p.clip[u]);
                if (p.pipe != null) p.pipe.clipped = sat(p.pipe.clipped, p.clip[u]);
            }
            int from = p.partStart(u);
            for (int c = p.chainStart(u); c < p.unitEnd[u]; c++) {
                long need = p.amount[u];
                for (int i = from; i < p.chainEnd[c]; i++) {
                    need -= p.bytes[i];
                    Instance instance = p.who[i];
                    // What reached this account and it did not pay goes down the chain.
                    if (need != 0 && (i + 1 == p.chainEnd[c] || p.who[i + 1] != instance)) {
                        instance.meter(SHORT, need);
                        p.use(instance.slot, SHORT, need);
                    }
                }
                from = p.chainEnd[c];
            }
        }
    }

    /** The committed payment moves to the bin of us, the time it was handed over before the session saw it. */
    public void dispatchedAt(long payment, long us) {
        Payment p = payment(payment);
        if (p == null || p.state != COMMITTED) throw new IllegalStateException("payment is not committed");
        p.second = second(us);
    }

    /**
     * The carrier proved ordinary more ordinary bytes and extra more increment bytes of the dispatch. A handle that
     * outlived its payment, a late or repeated receipt, has no effect.
     */
    public void progress(long payment, long ordinary, long extra) { report(payment, ordinary, extra, false, 0); }

    /**
     * The carrier's final result, after which the handle names nothing. The unproved bytes return, newest part first;
     * when the result is unknown, the first uncertain of them in dispatch order stay as an unresolved upper estimate
     * instead.
     */
    public void settle(long payment, long ordinary, long extra, boolean unknown, long uncertain) {
        report(payment, ordinary, extra, true, unknown ? uncertain : 0);
    }

    /** A final result that is known, or unknown for every unproved byte. */
    public void settle(long payment, long ordinary, long extra, boolean unknown) {
        settle(payment, ordinary, extra, unknown, Long.MAX_VALUE);
    }

    private void report(long payment, long ordinary, long extra, boolean terminal, long uncertain) {
        Payment p = payment(payment);
        if (p == null) return;
        if (p.state != COMMITTED || ordinary < 0 || extra < 0 || extra > p.total - p.provedTotal) {
            throw new IllegalStateException("invalid shaping receipt");
        }
        long now = now();
        changes++;
        direction.proved(p.second, ordinary, now);
        if (p.pipe != null) p.pipe.proved(p.second, ordinary, now);
        // A proved prefix fills the units in dispatch order.
        for (int u = 0; u < p.units; u++) {
            long more = Math.min(extra, p.amount[u] - p.proved[u]);
            if (more != 0) p.prove(u, p.proved[u] + more, now);
            extra -= more;
            if (terminal) {
                long kept = Math.min(uncertain, p.amount[u] - p.proved[u]);
                p.finish(u, kept, now);
                uncertain -= kept;
            }
        }
        if (terminal) recycle(p);
    }

    /**
     * What the units of one dispatch reserved: per unit, per chain, the bytes each account pays and the tranche they
     * came from. Pooled: its arrays grow to the widest dispatch and are kept.
     */
    private final class Payment {
        final int index;
        private int generation;
        private byte state = FREE;
        private Scope pipe;
        private long second, total, provedTotal;
        private int units, chains, parts;
        private boolean sorted;
        // Per unit: its key, increment, proved prefix, clipped padding and the end of its chains in chainEnd.
        private int[] key = new int[2], unitEnd = new int[2];
        private long[] amount = new long[2], proved = new long[2], clip = new long[2];
        // Per unit: the chains it pays under; null when it has no increment.
        private Chains[] under = new Chains[2];
        // Per chain: the end of its parts. Per part: the account, the tranche (-1: none) and the bytes.
        private int[] chainEnd = new int[4];
        private Instance[] who = new Instance[4];
        private int[] tranche = new int[4];
        private long[] bytes = new long[4];
        /** The other half of the arrays while the units are put in order. */
        private Payment scratch;

        Payment(int index) { this.index = index; }

        long handle() { return (long) generation << 32 | (index + 1L); }

        void open(Scope scope) {
            generation++;
            state = OPEN;
            pipe = scope;
            second = Long.MIN_VALUE;
            total = provedTotal = 0;
            units = chains = parts = 0;
            sorted = true;
        }

        void close() {
            state = FREE;
            pipe = null;
            Arrays.fill(who, 0, parts, null);
            Arrays.fill(under, 0, units, null);
            units = chains = parts = 0;
        }

        int chainStart(int u) { return u == 0 ? 0 : unitEnd[u - 1]; }

        int partStart(int u) {
            int c = chainStart(u);
            return c == 0 ? 0 : chainEnd[c - 1];
        }

        void use(Slot slot, int meter, long n) {
            if (pipe != null && n != 0) pipe.use(slot, meter, n);
        }

        /** Starts a unit that pays under charged, null without an increment. */
        void begin(int k, long take, long clipped, Chains charged) {
            if (units == key.length) {
                int size = units * 2;
                key = Arrays.copyOf(key, size);
                unitEnd = Arrays.copyOf(unitEnd, size);
                amount = Arrays.copyOf(amount, size);
                proved = Arrays.copyOf(proved, size);
                clip = Arrays.copyOf(clip, size);
                under = Arrays.copyOf(under, size);
            }
            if (units != 0 && key[units - 1] > k) sorted = false;
            key[units] = k;
            amount[units] = take;
            proved[units] = 0;
            clip[units] = clipped;
            under[units] = charged;
            total += take;
            if (charged != null) growParts(parts + charged.width);
        }

        private void growParts(int need) {
            if (need <= who.length) return;
            int size = Math.max(need, who.length * 2);
            who = Arrays.copyOf(who, size);
            tranche = Arrays.copyOf(tranche, size);
            bytes = Arrays.copyOf(bytes, size);
        }

        private void growChains() {
            if (chains == chainEnd.length) chainEnd = Arrays.copyOf(chainEnd, chains * 2);
        }

        void part(Instance instance, int t, long n) {
            growParts(parts + 1);
            who[parts] = instance;
            tranche[parts] = t;
            bytes[parts++] = n;
        }

        void endChain() {
            growChains();
            chainEnd[chains++] = parts;
        }

        void endUnit() { unitEnd[units++] = chains; }

        /** Appends unit u of other under key k. */
        void copy(Payment other, int u, int k) {
            int from = other.partStart(u);
            begin(k, other.amount[u], other.clip[u], other.under[u]);
            proved[units] = other.proved[u];
            for (int c = other.chainStart(u); c < other.unitEnd[u]; c++) {
                for (int i = from; i < other.chainEnd[c]; i++) part(other.who[i], other.tranche[i], other.bytes[i]);
                from = other.chainEnd[c];
                endChain();
            }
            endUnit();
        }

        /** Keeps only the units with keys outside lo up to hi, hi excluded, in their order. */
        void retain(int lo, int hi) {
            // Compacts in place: every write lands at or before what is read next.
            int keptUnits = 0, keptChains = 0, keptParts = 0, readChain = 0, readPart = 0;
            long kept = 0;
            for (int u = 0; u < units; u++) {
                int c1 = unitEnd[u];
                if (key[u] >= lo && key[u] < hi) {
                    if (c1 != readChain) readPart = chainEnd[c1 - 1];
                    readChain = c1;
                    continue;
                }
                for (int c = readChain; c < c1; c++) {
                    int p1 = chainEnd[c];
                    for (int i = readPart; i < p1; i++) {
                        who[keptParts] = who[i];
                        tranche[keptParts] = tranche[i];
                        bytes[keptParts++] = bytes[i];
                    }
                    readPart = p1;
                    chainEnd[keptChains++] = keptParts;
                }
                readChain = c1;
                key[keptUnits] = key[u];
                amount[keptUnits] = amount[u];
                proved[keptUnits] = proved[u];
                clip[keptUnits] = clip[u];
                under[keptUnits] = under[u];
                kept += amount[u];
                unitEnd[keptUnits++] = keptChains;
            }
            Arrays.fill(who, keptParts, parts, null);
            Arrays.fill(under, keptUnits, units, null);
            units = keptUnits;
            chains = keptChains;
            parts = keptParts;
            total = kept;
        }

        /** Puts the units in the order of their keys, those with one key in the order they came. */
        void order() {
            if (sorted) return;
            if (scratch == null) scratch = new Payment(-1);
            Payment s = scratch;
            s.units = s.chains = s.parts = 0;
            s.total = 0;
            // A dispatch has few distinct keys: a stable selection by key needs no extra state.
            int done = 0;
            int lowest = Integer.MIN_VALUE;
            while (done < units) {
                int next = Integer.MAX_VALUE;
                for (int u = 0; u < units; u++) if (key[u] >= lowest && key[u] < next) next = key[u];
                for (int u = 0; u < units; u++) {
                    if (key[u] == next) {
                        s.copy(this, u, next);
                        done++;
                    }
                }
                if (next == Integer.MAX_VALUE) break;
                lowest = next + 1;
            }
            int[] k = key, ue = unitEnd, ce = chainEnd, tr = tranche;
            long[] am = amount, pr = proved, cl = clip, by = bytes;
            Instance[] wh = who;
            Chains[] un = under;
            key = s.key; unitEnd = s.unitEnd; chainEnd = s.chainEnd; tranche = s.tranche;
            amount = s.amount; proved = s.proved; clip = s.clip; bytes = s.bytes; who = s.who; under = s.under;
            s.key = k; s.unitEnd = ue; s.chainEnd = ce; s.tranche = tr;
            s.amount = am; s.proved = pr; s.clip = cl; s.bytes = by; s.who = wh; s.under = un;
            Arrays.fill(s.who, 0, parts, null);
            Arrays.fill(s.under, 0, units, null);
            units = s.units;
            chains = s.chains;
            parts = s.parts;
            sorted = true;
        }

        /** The proved prefix of unit u's increment uses each chain's accounts in order. */
        void prove(int u, long to, long now) {
            int from = partStart(u);
            long before = proved[u];
            for (int c = chainStart(u); c < unitEnd[u]; c++) {
                long start = 0;
                for (int i = from; i < chainEnd[c]; i++) {
                    long fresh = Math.min(to, start + bytes[i]) - Math.max(before, start);
                    if (fresh > 0) {
                        who[i].prove(tranche[i], second, fresh, now);
                        use(who[i].slot, RESERVED, -fresh);
                        use(who[i].slot, CONSUMED, fresh);
                    }
                    start += bytes[i];
                }
                from = chainEnd[c];
            }
            provedTotal += to - before;
            proved[u] = to;
        }

        /** Ends unit u: the first unresolved of its unproved bytes stay as an estimate, the rest return. */
        void finish(int u, long unresolved, long now) {
            if (proved[u] == amount[u]) return;
            long known = proved[u] + unresolved;
            int c0 = chainStart(u);
            for (int c = unitEnd[u] - 1; c >= c0; c--) {
                long end = amount[u];
                int first = c == 0 ? 0 : chainEnd[c - 1];
                for (int i = chainEnd[c] - 1; i >= first; i--) {
                    long start = end - bytes[i];
                    long rest = end - Math.max(proved[u], start);
                    long back = Math.min(rest, end - Math.max(known, start));
                    end = start;
                    if (rest <= 0) continue;
                    back = Math.max(back, 0);
                    use(who[i].slot, RESERVED, -rest);
                    if (back != 0) who[i].back(tranche[i], back, now);
                    if (rest != back) {
                        who[i].unknown(tranche[i], second, rest - back, now);
                        use(who[i].slot, UNRESOLVED, rest - back);
                    }
                }
            }
            provedTotal += amount[u] - proved[u];
            proved[u] = amount[u];
        }
    }

    // ---- Readings ----------------------------------------------------------------------------------------------

    private void settleAll(long now) {
        for (Instance instance : direction.at) if (instance != null) instance.settle(now);
        for (Scope pipe : pipes) for (Instance instance : pipe.at) if (instance != null) instance.settle(now);
        pruneLingering(now);
    }

    private static AccountStats stats(Instance instance, long[] m, boolean levels, long now) {
        OptionalLong none = OptionalLong.empty();
        boolean open = instance == null || instance instanceof OpenInstance;
        return new AccountStats(levels && !open ? instance.balance(now) : none,
                levels && !open ? OptionalLong.of(instance.available(now)) : none,
                m[CREDITED], m[RELEASED], m[EXPIRED], m[VOID], m[RESERVED], m[CONSUMED], m[UNRESOLVED], m[SHORT],
                levels && instance != null ? instance.baseline(now) : none, levels && instance != null ? instance.inWindow(now) : none);
    }

    /**
     * The session's readings by name, of the budget's accounts or of the local ones: a direction account in full,
     * a pipe account as the sum over its attachments.
     */
    public Map<String, AccountStats> stats(boolean local) {
        long now = now();
        settleAll(now);
        var result = new LinkedHashMap<String, AccountStats>();
        for (Name name : sorted(local)) {
            Slot slot = name.named();
            if (slot == null) continue;
            if (slot.scope == Account.Scope.PIPE) {
                result.put(name.name, stats(null, slot.sum, false, now));
            } else {
                Instance instance = direction.get(slot);
                if (instance != null) result.put(name.name, stats(instance, instance.m, true, now));
            }
        }
        return result;
    }

    /**
     * One attachment's readings by name: its own pipe accounts in full, and of a direction account the reserved,
     * consumed, unresolved and short bytes its units paid.
     */
    public Map<String, AccountStats> stats(Scope pipe, boolean local) {
        long now = now();
        var result = new LinkedHashMap<String, AccountStats>();
        long[] paid = new long[METERS];
        for (Name name : sorted(local)) {
            Slot slot = name.named();
            if (slot == null) continue;
            if (slot.scope == Account.Scope.PIPE) {
                Instance instance = pipe.get(slot);
                if (instance == null) continue;
                instance.settle(now);
                result.put(name.name, stats(instance, instance.m, !instance.ended(), now));
            } else {
                pipe.paid(slot, paid);
                result.put(name.name, stats(null, paid, false, now));
            }
        }
        return result;
    }

    private List<Name> sorted(boolean local) {
        var all = new ArrayList<>((local ? localNames : names).values());
        all.sort(Comparator.comparing(name -> name.name));
        return all;
    }

    /** Accompanying padding asked for and not admitted, over the direction. */
    public long clippedBytes() { return clipped; }

    /** The same for one attachment. */
    public long clippedBytes(Scope pipe) { return pipe.clipped; }

    /** Whether no window account, of the direction or of a live attachment, holds an unresolved estimate inside its window. */
    public boolean exact() {
        long now = now();
        for (WindowInstance window : direction.windows) if (window.unresolved(now)) return false;
        for (Scope pipe : pipes) for (WindowInstance window : pipe.windows) if (window.unresolved(now)) return false;
        return true;
    }

    /** Changes whenever a reading may have changed for a reason other than the clock. */
    public long revision() { return changes; }

    /** Own bytes proved on the direction. */
    public long earned() { return direction.own; }
}
