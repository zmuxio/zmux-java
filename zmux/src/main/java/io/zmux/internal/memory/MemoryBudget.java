package io.zmux.internal.memory;

import static io.zmux.internal.memory.Attribution.Field.*;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.buffer.ReceiveLoans;
import io.zmux.internal.util.Seq;
import java.util.Objects;

import java.util.concurrent.atomic.AtomicLong;
import java.util.LinkedHashSet;
import java.util.TreeMap;
import java.util.IdentityHashMap;
import java.util.function.Consumer;
import io.zmux.PressureEvent;
import java.math.BigInteger;
import io.zmux.internal.loop.BufferPool;
import io.zmux.internal.loop.SerialCallbacks;
import io.zmux.internal.loop.SuspendedSessions;

/**
 * Physical commitments and grants shared by listeners and dials. No caller code runs under lock.
 */
public final class MemoryBudget implements SharedMemory {
    /** Standalone cores share returned blocks and the idle limit with default hosts. */
    public static final ReadBuf.SendPool DEFAULT_SEND_POOL = BufferPool.forHost(BufferPool.DEFAULT_IDLE_BYTES);

    private final Object lock = new Object();
    private static final AtomicLong NEXT = new AtomicLong();
    private final long order = NEXT.getAndIncrement();
    private volatile Thread settlement;
    private int settlementDepth;
    private long settlementGeneration;
    private java.util.ArrayList<Runnable> afterPackets;

    // Detach under the budget lock; callbacks run after the outermost cut opens.
    private java.util.ArrayList<Runnable> takeReleases() {
        var pending = afterPackets;
        afterPackets = null;
        return pending;
    }

    // A transfer owns a short, ordered reservation on each budget. Waiters
    // release the leaf monitor while waiting. Ordinary operations never take
    // a second lock or contend on a global transaction lock.
    private void awaitCut() {
        if (settlement == null || settlement == Thread.currentThread()) return;
        boolean interrupted = false;
        while (settlement != null) {
            try { lock.wait(); }
            catch (InterruptedException ex) { interrupted = true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private void seal() {
        synchronized (lock) {
            awaitCut();
            settlement = Thread.currentThread();
        }
    }

    private void unseal() {
        synchronized (lock) {
            if (settlementDepth != 0) return; // Nested in an ordered send grant.
            settlement = null;
            lock.notifyAll();
        }
    }
    private volatile long limit;
    public final BufferPool.Domain cache = new BufferPool.Domain(this::idleChange);

    private void idleChange(long bytes) {
        synchronized (lock) {
            awaitCut();
            cache.record(bytes);
            generation++;
        }
    }
    private LinkedHashSet<Subscription> subscribers;
    // Part of the budget object. The runner survives replacement, so a new
    // recipient cannot race the tail of an already executing callback.
    private Subscription hook;
    private long sequence; // All pressure transitions and sequence reads hold lock.
    private long coalesced, generation;
    private BigInteger wideUsed;
    private final Attribution totals = new Attribution(null);

    public io.zmux.MemorySnapshot snapshot() {
        synchronized (lock) {
            awaitCut();
            return new io.zmux.MemorySnapshot(limit, over, sequence, coalesced, cache.idleBytes(),
                    totals.snapshot(generation, used.get(), wideUsed != null));
        }
    }
    private java.util.ArrayList<Runnable> deferred;

    private void defer(Runnable task) {
        if (deferred == null) deferred = new java.util.ArrayList<>();
        deferred.add(task);
    }

    // Registration, serial runner, set node and two detached event slots.
    private static final long NOTIFICATION_BYTES = 1024;

    private final class Subscription implements AutoCloseable, Runnable {
        private final SerialCallbacks delivery = new SerialCallbacks();
        private Consumer<PressureEvent> callback;
        private PressureEvent pending;
        private boolean running;

        Subscription(Consumer<PressureEvent> callback) { this.callback = callback; }

        void offer(PressureEvent event) {
            if (pending != null) coalesced++;
            pending = event;
            if (running) return;
            running = true;
            defer(() -> delivery.execute(this));
        }

        @Override public void run() {
            for (;;) {
                Consumer<PressureEvent> recipient;
                boolean refund = false;
                PressureEvent event;
                synchronized (lock) {
                    awaitCut();
                    event = pending;
                    if (event == null) {
                        running = false;
                        refund = this != hook && callback == null;
                    }
                    pending = null;
                    recipient = callback;
                }
                if (refund) release(NOTIFICATION_BYTES);
                if (event == null) return;
                try { recipient.accept(event); }
                catch (RuntimeException | AssertionError ignored) { /* Continue to the latest transition. */ }
            }
        }

        private boolean unregister() {
            if (!subscribers.remove(this)) return false;
            callback = null;
            pending = null;
            return !running;
        }

        @Override public void close() {
            boolean refund;
            synchronized (lock) { awaitCut(); refund = unregister(); }
            if (refund) release(NOTIFICATION_BYTES);
        }
    }

    public final SuspendedSessions suspended = new SuspendedSessions(this);
    // One entry per distinct next-record price, independent of the number of sessions.
    // This is headroom, never a charge or an offer to a waiter.
    private final TreeMap<Long, Integer> turnovers = new TreeMap<>();

    // Under lock, once per change of a session's next-record price.
    private void replaceTurnover(long previous, long price) {
        if (previous != 0) {
            int count = Objects.requireNonNull(turnovers.get(previous));
            if (count == 1) turnovers.remove(previous);
            else turnovers.put(previous, count - 1);
        }
        if (price != 0) turnovers.merge(price, 1, Integer::sum);
    }

    /** Accounts waiting for their listener cap or pressure recovery to permit renewal. */
    private LinkedHashSet<ReceiveAccount> windowWaiters;
    /**
     * The committed bytes. Every change goes through {@link #addUsed} with the budget lock held, so
     * changes never race; pressure and room estimates read it without the lock.
     */
    private final AtomicLong used = new AtomicLong();

    /** Changes {@link #used} by delta; the caller holds the budget lock. */
    private void addUsed(long delta) {
        assert Thread.holdsLock(lock);
        if (delta == 0) return;
        generation++;
        if (wideUsed == null && (delta < 0 || delta <= Long.MAX_VALUE - used.get())) {
            if (used.addAndGet(delta) < 0) throw new IllegalStateException("negative commitment");
            return;
        }
        addWide(BigInteger.valueOf(delta));
    }

    private void addWide(BigInteger delta) {
        generation++;
        BigInteger total = (wideUsed == null ? BigInteger.valueOf(used.get()) : wideUsed).add(delta);
        wideUsed = total.bitLength() > 63 ? total : null;
        used.set(wideUsed == null ? total.longValue() : Long.MAX_VALUE);
    }

    private volatile boolean over;
    private final Runnable onChange;
    private TreeMap<Long, LinkedHashSet<Ticket>> waiting;
    private LinkedHashSet<Ticket> requests;
    private long nextTicket;
    private Ticket accumulating;

    private enum Interest { WINDOW, RECEIVE, REPLY }

    private final class Ticket {
        final ReceiveAccount account;
        final Object key;
        final long threshold, age;
        long amount, held;
        long dependent;
        boolean funded, indexed;
        boolean cancelled;
        final Runnable wake;
        Ticket(ReceiveAccount account, Object key, long amount, Runnable wake) {
            this.account = account;
            this.key = key;
            this.threshold = this.amount = amount;
            this.age = nextTicket++;
            this.wake = wake;
        }
    }
    private volatile java.util.ArrayList<Ticket> deliveries;
    private volatile long firstWaiting = Long.MAX_VALUE;
    private final java.util.IdentityHashMap<Object, CarrierCharge> carriers = new java.util.IdentityHashMap<>(1);
    private static final class CarrierCharge {
        long bytes;
        final LinkedHashSet<CarrierLease> leases = new LinkedHashSet<>();
        CarrierLease payer;
    }

    // A live lease can be unassigned during bootstrap. Move a shared charge
    // to the next live session under the same lock that retires the old one.
    private final class CarrierLease implements Carrier {
        private final Object identity;
        private final long local;
        private CarrierCharge held;
        private long history;
        private ReceiveAccount owner;

        CarrierLease(Object identity, long local, CarrierCharge held) {
            this.identity = identity;
            this.local = local;
            this.held = held;
        }

        @Override public void history(long bytes) {
            synchronized (lock) {
                awaitCut();
                if (held == null) return;
                if (bytes < 0 || bytes > local) throw new IllegalStateException("unfunded carrier history");
                totals.add(CARRIER_RESERVE, history - bytes);
                if (owner != null) owner.usage.local(CARRIER_RESERVE, history - bytes);
                history = bytes;
                generation++;
            }
        }

        @Override public void bind(Receive receive) {
            if (receive == null) return;
            if (receive.domain() != MemoryBudget.this) throw new IllegalArgumentException("carrier budget mismatch");
            synchronized (lock) {
                awaitCut();
                if (held == null || owner == receive) return;
                if (owner != null) throw new IllegalStateException("carrier already attributed");
                owner = (ReceiveAccount) receive;
                owner.carrier(local, 0);
                owner.usage.local(CARRIER_RESERVE, -history);
                if (held.payer == null) {
                    held.payer = this;
                    owner.carrier(0, held.bytes);
                }
                generation++;
            }
        }

        @Override public void run() {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (held == null) return;
                held.leases.remove(this);
                if (owner != null) {
                    owner.usage.local(CARRIER_RESERVE, history);
                    owner.carrier(-local, 0);
                }
                if (held.payer == this) {
                    Objects.requireNonNull(owner).carrier(0, -held.bytes);
                    held.payer = null;
                    for (var next : held.leases) {
                        if (next.owner == null) continue;
                        held.payer = next;
                        next.owner.carrier(0, held.bytes);
                        break;
                    }
                }
                totals.add(CARRIER, -local);
                totals.add(CARRIER_RESERVE, history - local);
                addUsed(-local);
                if (held.leases.isEmpty()) {
                    carriers.remove(identity);
                    totals.add(CARRIER, -held.bytes);
                    addUsed(-held.bytes);
                }
                held = null;
                owner = null;
                changed = updatePressure();
            }
            signal(changed);
        }
    }

    /** A larger declaration covers the connection until its last carrier is physically released. */
    @Override
    public Carrier acquireCarrier(Object connection, long bytes, long privateBytes) {
        if (bytes < 0 || privateBytes < 0) throw new IllegalArgumentException("negative carrier capacity");
        boolean changed;
        CarrierLease lease = null;
        synchronized (lock) {
            awaitCut();
            var held = carriers.get(connection);
            long extra = Math.max(0, bytes - (held == null ? 0 : held.bytes));
            if (extra <= Long.MAX_VALUE - privateBytes && privateBytes + extra <= room()) {
                if (held == null) {
                    held = new CarrierCharge();
                    carriers.put(connection, held);
                }
                lease = new CarrierLease(connection, privateBytes, held);
                held.leases.add(lease);
                held.bytes += extra;
                if (held.payer != null) held.payer.owner.carrier(0, extra);
                totals.add(CARRIER, extra + privateBytes);
                totals.add(CARRIER_RESERVE, privateBytes);
                addUsed(extra + privateBytes);
            }
            changed = updatePressure();
        }
        signal(changed);
        return lease;
    }

    /** @param limit bytes, {@link SharedMemory#UNLIMITED} = unlimited */
    public MemoryBudget(long limit, Runnable onChange) {
        this.limit = limit;
        this.onChange = onChange;
        cache.paused = over = limit == 0;
    }

    public AutoCloseable subscribePressure(Consumer<PressureEvent> callback) {
        java.util.Objects.requireNonNull(callback);
        boolean changed;
        Subscription sub;
        synchronized (lock) {
            awaitCut();
            if (NOTIFICATION_BYTES > room()) throw new IllegalStateException("insufficient budget for pressure registration");
            sub = new Subscription(callback);
            if (subscribers == null) subscribers = new LinkedHashSet<>();
            subscribers.add(sub);
            addUsed(NOTIFICATION_BYTES);
            changed = updatePressure();
        }
        signal(changed);
        return sub;
    }

    public void onPressure(Consumer<PressureEvent> callback) {
        synchronized (lock) {
            awaitCut();
            if (hook == null) {
                if (callback != null) hook = new Subscription(callback);
                return;
            }
            hook.pending = null;
            hook.callback = callback;
        }
    }

    public boolean exhausted() {
        synchronized (lock) { awaitCut(); return limit != UNLIMITED && room() == 0; }
    }

    public long pressureCoalesced() { synchronized (lock) { awaitCut(); return coalesced; } }

    @Override public MemoryBudget ledger() { return this; }
    @Override public long limit() { return limit; }

    public void limit(long bytes) {
        boolean changed;
        var recheck = new LinkedHashSet<Runnable>();
        synchronized (lock) {
            awaitCut();
            if (bytes != UNLIMITED && (wideUsed != null || bytes < used.get())) throw new IllegalArgumentException("memory budget below commitments");
            generation++;
            boolean lowered = bytes < limit;
            limit = bytes;
            if (lowered && waiting != null) {
                var terminal = new java.util.ArrayList<Ticket>();
                for (var bucket : waiting.values()) for (var ticket : bucket) {
                    if (!(ticket.key instanceof Interest) && ticket.account.decide(ticket.amount, ticket.amount,
                            ticket.dependent) == Decision.IMPOSSIBLE) terminal.add(ticket);
                }
                for (Ticket ticket : terminal) {
                    ticket.account.discard(ticket);
                    ticket.account.pending.remove(ticket.key);
                    recheck.add(ticket.wake);
                }
            }
            changed = updatePressure();
        }
        signal(changed, true);
        recheck.forEach(Runnable::run);
    }

    public Listener register(long growth) { return new Listener(growth); }

    /** Growth policy belongs to a listener. Registration reserves no admission bytes. */
    public final class Listener implements SharedMemory, AutoCloseable {
        private long growth;
        private boolean closed;

        private Listener(long growth) { this.growth = growth; }

        public void growth(long bytes) {
            synchronized (lock) { awaitCut(); growth = bytes; }
            signal(false, true);
        }

        @Override public MemoryBudget ledger() { return MemoryBudget.this; }
        @Override public long limit() { return ledger().limit(); }
        @Override public long used() { return ledger().used(); }
        @Override public boolean pressure() { return ledger().pressure(); }
        @Override public boolean tryCharge(long bytes) { return ledger().tryCharge(bytes); }
        @Override public void release(long bytes) { ledger().release(bytes); }
        @Override public Carrier acquireCarrier(Object connection, long bytes, long privateBytes) {
            return ledger().acquireCarrier(connection, bytes, privateBytes);
        }

        @Override public Receive reserveReceive(Admission plan) {
            return ledger().reserveReceive(this, plan);
        }

        @Override public void close() {
            synchronized (lock) { awaitCut(); closed = true; }
        }
    }

    @Override public long used() { synchronized (lock) { awaitCut(); return used.get(); } }

    @Override public boolean pressure() { synchronized (lock) { awaitCut(); return over; } }

    @Override public boolean tryCharge(long bytes) { return reserve(bytes, bytes, 1) >= 0; }

    @Override
    public void release(long bytes) {
        if (bytes == 0) return;
        if (bytes < 0) throw new IllegalArgumentException("negative release");
        boolean changed;
        synchronized (lock) {
            awaitCut();
            addUsed(-bytes);
            changed = updatePressure();
        }
        signal(changed);
    }

    private long reserve(long minimum, long wanted, long cost) {
        if (minimum < 0 || wanted < minimum || cost <= 0) throw new IllegalArgumentException("invalid reservation");
        if (wanted == 0) return 0;
        boolean changed;
        long granted;
        synchronized (lock) {
            awaitCut();
            granted = Math.min(wanted, room() / cost);
            if (granted < minimum) granted = -1;
            else addUsed(granted * cost);
            changed = updatePressure();
        }
        signal(changed);
        return granted;
    }

    @Override
    public Receive reserveReceive(Admission plan) { return reserveReceive(null, plan); }

    private Receive reserveReceive(Listener listener, Admission plan) {
        ReceiveAccount account = null;
        boolean changed;
        synchronized (lock) {
            awaitCut();
            if (listener != null && listener.closed) return null;
            var grant = plan.fit(room());
            if (grant != null) {
                account = new ReceiveAccount(listener, plan, grant);
                addUsed(account.charged());
            }
            changed = updatePressure();
        }
        signal(changed);
        return account;
    }

    private long room() {
        long bound = limit;
        return bound == UNLIMITED ? UNLIMITED : bound - Math.min(bound, used.get());
    }

    private final class ReceiveAccount implements Receive {
        private final Attribution usage = new Attribution(totals);
        private final long cost;
        private final long initialCredit, recordSize;
        private long turnover;
        private final long loanFloor, initialUniCost;
        private long working;
        private long credit;
        private long receiveStreams, localMetadata;
        private long sendPromised;
        private long sendLive;
        private long retained;
        private long optionalPaid;
        private long grants;
        private long pins, continuing;

        private void carrier(long local, long shared) {
            usage.local(CARRIER, local + shared);
            usage.local(CARRIER_RESERVE, local);
        }
        private long loaned;
        /** Room optional growth leaves unused. */
        private long keep;
        private volatile boolean closed;
        private IdentityHashMap<Object, Ticket> pending;
        private volatile Runnable roomReady;

        private final Listener listener;
        @Override public BufferPool.Domain cache() { return cache; }

        private final Admission.Grant initial;
        // Explicit raises may promise 2^60 slots. Their metadata alone can exceed long.
        private BigInteger raisedSlots;
        private long ordinaryMetadata;
        private long allocatedMetadata;

        @Override public void materialize(long delta) {
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                allocatedMetadata += delta;
                if (allocatedMetadata < 0) throw new IllegalStateException("negative direction backing");
                generation++;
                reconcile();
            }
        }

        ReceiveAccount(Listener listener, Admission plan, Admission.Grant grant) {
            this.listener = listener;
            initial = grant;
            initialCredit = credit = grant.window();
            cost = plan.cost();
            recordSize = plan.recordSize();
            priceTurnover(recordSize, 0);
            working = plan.working();
            loanFloor = plan.loanFloor();
            initialUniCost = plan.uniCost();
            receiveStreams = grant.slots();
            usage.set(OUTSTANDING, credit);
            reconcile();
        }

        @Override public Admission.Grant initial() { return initial; }

        @Override public boolean raiseSlots(long bidi, long bidiCost, long uni, long uniCost) {
            BigInteger price = BigInteger.valueOf(bidi).multiply(BigInteger.valueOf(bidiCost))
                    .add(BigInteger.valueOf(uni).multiply(BigInteger.valueOf(uniCost)));
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed || (limit != UNLIMITED && (price.bitLength() > 63 || price.longValue() > room())))
                    return false;
                if (raisedSlots == null && price.bitLength() <= 63 && price.longValue() <= Long.MAX_VALUE - charged()) {
                    receiveStreams += price.longValue();
                    reconcile();
                    addUsed(price.longValue());
                } else {
                    raisedSlots = raisedSlots == null ? price : raisedSlots.add(price);
                    usage.addWide(METADATA, price);
                    usage.addWide(WIDE_REFUND, price);
                    addWide(price);
                }
                changed = updatePressure();
            }
            signal(changed);
            return true;
        }

        @Override public MemoryBudget domain() { return MemoryBudget.this; }

        @Override public long window() {
            synchronized (lock) { awaitCut(); return credit; }
        }

        /** Optional growth yields to stream opens. */
        private long growthReserve() {
            return Math.max(keep, protectedRoom());
        }

        private void priceTurnover(long cap, long paid) {
            // The linear credit price includes fragment metadata. Compaction overlap
            // lives in the prepaid workspace, even with the original record unread.
            long unpaid = Math.max(0, cap - paid);
            long positions = Math.min(recordSize, unpaid);
            long price = positions > Long.MAX_VALUE / cost ? Long.MAX_VALUE : positions * cost;
            if (price == turnover) return;
            replaceTurnover(turnover, price);
            turnover = price;
        }

        private long optionalRoom() {
            if (over) return 0;
            if (limit == UNLIMITED) return UNLIMITED;
            long available = Math.max(0, room() - growthReserve());
            long turn = turnovers.isEmpty() ? 0 : turnovers.lastKey();
            return Math.max(0, available - turn - 1);
        }

        // Growth doesn't replace unread bytes, so the post-grant turnover price
        // is unchanged. The listener protects just this receiver's next record.
        private long allowance() {
            if (closed) return 0;
            return credit + Math.min(optionalRoom(), listenerRoom(turnover)) / cost;
        }

        @Override public long windowAllowance() {
            synchronized (lock) { awaitCut(); return allowance(); }
        }

        @Override public long growWindow(long wanted) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (wanted <= credit || wanted > allowance()) return credit;
                long previous = charged();
                credit = wanted;
                changed = book(previous);
            }
            signal(changed);
            return wanted;
        }

        @Override public long renew(long floor, long wanted, long capRoom, long eligible) {
            long granted;
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) return 0;
                long previous = charged();
                cancelInterest(Interest.WINDOW);
                long excess = Math.max(0, retained - working - Math.max(0, loaned - loanFloor));
                long retainedCredit = excess == 0 ? 0 : (excess - 1) / cost + 1;
                long target = wanted;
                long required = Math.max(floor, retainedCredit);
                wanted = Math.max(required, wanted);
                if (wanted <= credit) credit = wanted;
                else {
                    // Replacing earned credit may spend turnover room. An existing
                    // obligation can also draw on room reserved for opens.
                    if (required > credit) credit += payable(required - credit, cost, 0);
                    if (wanted > credit && credit >= required) {
                        long replacement = Math.min(wanted - credit, listenerRoom(0) / cost);
                        credit += payable(replacement, cost, growthReserve());
                    }
                }
                granted = credit;
                long withheld = Math.max(0, target - granted);
                priceTurnover(capRoom, Math.max(0, eligible - withheld));
                changed = book(previous);
                boolean creditWithheld = granted < wanted;
                if (creditWithheld && credit < required) {
                    removeWindowWaiter();
                    seek(Interest.WINDOW, cost, cost);
                } else {
                    waitForWindow(creditWithheld);
                }
            }
            signal(changed);
            return granted;
        }

        @Override public long reserveStreams(Object request, long wanted, long receive, long send) {
            long granted;
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) return 0;
                long previous = charged();
                long unit = receive + send;
                Ticket ticket = offer(request);
                if (ticket != null) {
                    if (!ticket.funded || ticket.amount != unit || wanted != 1) return 0;
                    discard(pending.remove(request));
                }
                var interest = receive == initialUniCost ? Interest.RECEIVE : Interest.REPLY;
                if (send == 0) cancelInterest(interest);
                granted = payable(wanted, unit, 0);
                receiveStreams += granted * receive;
                if (send != 0) localMetadata += granted * receive;
                sendPromised += granted * send;
                changed = book(previous);
                // Automatic incoming credit remains a target across live limit
                // increases. A refused local open has no such ongoing interest.
                if (granted < wanted && send == 0) seek(interest, unit, unit);
            }
            signal(changed);
            return granted;
        }

        @Override public void releaseStreams(long count, long receive, long send) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                long previous = charged();
                if (raisedSlots != null && send == 0) {
                    // The price of a GOAWAY retirement can exceed the public
                    // byte range too. Narrow only the ordinary funded residue.
                    BigInteger refund = BigInteger.valueOf(count).multiply(BigInteger.valueOf(receive));
                    BigInteger wide = raisedSlots.min(refund);
                    raisedSlots = raisedSlots.subtract(wide);
                    if (raisedSlots.signum() == 0) raisedSlots = null;
                    usage.addWide(METADATA, wide.negate());
                    usage.addWide(WIDE_REFUND, wide.negate());
                    addWide(wide.negate());
                    receiveStreams -= refund.subtract(wide).longValue();
                } else {
                    receiveStreams -= Math.multiplyExact(count, receive);
                }
                if (send != 0) localMetadata -= count * receive;
                sendPromised -= Math.multiplyExact(count, send);
                changed = book(previous);
            }
            signal(changed);
        }

        @Override public void claimSendFloor(long bytes) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) throw new IllegalStateException("send direction without an account");
                if (bytes > sendPromised - sendLive) throw new IllegalStateException("missing send floor");
                long previous = charged();
                sendLive += bytes;
                changed = book(previous);
            }
            signal(changed);
        }

        @Override public void returnSendFloor(long bytes) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                long previous = charged();
                sendLive -= bytes;
                changed = book(previous);
            }
            signal(changed);
        }

        @Override public void onRoom(Runnable ready) {
            synchronized (lock) {
                awaitCut();
                roomReady = ready;
                if (pending != null) for (var ticket : pending.values()) {
                    if (ticket.key instanceof Interest && !ticket.funded && !ticket.indexed) insertTicket(ticket);
                }
            }
            signal(false, true);
        }

        private void cancelInterest(Interest interest) {
            if (pending != null) discard(pending.remove(interest));
        }

        private void seek(Interest interest, long amount, long threshold) {
            if (pending == null) pending = new IdentityHashMap<>();
            var ticket = new Ticket(this, interest, threshold, () -> {
                Runnable ready = roomReady;
                if (ready != null) ready.run();
            });
            ticket.amount = amount;
            pending.put(interest, ticket);
            if (roomReady != null) insertTicket(ticket);
        }

        private long renewalThreshold() {
            return cost + Math.min(Long.MAX_VALUE - cost, growthReserve());
        }

        private void waitForWindow(boolean waiting) {
            if (waiting && listenerRoom(0) < cost) {
                if (windowWaiters == null) windowWaiters = new LinkedHashSet<>();
                windowWaiters.add(this);
            } else {
                removeWindowWaiter();
                if (waiting) seek(Interest.WINDOW, cost, renewalThreshold());
            }
        }

        private void removeWindowWaiter() {
            if (windowWaiters != null && windowWaiters.remove(this) && windowWaiters.isEmpty()) windowWaiters = null;
        }

        @Override public long pressureSequence() { synchronized (lock) { awaitCut(); return sequence; } }

        @Override public boolean pressure() {
            return MemoryBudget.this.pressure();
        }

        /** Exact-size packet backing remains charged until the last chunk or ticket settles. */
        @Override public boolean reserve(long bytes) { return reserve(bytes, false, PACKET_BACKING); }

        @Override public void await(Object request, long bytes, long dependent, Runnable retry) {
            if (bytes <= 0 || dependent < 0) throw new IllegalArgumentException("invalid need");
            java.util.Objects.requireNonNull(request);
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (pending == null) pending = new IdentityHashMap<>();
                Ticket old = pending.get(request);
                if (old != null && old.amount == bytes && old.dependent == dependent) return;
                discard(pending.remove(request));
                var ticket = new Ticket(this, request, bytes, retry);
                ticket.dependent = dependent;
                Decision decision = decide(bytes, bytes, dependent);
                if (decision == Decision.ENDED || decision == Decision.IMPOSSIBLE) {
                    enqueue(ticket);
                } else {
                    pending.put(request, ticket);
                    insertTicket(ticket);
                }
                changed = updatePressure();
            }
            signal(changed);
        }

        private void hold(Ticket ticket, long amount) {
            ticket.held += amount;
            ticket.funded = ticket.held == ticket.amount;
            grants += amount;
            addUsed(amount);
            reconcile();
        }

        private void discard(Ticket ticket) {
            if (ticket == null) return;
            ticket.cancelled = true;
            removeTicket(ticket);
            if (ticket.held == 0) return;
            grants -= ticket.held;
            addUsed(-ticket.held);
            reconcile();
        }

        private Ticket offer(Object request) {
            return pending == null || request == null ? null : pending.get(request);
        }

        @Override public long offered(Object request) {
            synchronized (lock) {
                awaitCut();
                Ticket t = offer(request);
                return t != null && t.funded ? t.amount : 0;
            }
        }

        // Convert an offer without an observable refund. A cancelled or stale
        // claimant never falls through to an unrelated grant.
        @Override public boolean claim(Object request, long amount, Use use) {
            synchronized (lock) {
                awaitCut();
                Ticket t = offer(request);
                if (t == null || !t.funded || t.amount != amount) return false;
                pending.remove(request);
                t.cancelled = true;
                grants -= amount;
                optionalPaid += amount;
                if (use == Use.PACKET) usage.add(PACKET_BACKING, amount);
                if (use == Use.RECEIPT) { usage.add(CONTINUING, amount); continuing += amount; }
                generation++;
                reconcile();
                return true;
            }
        }

        @Override public void withdraw(Object request) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (pending == null) return;
                var ticket = pending.remove(request);
                if (ticket == null) return;
                discard(ticket);
                changed = updatePressure();
            }
            signal(changed);
        }

        @Override public boolean grow(long bytes) { return reserve(bytes, true, null); }

        private boolean reserve(long bytes, boolean growth, Attribution.Field kind) {
            if (bytes < 0) throw new IllegalArgumentException("negative backing");
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) return false;
                if (room() - (growth ? protectedRoom() : 0) < bytes) return false;
                changed = charge(bytes, kind);
            }
            signal(changed);
            return true;
        }

        @Override public boolean reserveReceiveView(long bytes) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                // If a zero-copy view would spend the next replacement, use
                // the compact representation already funded by this position.
                if (closed || bytes < 0 || bytes > optionalRoom()) return false;
                changed = charge(bytes, null);
            }
            signal(changed);
            return true;
        }

        private boolean charge(long bytes, Attribution.Field kind) {
            optionalPaid += bytes;
            if (kind != null) usage.add(kind, bytes);
            if (kind == CONTINUING || kind == NATIVE || kind == FOREIGN) continuing += bytes;
            reconcile();
            addUsed(bytes);
            return updatePressure();
        }

        @Override public void release(long bytes) { releaseOptional(bytes, PACKET_BACKING); }

        @Override public long reservedBytes() {
            synchronized (lock) { awaitCut(); return subtotal(); }
        }

        private long subtotal() {
            long base = charged() + grants;
            if (usage.get(CARRIER) > Long.MAX_VALUE - base) return Long.MAX_VALUE;
            base += usage.get(CARRIER);
            if (optionalPaid > Long.MAX_VALUE - base) return Long.MAX_VALUE;
            base += optionalPaid;
            if (raisedSlots == null) return base;
            if (raisedSlots.bitLength() > 63 || raisedSlots.longValue() > Long.MAX_VALUE - base)
                return Long.MAX_VALUE;
            return base + raisedSlots.longValue();
        }

        @Override public Decision decide(long wanted, long minimum, long dependent) {
            synchronized (lock) {
                awaitCut();
                if (closed) return Decision.ENDED;
                if (wanted <= room()) return Decision.GRANTABLE;
                if (minimum <= room()) return Decision.DIVISIBLE;
                // Only commitments that cannot retire while this endpoint is
                // alive establish impossibility. Independent endpoints may close.
                long committed = Math.max(initialCredit, usage.get(OUTSTANDING));
                long positions = Math.min(credit, committed);
                long floor = working + positions * cost + (receiveStreams - localMetadata);
                long available = limit - floor - usage.get(CARRIER);
                if (raisedSlots != null && (raisedSlots.bitLength() > 63 || raisedSlots.longValue() > available))
                    return Decision.IMPOSSIBLE;
                if (raisedSlots != null) available -= raisedSlots.longValue();
                return dependent > available || minimum > available - dependent
                        ? Decision.IMPOSSIBLE : Decision.TEMPORARY;
            }
        }

        @Override public long netReleasable() {
            synchronized (lock) { awaitCut(); return usage.refundable(); }
        }

        @Override public io.zmux.SessionMemory snapshot() {
            synchronized (lock) {
                awaitCut();
                long total = subtotal();
                boolean overflow = total == Long.MAX_VALUE && (raisedSlots == null ? BigInteger.ZERO : raisedSlots)
                        .add(BigInteger.valueOf(charged())).add(BigInteger.valueOf(optionalPaid))
                        .add(BigInteger.valueOf(usage.get(CARRIER))).bitLength() > 63;
                return usage.snapshot(generation, total, overflow);
            }
        }

        @Override public void sends(long leased, long preamble, long preambleFlight, long send, long gap) {
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                usage.set(LEASE, leased);
                usage.set(PREAMBLE, preamble);
                usage.set(PREAMBLE_FLIGHT, preambleFlight);
                usage.set(SEND, send);
                usage.set(GAP, gap);
                generation++;
            }
        }

        @Override public void received(long buffered, long outstanding) {
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                usage.set(RECEIVE, buffered);
                usage.set(OUTSTANDING, outstanding);
                generation++;
            }
        }

        @Override public void flight(long bytes) {
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                usage.set(FLIGHT, bytes);
                generation++;
            }
        }

        // The session owner has validated the operation before starting a
        // packet cut. Nested queue removals and admissions publish together.
        @Override public void beginSettlement() {
            synchronized (lock) {
                awaitCut();
                if (settlementDepth++ == 0) {
                    settlement = Thread.currentThread();
                    settlementGeneration = generation;
                }
            }
        }

        @Override public void afterPackets(Runnable release) {
            synchronized (lock) {
                awaitCut();
                if (settlementDepth == 0) throw new IllegalStateException("missing packet transaction");
                if (afterPackets == null) afterPackets = new java.util.ArrayList<>();
                afterPackets.add(release);
            }
        }

        @Override public void endSettlement() {
            boolean changed;
            java.util.ArrayList<Runnable> returned;
            synchronized (lock) {
                if (settlement != Thread.currentThread() || settlementDepth <= 0) throw new IllegalStateException();
                if (--settlementDepth != 0) return;
                changed = updatePressure();
                if (settlementGeneration != generation) generation = settlementGeneration + 1;
                returned = takeReleases();
                settlement = null;
                lock.notifyAll();
            }
            try { if (returned != null) returned.forEach(Runnable::run); }
            finally { signal(changed); }
        }

        @Override public void packets(long send, long received, long entries, long metadata, long capacity) {
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                usage.set(PACKET_SEND, send);
                usage.set(PACKET_RECEIVE, received);
                usage.set(ENTRIES, entries);
                usage.set(DESCRIPTORS, metadata);
                usage.set(CAPACITY, capacity);
                generation++;
            }
        }

        @Override public void pinned(long delta) {
            synchronized (lock) {
                awaitCut();
                pins += delta;
                if (pins < 0) throw new IllegalStateException("negative external obligation");
                reconcile();
                generation++;
            }
        }

        @Override public void capsule(long delta) {
            synchronized (lock) {
                awaitCut();
                generation++;
                usage.add(CAPSULE, delta);
            }
        }

        @Override public void workspace(long delta) {
            synchronized (lock) {
                awaitCut();
                generation++;
                usage.add(ACTIVE, delta);
                reconcile();
            }
        }

        private void reconcile() {
            long receive = chargedReceive() - retained;
            long metadata = Math.min(receive, receiveStreams);
            long creditReserve = Math.max(0, credit * cost - Math.max(0, retained - loaned));
            long workspace = receive - metadata - creditReserve + Math.max(sendLive, sendPromised);
            usage.set(CREDIT, creditReserve);
            long reserve = Math.max(0, metadata - allocatedMetadata) + grants;
            usage.add(METADATA, reserve - ordinaryMetadata);
            ordinaryMetadata = reserve;
            usage.set(WORKSPACE, Math.max(0, workspace - usage.get(ACTIVE)));
            usage.set(LOANS, loaned);
            // Close returns unresolved credit, metadata, unclaimed grants and
            // all unpinned storage. Continuing owners and external roots each
            // retain their exact commitment until their final release.
            long refund = closed ? 0 : charged() + grants + optionalPaid - loaned - continuing - pins;
            usage.set(RELEASABLE, Math.max(0, refund));
        }

        @Override public long viewRoom() { synchronized (lock) { awaitCut(); return closed ? 0 : room(); } }
        @Override public boolean reserveContinuing(long bytes, boolean growth) { return reserve(bytes, growth, CONTINUING); }
        @Override public void releaseContinuing(long bytes) { releaseOptional(bytes, CONTINUING); }
        @Override public boolean reserveNative(long bytes) { return reserve(bytes, false, NATIVE); }
        @Override public void releaseNative(long bytes) { releaseOptional(bytes, NATIVE); }
        @Override public boolean transfer(ReadBuf.Move move, ReadBuf.Account destination, long view) {
            var to = (ReceiveAccount) destination.recipient();
            MemoryBudget target = to.domain();
            MemoryBudget first = order <= target.order ? MemoryBudget.this : target;
            MemoryBudget last = first == target ? MemoryBudget.this : target;
            long bytes = move.bytes();
            long descriptor = ReceiveLoans.DESCRIPTOR;
            long replacement = move.packed() ? bytes : 0;
            boolean sourceChanged, targetChanged = false;
            if (view < 0 || view > Long.MAX_VALUE - bytes) return false;

            // Root exclusivity was obtained before either budget. No two
            // budget locks are held together. Seal in a stable order, then
            // perform the infallible debit, credit and owner switch.
            first.seal();
            if (first != last) last.seal();
            try {
                long previous = charged();
                long retainedAfter = retained - descriptor - replacement;
                long loanAfter = loaned - descriptor - replacement;
                if (to.closed || loanAfter < 0 || retainedAfter < 0
                        || (!move.packed() && (optionalPaid < bytes || pins < bytes))) return false;
                long receiveAfter = closed ? 0 : credit * cost + receiveStreams + working + Math.max(0, loanAfter - loanFloor);
                long refund = chargedReceive() - Math.max(receiveAfter, retainedAfter) + (move.packed() ? 0 : bytes);
                long required = bytes + view;
                if (target.room() < required - (first == last ? refund : 0)) return false;

                // All remaining actions are private, non-allocating owner
                // changes. Old credit stays funded if the source is live.
                synchronized (lock) {
                    awaitCut();
                    retained = retainedAfter;
                    loaned = loanAfter;
                    if (!move.packed()) {
                        pins -= bytes;
                        optionalPaid -= bytes;
                        if (move.packet()) usage.add(PACKET_BACKING, -bytes);
                    }
                    to.optionalPaid += required;
                    to.usage.add(FOREIGN, bytes);
                    to.continuing += bytes;
                    reconcile();
                    to.reconcile();
                    move.install(destination);
                    addUsed(charged() - previous - (replacement == 0 ? bytes : 0));
                    if (first == last) addUsed(required);
                    sourceChanged = updatePressure();
                }
                if (first != last) synchronized (target.lock) {
                    target.addUsed(required);
                    targetChanged = target.updatePressure();
                }
            } finally {
                if (first != last) last.unseal();
                first.unseal();
            }
            move.detach();
            move.publish();
            signal(sourceChanged);
            if (first != last) target.signal(targetChanged);
            return true;
        }

        @Override public boolean reserveForeign(long bytes) { return reserve(bytes, false, FOREIGN); }
        @Override public void releaseForeign(long bytes) { releaseOptional(bytes, FOREIGN); }
        @Override public long sendBlocks(Object request, long max, long min, int unit, boolean quote) {
            boolean changed;
            long blocks;
            synchronized (lock) {
                awaitCut();
                if (closed) return 0;
                Ticket t = offer(request);
                boolean funded = t != null && t.funded && t.amount == unit;
                blocks = Math.min(max, room() / unit + (funded ? 1 : 0));
                if (blocks < min || blocks == 0) return 0;
                if (quote) return blocks;
                if (funded) claim(request, unit, Use.VIEW);
                changed = charge((blocks - (funded ? 1 : 0)) * unit, null);
            }
            signal(changed);
            return blocks;
        }

        @Override public boolean reserveView(long bytes) { return reserve(bytes, false, null); }
        @Override public void releaseView(long bytes) { releaseOptional(bytes, null); }

        private void releaseOptional(long bytes, Attribution.Field kind) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (kind != null) usage.add(kind, -bytes);
                if (kind == CONTINUING || kind == NATIVE || kind == FOREIGN) continuing -= bytes;
                optionalPaid -= bytes;
                reconcile();
                addUsed(-bytes);
                changed = updatePressure();
            }
            signal(changed);
        }

        @Override public boolean reserveLoan(long bytes, long descriptor) {
            return borrow(bytes, descriptor, null, null);
        }

        @Override public boolean borrow(long bytes, long descriptor, Object request, Runnable wake) {
            boolean changed;
            boolean granted;
            synchronized (lock) {
                awaitCut();
                if (closed) return false;
                long previous = charged();
                if (request != null && pending != null) discard(pending.remove(request));
                long requested = bytes + descriptor;
                long needed = Math.max(0, loaned + requested - loanFloor) - Math.max(0, loaned - loanFloor);
                long chargedReceive = chargedReceive();
                long extra = Math.max(needed - (chargedReceive - receiveCommitted()),
                        descriptor - (chargedReceive - retained));
                granted = extra <= room();
                if (granted) {
                    loaned += requested;
                    retained += descriptor;
                    changed = book(previous);
                } else {
                    if (request != null && decide(extra, extra) != Decision.IMPOSSIBLE) {
                        if (pending == null) pending = new IdentityHashMap<>();
                        var ticket = new Ticket(this, request, extra, wake);
                        pending.put(request, ticket);
                        insertTicket(ticket);
                    }
                    changed = updatePressure();
                }
            }
            signal(changed);
            return granted;
        }

        @Override public void releaseLoan(long bytes, long descriptor) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                long previous = charged();
                loaned -= bytes + descriptor;
                retained -= descriptor;
                changed = book(previous);
            }
            signal(changed);
        }

        private long receiveCommitted() { return closed ? 0 : credit * cost + receiveStreams + working + Math.max(0, loaned - loanFloor); }

        private long chargedReceive() { return Math.max(receiveCommitted(), retained); }

        private long charged() { return chargedReceive() + Math.max(sendPromised, sendLive); }

        private long payable(long wanted, long unit, long reserve) {
            if (wanted == 0) return 0;
            long available = limit == UNLIMITED ? UNLIMITED : Math.max(0, room() - reserve);
            return Math.min(wanted, available / unit);
        }

        private long listenerRoom(long reserve) {
            if (over) return 0;
            long representable = Long.MAX_VALUE - charged();
            long cap = listener == null ? -1 : listener.growth;
            if (cap < 0 || (cap == 0 && limit == UNLIMITED)) return representable;
            if (cap == 0) cap = limit / 4;
            long added = Math.max(0, credit - initialCredit) * cost;
            long remaining = Math.max(0, cap - added);
            long available = Math.max(0, remaining - reserve);
            return Math.min(representable, available);
        }

        @Override public void keepFree(long bytes) {
            if (bytes < 0) throw new IllegalArgumentException("negative reserve");
            synchronized (lock) { awaitCut(); keep = bytes; }
        }

        private boolean book(long previous) {
            reconcile();
            long delta = charged() - previous;
            if (delta == 0) generation++; // Reserve converted to live storage or vice versa.
            else addUsed(delta);
            return updatePressure();
        }

        @Override public boolean tryRetainReceive(long bytes) {
            synchronized (lock) {
                awaitCut();
                if (closed) return false;
                if (bytes > receiveCommitted() - receiveStreams - retained) return false;
                retained += bytes;
                generation++;
                reconcile();
                return true;
            }
        }

        @Override public void releaseRetainedReceive(long bytes) {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                long previous = charged();
                retained -= bytes;
                generation++;
                changed = book(previous);
            }
            signal(changed);
        }

        @Override public void close() {
            boolean changed;
            synchronized (lock) {
                awaitCut();
                if (closed) return;
                long previous = charged();
                closed = true;
                priceTurnover(0, 0);
                if (pending != null) {
                    pending.values().forEach(this::discard);
                    pending = null;
                }
                removeWindowWaiter();
                roomReady = null;
                for (var field : new Attribution.Field[] { LEASE, PREAMBLE, PREAMBLE_FLIGHT, SEND, GAP,
                        RECEIVE, OUTSTANDING, FLIGHT, PACKET_SEND, PACKET_RECEIVE, ENTRIES, DESCRIPTORS, CAPACITY })
                    usage.set(field, 0);
                if (raisedSlots != null) {
                    usage.addWide(METADATA, raisedSlots.negate());
                    usage.addWide(WIDE_REFUND, raisedSlots.negate());
                    addWide(raisedSlots.negate());
                    raisedSlots = null;
                }
                credit = receiveStreams = sendPromised = working = allocatedMetadata = 0;
                changed = book(previous);
            }
            signal(changed, true);
        }
    }

    private boolean updatePressure() {
        if (settlementDepth != 0) return false;
        assign();
        boolean previous = over;
        over = limit != UNLIMITED && (room() == 0 || (previous && used.get() >= limit - limit / 4));
        if (previous == over) return false;
        cache.paused = over;
        if (over) defer(cache::purge);
        sequence++;
        boolean notifyHook = hook != null && hook.callback != null;
        if (notifyHook || (subscribers != null && !subscribers.isEmpty())) {
            PressureEvent event = new PressureEvent(sequence, over, used.get(), limit);
            if (notifyHook) hook.offer(event);
            if (subscribers != null) for (var sub : subscribers) sub.offer(event);
        }
        return true;
    }

    private void signal(boolean changed) {
        signal(changed, false);
    }

    private void signal(boolean changed, boolean windowChanged) {
        if (settlement == Thread.currentThread() && settlementDepth != 0) return;
        if (changed) {
            java.util.ArrayList<Runnable> work;
            synchronized (lock) {
                awaitCut();
                work = deferred;
                deferred = null;
            }
            if (work != null) work.forEach(Runnable::run);
        }
        if (changed && onChange != null) onChange.run();
        if (changed && over) suspended.reconcile();
        if (!changed && !windowChanged && deliveries == null && firstWaiting > room()) return;
        java.util.ArrayList<Ticket> batch;
        boolean transitioned;
        synchronized (lock) {
            awaitCut();
            if ((changed || windowChanged) && windowWaiters != null) {
                var iterator = windowWaiters.iterator();
                while (iterator.hasNext()) {
                    var account = iterator.next();
                    if (account.roomReady == null || account.listenerRoom(0) < account.cost) continue;
                    iterator.remove();
                    account.seek(Interest.WINDOW, account.cost, account.renewalThreshold());
                }
                if (windowWaiters.isEmpty()) windowWaiters = null;
            }
            transitioned = updatePressure();
            batch = deliveries;
            deliveries = null;
        }
        if (transitioned) signal(true);
        if (batch != null) for (Ticket ticket : batch) {
            synchronized (lock) { awaitCut(); if (ticket.cancelled) continue; }
            ticket.wake.run();
        }
    }

    private void enqueue(Ticket ticket) {
        if (deliveries == null) deliveries = new java.util.ArrayList<>();
        deliveries.add(ticket);
    }

    /** Assign before unlocking the refund, including when cancellation returns an unused offer. */
    private void assign() {
        while (waiting != null && !waiting.isEmpty()) {
            if (accumulating != null) {
                // After one younger request has passed the oldest positive
                // need, the following refunds belong to that older request.
                Ticket aged = accumulating;
                if (room() == 0) return;
                aged.account.hold(aged, Math.min(room(), aged.amount - aged.held));
                if (!aged.funded) return;
                removeTicket(aged);
                enqueue(aged);
                continue;
            }
            if (waiting.firstKey() > room()) return;
            // The first key fits, so there is at least one non-empty bucket.
            var buckets = waiting.headMap(room(), true).values().iterator();
            Ticket oldest = Seq.first(buckets.next());
            while (buckets.hasNext()) {
                Ticket head = Seq.first(buckets.next());
                if (head.age < oldest.age) oldest = head;
            }
            if (requests != null && !requests.isEmpty()) {
                Ticket head = Seq.first(requests);
                if (head.age < oldest.age && head.amount > room()) accumulating = head;
            }
            removeTicket(oldest);
            ReceiveAccount account = oldest.account;
            account.hold(oldest, oldest.amount);
            enqueue(oldest);
        }
    }

    private long protectedRoom() {
        if (requests == null || requests.isEmpty()) return 0;
        Ticket first = Seq.first(requests);
        return first.amount - first.held;
    }

    private void insertTicket(Ticket ticket) {
        if (waiting == null) waiting = new TreeMap<>();
        waiting.computeIfAbsent(ticket.threshold, key -> new LinkedHashSet<>()).add(ticket);
        ticket.indexed = true;
        if (!(ticket.key instanceof Interest)) {
            if (requests == null) requests = new LinkedHashSet<>();
            requests.add(ticket);
        }
        firstWaiting = waiting.firstKey();
    }

    private void removeTicket(Ticket ticket) {
        if (ticket == null || !ticket.indexed) return;
        if (ticket == accumulating) accumulating = null;
        ticket.indexed = false;
        var entries = waiting.get(ticket.threshold);
        entries.remove(ticket);
        if (entries.isEmpty()) waiting.remove(ticket.threshold);
        if (requests != null) requests.remove(ticket);
        firstWaiting = waiting.isEmpty() ? Long.MAX_VALUE : waiting.firstKey();
    }

    /**
     * Per-session send accounting. The loop publishes queue sizes, while the
     * producer holding a direction's turn may reserve and publish ring data.
     * A budgeted session uses the ledger's own settlement cut. The unbudgeted
     * driver only needs the session monitor. Neither side reads the other's queue.
     */
    public abstract static class SendLedger {
        public static final long SMALL = 64L << 10;

        /** Physical prices and prepaid storage of one sending direction. */
        public interface Backing {
            int reservePrefix(int max, int min, int tail, ReadBuf input);
            long writableBytes(int tail);
        }

        /** Logical state embedded in one direction, independent of the queue representation. */
        public abstract static class Direction {
            private long held;
            private long lane;
            private int reserved;
            private boolean waiting;
            private boolean closed;
            private volatile int outstanding;
            private volatile long limit;

            public final void limit(long n) { limit = n; }
            public final long limit() { return limit; }

            public final long heldBytes() { return held; }
            public final int outstanding() { return outstanding; }
        }

        protected final SharedMemory.Receive budget;
        private long total, small, reserved;
        private int large;
        private long preamble, inFlight, gaps;
        private boolean ended;

        protected SendLedger(SharedMemory.Receive account) { this.budget = account; }

        private Object monitor() { return budget == null ? this : budget.domain().lock; }
        private void awaitCut() { if (budget != null) budget.domain().awaitCut(); }

        private static boolean big(Direction d) { return d.waiting || d.held > SMALL; }

        private void update(Direction d, long bytes, boolean waiting) {
            synchronized (monitor()) {
                if (big(d)) large--;
                else small -= d.held;
                total += bytes - d.held;
                d.held = bytes;
                d.waiting = waiting;
                if (big(d)) large++;
                else small += bytes;
                publish();
            }
        }

        private void publish() {
            if (budget != null) budget.sends(reserved, preamble, inFlight, payload(), gaps);
        }

        private long payload() { return Math.max(0, total - reserved - preamble); }

        public final long sendHeld() {
            synchronized (monitor()) { awaitCut(); return total; }
        }

        public final long unsent() {
            synchronized (monitor()) { awaitCut(); return total - reserved; }
        }

        public final long payloadUnsent() {
            synchronized (monitor()) { awaitCut(); return payload(); }
        }

        public final long laneBytes(Direction d) {
            synchronized (monitor()) { awaitCut(); return d.lane; }
        }

        public final void waitingBytes(Direction d, int n) {
            synchronized (monitor()) {
                awaitCut();
                d.outstanding = n;
            }
        }

        public final long payloadRetained(long flight) {
            synchronized (monitor()) { awaitCut(); return Math.max(0, flight - inFlight); }
        }

        protected final void overhead(long unsent, long flight, long gap) {
            synchronized (monitor()) {
                awaitCut();
                preamble += unsent;
                inFlight += flight;
                gaps += gap;
                publish();
            }
        }

        private long room(Direction d, long session) {
            if (ended || d.closed) return 0;
            long others = small - (big(d) ? 0 : d.held);
            int count = large + (big(d) ? 0 : 1);
            long share = Math.max(SMALL, Math.max(0, session - others) / count);
            long remaining = Math.max(session - total, SMALL - d.held);
            if (remaining <= 0) return 0;
            long limit = d.limit;
            long direction = limit > 0 ? limit : session;
            return Math.clamp(Math.min(direction, share) - d.held, 0, remaining);
        }

        public final long quote(Direction d, long session, Backing backing, int tail) {
            synchronized (monitor()) {
                awaitCut();
                long available = room(d, session);
                return backing == null ? available : Math.min(available, backing.writableBytes(tail));
            }
        }

        /** Seal both domains in transfer order when the source can move. All
         * callbacks are deferred until the grant and its backing agree. */
        public final int reserve(Direction d, long session, Backing backing,
                                 int max, int min, int tail, ReadBuf input) {
            if (min < 1 || min > max) throw new IllegalArgumentException("prefix bounds");
            if (budget == null) {
                synchronized (this) { return grant(d, session, backing, max, min, tail, input); }
            }
            var source = input == null ? null : input.transferSource();
            var first = budget;
            SharedMemory.Receive last = null;
            if (source != null && source.domain() != budget.domain()) {
                if (source.domain().order < budget.domain().order) {
                    first = source;
                    last = budget;
                } else last = source;
            }
            first.beginSettlement();
            try {
                if (last != null) last.beginSettlement();
                try { return grant(d, session, backing, max, min, tail, input); }
                finally { if (last != null) last.endSettlement(); }
            } finally { first.endSettlement(); }
        }

        private int grant(Direction d, long session, Backing backing,
                          int max, int min, int tail, ReadBuf input) {
            if (d.reserved != 0) throw new IllegalStateException("unsettled grant");
            int bound = (int) Math.min(max, room(d, session));
            if (bound < min) return 0;
            int n = backing.reservePrefix(bound, min, tail, input);
            if (n > 0) synchronized (monitor()) {
                d.lane += n;
                d.reserved += n;
                int old = d.outstanding;
                d.outstanding = Math.max(0, old - n);
                reserved += n;
                update(d, d.held + n, d.waiting);
            }
            return n;
        }

        /** A negative queue size publishes to the ring. A direct commit supplies the new queue length. */
        public final void settle(Direction d, int accepted, int refund, long queue) {
            synchronized (monitor()) {
                awaitCut();
                if (ended || d.closed) return;
                int n = Math.addExact(accepted, refund);
                if (n > d.reserved || accepted < 0 || refund < 0) throw new IllegalStateException("grant exhausted");
                d.reserved -= n;
                reserved -= n;
                d.lane -= queue < 0 ? refund : n;
                update(d, queue < 0 ? d.held - refund : queue + d.lane, d.waiting);
            }
        }

        public final void refresh(Direction d, long queue, boolean waiting, int drained, boolean close) {
            synchronized (monitor()) {
                awaitCut();
                if (ended) return;
                if (close) {
                    d.closed = true;
                    reserved -= d.reserved;
                    d.reserved = 0;
                    d.lane = 0;
                } else d.lane -= Math.min(d.lane, drained);
                update(d, queue + d.lane, waiting && !d.closed);
            }
        }

        protected final void endSends() {
            synchronized (monitor()) {
                awaitCut();
                ended = true;
                total = small = reserved = preamble = inFlight = gaps = 0;
                large = 0;
                publish();
            }
        }
    }
}
