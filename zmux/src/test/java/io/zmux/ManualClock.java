package io.zmux;

import static io.zmux.hosttest.HostContract.integer;
import static io.zmux.hosttest.HostContract.require;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongConsumer;

/** Manual time shared by splice owners, sessions and host scripts. Callbacks run outside the clock lock. */
public final class ManualClock {
    /** The sessions' default zmux_max_ack_delay. */
    public static final long ACK_DELAY_NANOS = 25_000_000L;

    private enum Mode { BATCH, HOST, EAGER_HOST, CACHE_ONLY }
    private record Timer(long at, long order, Runnable task) {}
    private record Registration(long by, CompletableFuture<Void> armed) {}

    private final Object lock = new Object();
    private final PriorityQueue<Timer> timers = new PriorityQueue<>(
            Comparator.comparingLong(Timer::at).thenComparingLong(Timer::order));
    private final List<Registration> registrations = new ArrayList<>();
    private final Mode mode;
    private final Instant origin;
    private final ClockDomain hostDomain;
    private long now, order;
    private Runnable afterRead;

    /** An advance dispatches the whole due batch in registration order. */
    public ManualClock() { this(Mode.BATCH); }

    private ManualClock(Mode mode) { this(mode, Instant.EPOCH); }

    private ManualClock(Mode mode, Instant origin) {
        this.mode = mode;
        this.origin = origin;
        hostDomain = mode == Mode.HOST || mode == Mode.EAGER_HOST ? domain(ignored -> {}) : null;
    }

    /** Host scripts share one domain and dispatch one timer at a time in deadline order. */
    public static ManualClock host() { return new ManualClock(Mode.HOST); }

    /** Also fire a positive delay immediately if an advance overtook the scheduling thread. */
    public static ManualClock eagerHost() { return new ManualClock(Mode.EAGER_HOST); }

    /** Cache ranking must never start a timer. */
    public static ManualClock cacheOnly(Instant origin) { return new ManualClock(Mode.CACHE_ONLY, origin); }

    public long now() { synchronized (lock) { return now; } }
    public Instant wallTime() { return origin.plusNanos(now()); }

    /** Each independent splice domain takes its origin at creation. Host fixtures reuse their original domain. */
    public ClockDomain domain() { return hostDomain != null ? hostDomain : domain(ignored -> {}); }

    /** Reports each absolute deadline after arming it. */
    public ClockDomain domain(LongConsumer scheduled) {
        // ClockDomain converts a deadline to a delay. Add it to that same thread's reading,
        // even if the driver of the test advances the clock before schedule runs.
        // Keep this reading local to both the thread and the domain (separate origins).
        java.util.function.Supplier<long[]> read = ThreadLocal.withInitial(() -> new long[1])::get;

        return new ClockDomain(new ClockDomain.Source() {
            @Override public long nanoTime() {
                long time;
                Runnable hook;
                synchronized (lock) {
                    time = now;
                    hook = afterRead;
                    afterRead = null;
                }
                read.get()[0] = time;
                if (hook != null) hook.run();
                return time;
            }

            @Override public Instant wallTime() { return ManualClock.this.wallTime(); }

            @Override public Runnable schedule(long delay, Runnable task) {
                if (mode == Mode.CACHE_ONLY) throw new IllegalStateException("cache-only clock");
                long base = read.get()[0];
                long at = mode == Mode.BATCH ? base + delay : Math.addExact(base, delay);
                Runnable cancel = arm(at, task, mode == Mode.HOST && delay > 0);
                scheduled.accept(at);
                return cancel;
            }
        });
    }

    public void afterNextRead(Runnable hook) { synchronized (lock) { afterRead = hook; } }

    public List<Long> pending() { synchronized (lock) { return timers.stream().map(Timer::at).sorted().toList(); } }

    @Override public String toString() {
        synchronized (lock) {
            return "ManualClock[now=" + now + ", timers=" + pending() + "]";
        }
    }

    /** An owner may arm only its earliest wake. Any wake through the requested deadline lets us make progress. */
    public CompletableFuture<Void> whenDueBy(long by) {
        synchronized (lock) {
            if (!timers.isEmpty() && timers.peek().at <= by) return CompletableFuture.completedFuture(null);
            var armed = new CompletableFuture<Void>();
            registrations.add(new Registration(by, armed));
            return armed;
        }
    }

    public Runnable schedule(long at, Runnable task) { return arm(at, task, false); }

    private Runnable arm(long at, Runnable task, boolean deferOverdue) {
        Timer timer;
        List<Registration> due;
        synchronized (lock) {
            timer = at > now || deferOverdue ? new Timer(at, order++, task) : null;
            if (timer != null) timers.add(timer);
            due = registrations.stream().filter(r -> at <= r.by).toList();
            registrations.removeAll(due);
        }
        due.forEach(r -> r.armed.complete(null));
        if (timer != null) return () -> { synchronized (lock) { timers.remove(timer); } };
        task.run();
        return () -> {};
    }

    /** Moves the reading without dispatching any timers. */
    public void jump(Duration duration) { synchronized (lock) { now += duration.toNanos(); } }

    /** The first pending wake strictly before the target, including overdue host timers. */
    public Long before(long target) {
        synchronized (lock) {
            return timers.isEmpty() || timers.peek().at >= target ? null : timers.peek().at;
        }
    }

    public interface Settle { void run() throws Exception; }

    /** Settle each wake before moving on, so an ACK can reach the other loop before its stall deadline. */
    public void advanceInSteps(Duration duration, Settle settle) throws Exception {
        long target = now() + duration.toNanos();
        for (;;) {
            Long next = before(target);
            advance(next == null ? target : Math.max(now(), next));
            settle.run();
            if (next == null) return;
        }
    }

    public boolean advanceWithin(long horizon) {
        long next;
        synchronized (lock) {
            if (timers.isEmpty() || timers.peek().at - now > horizon) return false;
            next = Math.max(timers.peek().at, now);
        }
        advance(next);
        return true;
    }

    public void advance(Duration duration) { advance(duration.toNanos(), true); }

    public void advance(long target) { advance(target, false); }

    private void advance(long nanos, boolean relative) {
        List<Timer> ready = new ArrayList<>();
        synchronized (lock) {
            if (!relative) require(nanos >= now, "fixture clock cannot move backwards");
            now = relative ? now + nanos : nanos;
            if (mode == Mode.BATCH) {
                while (due()) ready.add(timers.remove());
            }
        }
        if (mode == Mode.BATCH) {
            // Once the batch is taken, cancellation by an earlier callback cannot change it.
            ready.sort(Comparator.comparingLong(Timer::order));
            ready.forEach(timer -> timer.task.run());
            return;
        }
        for (;;) {
            Timer timer;
            synchronized (lock) {
                if (!due()) return;
                timer = timers.remove();
            }
            timer.task.run();
        }
    }

    private boolean due() { return !timers.isEmpty() && timers.peek().at <= now; }

    public void advance(Map<String, Object> step) { advance(micros(step.get("at_us")).toNanos()); }

    public void apply(ZmuxSession session) throws java.io.IOException {
        session.run(op -> { session.core.handleTimeout(now()); return null; });
    }

    public static Duration micros(Object value) {
        return Duration.ofNanos(nanosFromMicros(value));
    }

    public static long nanosFromMicros(Object value) {
        return Math.multiplyExact(integer(value), io.zmux.internal.core.Time.MICROSECOND);
    }
}
