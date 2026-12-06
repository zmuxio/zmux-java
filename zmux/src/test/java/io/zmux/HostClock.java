package io.zmux;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.PriorityQueue;

import static io.zmux.hosttest.HostContract.*;

/**
 * A clock domain whose due work is dispatched by the host contract script: time moves only by {@link #advance}. A
 * deadline scheduled for a time that has already passed waits for the next advance, except on a clock made by
 * {@link #eager()}, where it runs at once, as the contract's quiescence pumps deadlines at the current time.
 */
public final class HostClock implements ClockDomain.Source {
    /** The sessions' default zmux_max_ack_delay: how far a delayed acknowledgement's deadline lies from the record it covers. */
    public static final long ACK_DELAY_NANOS = 25_000_000L;

    private record Timer(long at, long order, Runnable task) {}
    private final PriorityQueue<Timer> timers = new PriorityQueue<>(
            Comparator.comparingLong(Timer::at).thenComparingLong(Timer::order));
    private final ClockDomain domain = new ClockDomain(this);
    private long now, order;

    private final boolean eager;

    public HostClock() { this(false); }

    private HostClock(boolean eager) { this.eager = eager; }

    /** A clock whose already-due deadlines run when they are scheduled, for sessions that arm them from their own threads. */
    public static HostClock eager() { return new HostClock(true); }

    public ClockDomain domain() { return domain; }

    /** The reading and the pending deadlines, for the state a failed wait reports. */
    @Override public String toString() {
        synchronized (this) {
            return "HostClock[now=" + now + ", timers=" + timers.stream().sorted(Comparator.comparingLong(Timer::at).thenComparingLong(Timer::order))
                    .map(Timer::at).toList() + "]";
        }
    }
    /** The calling thread's last reading: ClockDomain derives a delay from it, so the delay is added to it, not to a later now. */
    private static final ThreadLocal<long[]> READ = ThreadLocal.withInitial(() -> new long[1]);

    @Override public long nanoTime() {
        long t;
        synchronized (this) { t = now; }
        READ.get()[0] = t;
        return t;
    }
    @Override public Instant wallTime() { return Instant.EPOCH.plusNanos(nanoTime()); }

    @Override public Runnable schedule(long delay, Runnable task) {
        long at = Math.addExact(READ.get()[0], delay);
        Timer timer = null;
        synchronized (this) {
            if (at > now || (delay > 0 && !eager)) {
                timer = new Timer(at, order++, task);
                timers.add(timer);
            }
        }
        if (timer == null) {
            task.run();
            return () -> {};
        }
        Timer armed = timer;
        return () -> { synchronized (this) { timers.remove(armed); } };
    }

    public void advance(Map<String, Object> step) { advance(micros(step.get("at_us")).toNanos()); }

    void apply(ZmuxSession session) throws java.io.IOException {
        session.run(op -> { session.core.handleTimeout(nanoTime()); return null; });
    }

    /**
     * Moves to the earliest pending deadline when it is within the horizon of the current time. A deadline may lie
     * before now: {@link #schedule} adds the delay to the scheduling thread's last reading, which a loop thread can
     * take before an advance and use after it. Such a deadline is due now; the clock stays where it is and runs it.
     */
    public boolean advanceWithin(long horizon) {
        long next;
        synchronized (this) {
            if (timers.isEmpty() || timers.peek().at() - now > horizon) return false;
            next = Math.max(timers.peek().at(), now);
        }
        advance(next);
        return true;
    }

    public void advance(long target) {
        synchronized (this) {
            require(target >= now, "fixture clock cannot move backwards");
            now = target;
        }
        while (true) {
            Timer due;
            synchronized (this) {
                if (timers.isEmpty() || timers.peek().at() > now) return;
                due = timers.remove();
            }
            due.task().run();
        }
    }

    public static Duration micros(Object value) {
        return Duration.ofNanos(nanosFromMicros(value));
    }

    public static long nanosFromMicros(Object value) {
        return Math.multiplyExact(integer(value), io.zmux.internal.core.Time.MICROSECOND);
    }
}
