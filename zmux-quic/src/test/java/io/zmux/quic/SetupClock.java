package io.zmux.quic;

import io.zmux.ClockDomain;
import io.zmux.internal.core.Time;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.LinkedBlockingQueue;

/** Listener time is manual through setup. An established session can then run its ordinary timers. */
final class SetupClock implements ClockDomain.Source {
    final ClockDomain domain = new ClockDomain(this);
    final LinkedBlockingQueue<Long> armed = new LinkedBlockingQueue<>();
    private final ArrayList<Alarm> pending = new ArrayList<>();
    private long now;
    private Long started;

    private static final class Alarm {
        final long deadline;
        final Runnable task;
        Runnable cancel;

        Alarm(long deadline, Runnable task) { this.deadline = deadline; this.task = task; }
    }

    @Override public synchronized long nanoTime() {
        return started == null ? now : now + (ClockDomain.system().now() - started);
    }

    @Override public Instant wallTime() { return Instant.EPOCH.plusNanos(nanoTime()); }

    @Override public synchronized Runnable schedule(long delay, Runnable task) {
        if (started != null) return ClockDomain.system().schedule(Time.add(ClockDomain.system().now(), delay), task);
        var alarm = new Alarm(Time.add(now, delay), task);
        pending.add(alarm);
        armed.add(alarm.deadline);
        return () -> {
            synchronized (this) {
                pending.remove(alarm);
                if (alarm.cancel != null) alarm.cancel.run();
            }
        };
    }

    synchronized boolean idle() { return pending.isEmpty(); }

    void advance(Duration by) {
        ArrayList<Alarm> due;
        synchronized (this) {
            now += by.toNanos();
            long cutoff = now;
            due = new ArrayList<>(pending);
            due.removeIf(a -> a.deadline > cutoff);
            pending.removeAll(due);
        }
        for (var alarm : due) alarm.task.run();
    }

    synchronized void pause() {
        now = nanoTime();
        started = null;
    }

    synchronized void resume() {
        started = ClockDomain.system().now();
        for (var alarm : pending)
            alarm.cancel = ClockDomain.system().schedule(Time.add(started, alarm.deadline - now), alarm.task);
        pending.clear();
    }
}
