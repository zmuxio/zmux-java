package io.zmux.internal.loop;

import io.zmux.internal.core.TimerHeap;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.Time;
import io.zmux.internal.core.Waiter;
import java.io.InterruptedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.net.SocketTimeoutException;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.locks.LockSupport;

/**
 * One application operation, shared by the blocking and the asynchronous API: a blocking
 * call is the same operation plus a bounded {@link #await}. The outcome is decided by one
 * CAS on {@link #state}: completion, cancellation, timeout and the session's end all go
 * through it and the first wins; the losers have no effect, and only the winner writes the
 * outcome (a settle claims SETTLING first; a cancellation's outcome is its state).
 *
 * <p>States: QUEUED (submitted) → RUNNING (an attempt on the session's loop) → DONE, or
 * → WAITING (registered with the core) ⇄ RUNNING, or QUEUED/WAITING → CANCELLED. A cancel
 * that meets RUNNING marks it when the operation has a discard hook; the attempt then ends
 * as CANCELLED and hands any value it produced to the hook. Without a hook the attempt's
 * effect cannot be undone, so the cancel lets that one nonblocking attempt end. Attempts
 * run only on the loop and never touch application buffers.
 */
public class Operation<T> extends Waiter implements Mailbox.Command {
    /** Returned by an attempt that registered with the core and must wait. */
    public static final Object PENDING = new Object();

    /** One nonblocking attempt on the loop: the value, or {@link #PENDING} after registering self. */
    @FunctionalInterface
    public interface Step {
        Object attempt(Operation<?> self) throws CoreException;
    }

    /** Withdraws the operation's registration from the core, on the loop. */
    @FunctionalInterface
    public interface Withdraw {
        void withdraw(Operation<?> self);
    }

    private static final int QUEUED = 0, WAITING = 1, RUNNING = 2, RUNNING_CANCEL = 3, SETTLING = 4, DONE = 5, CANCELLED = 6;
    private static final VarHandle STATE, LISTENER;
    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(Operation.class, "state", int.class);
            LISTENER = MethodHandles.lookup().findVarHandle(Operation.class, "listener", Object.class);
        }
        catch (ReflectiveOperationException e) { throw new ExceptionInInitializerError(e); }
    }
    @SuppressWarnings("StaticAssignmentOfThrowable") // a shared outcome; the stack of its creation is not meaningful
    private static final CancellationException CANCELLED_OUTCOME = new CancellationException("operation cancelled");

    private final SessionRuntime driver;
    private final Step step;
    private final Withdraw withdraw;
    private final java.util.function.Consumer<Object> discard;
    private final long deadline;
    /** Run by the loop (commands) or by the holder of a stream direction's turn (lane I/O). */
    private final boolean onLoop;
    @SuppressWarnings("unused") private volatile int state;
    /** Written before the state becomes DONE; read after observing DONE. */
    private Object outcome;
    private volatile Thread joiner;
    @SuppressWarnings("unused") private volatile Object listener;
    private static final Object RELEASED = new Object();
    // Loop-only.
    private boolean registered;
    private TimerHeap.Timer timer;
    /** A lane operation's deadline timer; set and removed on the loop. */
    private volatile TimerHeap.Timer laneTimer;
    private volatile boolean laneExpired;
    Operation<?> prevLive, nextLive;
    boolean live;

    /**
     * An operation of driver's session. withdraw (may be null) undoes a registration; discard
     * (may be null) releases a value an attempt produced after the operation was cancelled.
     * deadline is System.nanoTime based, Long.MAX_VALUE for none; it bounds asynchronous
     * waiting on the loop (a blocking caller bounds its own {@link #await}).
     */
    public Operation(SessionRuntime driver, Step step, Withdraw withdraw, java.util.function.Consumer<Object> discard, long deadline) {
        this.driver = driver;
        this.step = step;
        this.withdraw = withdraw;
        this.discard = discard;
        this.deadline = deadline;
        this.onLoop = true;
    }

    /**
     * A lane operation: attempted by the holder of a stream direction's turn (an
     * application thread or the completion context) through {@link #begin}, {@link #pause}
     * and {@link #finish}. withdraw runs on the thread that cancels or times it out.
     */
    Operation(SessionRuntime driver, Withdraw withdraw, long deadline) {
        this.driver = driver;
        this.step = null;
        this.withdraw = withdraw;
        this.discard = null;
        this.deadline = deadline;
        this.onLoop = false;
    }

    public Operation(SessionRuntime driver, Step step, Withdraw withdraw) {
        this(driver, step, withdraw, null, Long.MAX_VALUE);
    }

    /** Submits the operation to its session's loop; returns this. */
    public Operation<T> submit() {
        if (!driver.mailbox().offer(this)) settle(CoreException.session(driver.terminal()));
        return this;
    }

    // ---- loop side ----

    /** First attempt: the mailbox delivers it on the loop. */
    @Override
    public void run() {
        boolean timed = deadline != Long.MAX_VALUE && (int) STATE.getVolatile(this) == QUEUED;
        // Attempted once before the deadline is judged: a zero timeout still sees what holds now.
        attempt();
        if (!timed || isDone()) return;
        long now = Clock.now();
        long due = Time.add(now, deadline - System.nanoTime());
        if (due <= now) { expire(now, due); return; }
        timer = new TimerHeap.Timer() {
            @Override public void fire(long at) { timer = null; expire(at, due); }
        };
        driver.loop.schedule(timer, due);
    }

    /**
     * Times the operation out at now for its deadline due. Judged late (the loop was held past the deadline), it first
     * applies the input that already arrived, which may be what the operation waits for.
     */
    private void expire(long now, long due) {
        if (driver.applyArrivedInput(now, due)) {
            attempt();
            if (isDone()) return;
        }
        if (settle(new SocketTimeoutException("timed out"))) withdrawNow();
    }

    /** The core woke the operation, at the end of a loop round. */
    @Override
    public void wake() {
        attempt();
    }

    /** The session ended before the mailbox delivered the operation. */
    @Override
    public void abandon(Throwable terminal) {
        settle(terminal);
    }

    private void attempt() {
        int s = (int) STATE.getVolatile(this);
        if (s >= DONE) { withdrawNow(); return; }
        if (s == RUNNING || s == RUNNING_CANCEL || s == SETTLING || !STATE.compareAndSet(this, s, RUNNING)) {
            if ((int) STATE.getVolatile(this) >= DONE) withdrawNow();
            return;
        }
        if (registered) { registered = false; if (withdraw != null) withdraw.withdraw(this); }
        Step body = Objects.requireNonNull(step, "a lane operation is never attempted on the loop");
        Object r;
        try {
            driver.core.setNow(driver.now()); // what the attempt queues or takes is timed now (datagram sojourns)
            r = body.attempt(this);
        } catch (CoreException e) {
            r = e;
        } catch (RuntimeException | AssertionError | StackOverflowError e) {
            driver.internalError(e);
            r = e;
        }
        if (r == PENDING) {
            registered = true;
            driver.track(this);
            if (!STATE.compareAndSet(this, RUNNING, WAITING)) { // Cancelled during the attempt.
                withdrawNow();
                finishCancelled();
            }
            return;
        }
        outcome = r;
        driver.publishInfo(); // Happens-before the caller's next info().
        if (STATE.compareAndSet(this, RUNNING, DONE)) {
            released();
            return;
        }
        if (!(r instanceof Throwable) && discard != null) discard.accept(r);
        finishCancelled();
    }

    private void finishCancelled() {
        outcome = CANCELLED_OUTCOME;
        STATE.setVolatile(this, CANCELLED);
        released();
    }

    /** Withdraws a registration and the timer; on the loop. */
    void withdrawNow() {
        if (registered) {
            registered = false;
            if (withdraw != null) {
                try { withdraw.withdraw(this); } catch (RuntimeException e) { driver.internalError(e); }
            }
        }
        if (timer != null) { driver.loop.schedule(timer, Time.NEVER); timer = null; }
        driver.untrack(this);
    }

    /**
     * Completes with r unless an outcome was already decided; any thread. Not for a running
     * attempt (the loop settles those itself). True when r won.
     */
    boolean settle(Object r) {
        while (true) {
            int s = (int) STATE.getVolatile(this);
            if (s != QUEUED && s != WAITING) return false;
            deciding();
            if (STATE.compareAndSet(this, s, SETTLING)) {
                outcome = r;
                STATE.setVolatile(this, DONE);
                if (!onLoop) withdraw.withdraw(this);
                else if (driver.loop.inLoop()) withdrawNow();
                released();
                return true;
            }
        }
    }

    // ---- lane side ----

    /** Starts an attempt by the turn holder: false when the operation was cancelled or decided. */
    boolean begin() {
        while (true) {
            int s = (int) STATE.getVolatile(this);
            if (s == RUNNING || s == SETTLING) { Thread.onSpinWait(); continue; } // The previous attempt is about to pause, or a settle to finish.
            if (s != QUEUED && s != WAITING) return false;
            if (STATE.compareAndSet(this, s, RUNNING)) return true;
        }
    }

    /** Hands the operation a direction's turn: false when it was cancelled or decided meanwhile. */
    boolean grant() {
        return STATE.compareAndSet(this, QUEUED, WAITING);
    }

    /** The attempt must wait; the operation becomes cancellable again. */
    void pause() {
        STATE.setVolatile(this, WAITING);
        // A timer that fired in RUNNING could not settle the operation. The turn holder
        // has now published its waiter and can withdraw it with the accepted prefix intact.
        if (laneExpired) settle(new SocketTimeoutException("timed out"));
    }

    /** Ends the attempt with r. */
    void finish(Object r) {
        outcome = r;
        STATE.setVolatile(this, DONE);
        released();
    }

    /** Arms the asynchronous deadline on the loop: on expiry the operation is timed out. */
    void armDeadline() {
        if (deadline == Long.MAX_VALUE) return;
        driver.post(() -> {
            if (isDone()) return;
            long due = Clock.fromNanoTime(deadline);
            long now = Clock.now();
            if (due <= now) { expireLane(now, due); return; }
            TimerHeap.Timer t = new TimerHeap.Timer() {
                @Override public void fire(long at) { expireLane(at, due); }
            };
            driver.loop.schedule(t, due);
            laneTimer = t;
            if (isDone()) disarm(); // Decided meanwhile: released() may have missed the timer.
        });
    }

    /** {@link #expire} for a lane operation, which its lane settles: the applied input may already have done so. */
    private void expireLane(long now, long due) {
        laneTimer = null;
        if (driver.applyArrivedInput(now, due) && isDone()) return;
        laneExpired = true;
        settle(new SocketTimeoutException("timed out"));
    }

    /** Removes an armed lane deadline; on the loop. */
    private void disarm() {
        TimerHeap.Timer t = laneTimer;
        if (t != null) { laneTimer = null; driver.loop.schedule(t, Time.NEVER); }
    }

    /** Unparks a blocked caller; the caller resumes its own attempt. */
    void unpark() {
        Thread t = joiner;
        if (t != null) LockSupport.unpark(t);
    }

    /** Parks the blocked caller once, at most until deadline. */
    void park(long deadline) {
        joiner = Thread.currentThread();
        if (deadline == Long.MAX_VALUE) LockSupport.park(this);
        else LockSupport.parkNanos(this, deadline - System.nanoTime());
    }

    // ---- application side ----

    /**
     * Cancels without waiting for the loop: true when no outcome was decided yet (none will be),
     * false once one was. Withdrawing the registration happens later on the loop.
     */
    public boolean cancel() {
        while (true) {
            int s = (int) STATE.getVolatile(this);
            switch (s) {
                case QUEUED, WAITING -> {
                    deciding();
                    if (!STATE.compareAndSet(this, s, CANCELLED)) continue;
                    if (!onLoop) withdraw.withdraw(this);
                    else if (s == WAITING || deadline != Long.MAX_VALUE) driver.post(this::withdrawNow);
                    released();
                    return true;
                }
                case SETTLING -> Thread.onSpinWait();
                case RUNNING -> {
                    // Without a discard hook the attempt's effect cannot be undone: let the
                    // nonblocking attempt end and report its outcome instead.
                    if (discard == null) Thread.onSpinWait();
                    else if (STATE.compareAndSet(this, RUNNING, RUNNING_CANCEL)) return true;
                }
                case DONE -> { return false; }
                default -> { return true; }
            }
        }
    }

    public boolean isDone() {
        return (int) STATE.getVolatile(this) >= DONE;
    }

    public boolean isCancelled() {
        return (int) STATE.getVolatile(this) == CANCELLED;
    }

    /** The decided outcome (a value or a Throwable); only after {@link #isDone}. */
    public Object outcome() {
        return (int) STATE.getVolatile(this) == CANCELLED ? CANCELLED_OUTCOME : outcome;
    }

    /**
     * Runs listener once the outcome is decided, on the session's completion context (never
     * the loop). False when the outcome was decided already: the caller publishes it itself.
     */
    public boolean onDone(Runnable listener) {
        return LISTENER.compareAndSet(this, null, listener);
    }

    private record Independent(Runnable action) {}

    /** Observes the same decision independently of the session's serial completion thread. */
    public boolean onDoneIndependent(Runnable action) {
        return LISTENER.compareAndSet(this, null, new Independent(action));
    }

    /** Between reading the state and claiming the decision; a test interleaves a competing decision here. */
    void deciding() {}

    private void released() {
        Thread t = joiner;
        if (t != null) LockSupport.unpark(t);
        if (laneTimer != null) driver.post(this::disarm);
        Object l = LISTENER.getAndSet(this, RELEASED);
        if (l instanceof Runnable r) driver.completions().execute(r);
        else if (l instanceof Independent(Runnable action)) Callbacks.EXECUTOR.execute(action);
    }

    /**
     * Waits for the outcome until deadline (System.nanoTime based) without cancelling: an
     * interruption neither ends the wait nor is lost (the flag is set again on return). Whether
     * the outcome was decided. Never on a loop thread; on the completion thread only for an
     * outcome that does not need that thread.
     */
    public boolean awaitUninterruptibly(long deadline) {
        driver.checkBlocking();
        boolean interrupted = false;
        joiner = Thread.currentThread();
        try {
            while (!isDone()) {
                long left = deadline - System.nanoTime();
                if (left <= 0) return false;
                LockSupport.parkNanos(this, left);
                if (Thread.interrupted()) interrupted = true;
            }
            return true;
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /**
     * Waits for the outcome until deadline (System.nanoTime based; Long.MAX_VALUE: none).
     * On timeout or interruption the operation is cancelled; when that cancellation wins the
     * result is SocketTimeoutException or InterruptedIOException (the interrupt flag stays
     * set), otherwise the decided outcome. Never on a loop thread; on the completion thread only for
     * an outcome that does not need that thread.
     */
    public Object await(long deadline) {
        driver.checkBlocking();
        if (isDone()) return outcome();
        joiner = Thread.currentThread();
        while (!isDone()) {
            if (!Thread.currentThread().isInterrupted()) {
                if (deadline == Long.MAX_VALUE) { LockSupport.park(this); continue; }
                long left = deadline - System.nanoTime();
                if (left > 0) { LockSupport.parkNanos(this, left); continue; }
                // An operation that carries this deadline is judged by the loop: after its first attempt
                // (a mailbox operation, queued or waiting) or by its armed lane timer, and settling it
                // wakes this thread. The loop judges after applying the input that already arrived, which
                // this thread cannot see; one that does not carry the deadline is cancelled now. A loop
                // that lags past the bound the session allows a lagging loop (its close ceiling) no longer
                // judges: this thread cancels then, as it does for a close.
                if (this.deadline == deadline) {
                    long backstop = deadline + io.zmux.internal.core.Session.closeCeiling() - System.nanoTime();
                    if (backstop > 0) { LockSupport.parkNanos(this, backstop); continue; }
                }
            }
            // Interrupted or expired: give up unless the outcome won the race.
            if (cancel()) {
                return Thread.currentThread().isInterrupted() ? new InterruptedIOException("interrupted")
                        : new SocketTimeoutException("timed out");
            }
        }
        return outcome();
    }
}
