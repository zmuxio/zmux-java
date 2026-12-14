package io.zmux.internal.platform;

import java.lang.ref.PhantomReference;
import java.lang.ref.ReferenceQueue;
import java.util.Objects;

/**
 * Runs an action once an object becomes unreachable, or earlier on {@link Cleanable#clean}: what
 * {@code java.lang.ref.Cleaner} does, which Android has only from API 33. One daemon thread, started with the first
 * registration, runs the actions of objects the collector found.
 */
public final class Cleanup {
    /** A registration: {@link #clean} runs the action at most once, whoever calls it first. */
    public interface Cleanable {
        void clean();
    }

    private static final ReferenceQueue<Object> QUEUE = new ReferenceQueue<>();
    /** Head of the registrations whose action has not run, linked through each other to stay reachable. */
    private static final Ref LIVE = new Ref();

    static {
        ZmuxThreads.start("zmux-cleaner", Cleanup::run);
    }

    private Cleanup() {}

    /** Registers action to run when obj becomes phantom reachable; action must not refer to obj. */
    public static Cleanable register(Object obj, Runnable action) {
        return new Ref(Objects.requireNonNull(obj, "obj"), Objects.requireNonNull(action, "action"));
    }

    private static void run() {
        // The cleaner serves the whole process; only an interrupt of its thread ends it.
        while (!Thread.currentThread().isInterrupted()) {
            try {
                ((Ref) QUEUE.remove()).clean();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException | Error ignored) {
                // An action's failure is its own; the others still run, as Cleaner does.
            }
        }
    }

    private static final class Ref extends PhantomReference<Object> implements Cleanable {
        private Runnable action;
        /** Neighbours in the list of {@link #LIVE}; guarded by it, null once unlinked. */
        private Ref prev, next;

        /** The list head. */
        Ref() {
            super(null, null);
            action = () -> {};
            prev = next = this;
        }

        Ref(Object referent, Runnable action) {
            super(referent, QUEUE);
            this.action = action;
            synchronized (LIVE) {
                prev = LIVE;
                next = LIVE.next;
                LIVE.next.prev = this;
                LIVE.next = this;
            }
        }

        @Override
        public void clean() {
            Runnable once;
            synchronized (LIVE) {
                if (next == null) return;
                prev.next = next;
                next.prev = prev;
                prev = next = null;
                once = action;
                action = null;
            }
            clear();
            once.run();
        }
    }
}
