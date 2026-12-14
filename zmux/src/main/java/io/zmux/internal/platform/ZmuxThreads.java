package io.zmux.internal.platform;

import io.zmux.ZmuxRuntime;
import io.zmux.internal.platform.jvm.VirtualThreads;
import java.util.concurrent.Executor;

/**
 * Every thread zmux starts for itself, chosen once per process ({@link ZmuxRuntime.Threads}): virtual threads on a
 * JVM, daemon platform threads with a shared pool for short tasks on Android.
 *
 * <ul>
 *   <li>{@link #unstarted} and {@link #start}: a task that may block, or whose thread the caller needs (to join,
 *       unpark or interrupt it).</li>
 *   <li>{@link #execute} and {@link #executor}: a short task (a completion, a cancellation, a callback) that needs no
 *       thread of its own. With platform threads it queues on the shared pool, so it must not wait on another such
 *       task.</li>
 *   <li>{@link #platform}: always a platform thread, for a loop that must not run on a virtual thread.</li>
 * </ul>
 */
public final class ZmuxThreads {
    private static final ThreadSource SOURCE = choose(RuntimeChoice.freeze().threads());

    private ZmuxThreads() {}

    private static ThreadSource choose(ZmuxRuntime.Threads choice) {
        ZmuxRuntime.Threads t = choice != null ? choice : Platform.VIRTUAL_THREADS ? ZmuxRuntime.Threads.VIRTUAL : ZmuxRuntime.Threads.PLATFORM;
        return t == ZmuxRuntime.Threads.VIRTUAL ? new Virtual() : new PlatformThreads();
    }

    /** A new thread for a blocking task, not started. */
    public static Thread unstarted(String name, Runnable task) {
        return SOURCE.unstarted(name, task);
    }

    /** A new thread for a blocking task, started. */
    public static Thread start(String name, Runnable task) {
        Thread t = SOURCE.unstarted(name, task);
        t.start();
        return t;
    }

    /** Runs a short task off the caller's thread. */
    public static void execute(String name, Runnable task) {
        SOURCE.execute(name, task);
    }

    /** {@link #execute} as an executor whose tasks carry name. */
    public static Executor executor(String name) {
        return task -> SOURCE.execute(name, task);
    }

    /** A new platform thread, not started. */
    public static Thread platform(String name, boolean daemon, Runnable task) {
        Thread t = new Thread(task, name);
        t.setDaemon(daemon);
        return t;
    }

    /** Whether zmux's threads are virtual. */
    public static boolean virtual() {
        return SOURCE.virtual();
    }

    /** The JVM's virtual threads; this class names {@link VirtualThreads} only when chosen. */
    private static final class Virtual implements ThreadSource {
        @Override
        public Thread unstarted(String name, Runnable task) {
            return VirtualThreads.unstarted(name, task);
        }

        @Override
        public void execute(String name, Runnable task) {
            VirtualThreads.execute(name, task);
        }

        @Override
        public boolean virtual() {
            return true;
        }
    }
}
