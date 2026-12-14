package io.zmux.internal.platform;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Daemon platform threads: a thread per blocking task, and a shared pool for short tasks so that a burst of
 * callbacks does not start a burst of threads. Every zmux thread is a daemon, as virtual threads are.
 */
final class PlatformThreads implements ThreadSource {
    /** Pool threads: enough that a slow callback does not hold the others back, few enough to stay cheap. */
    static final int POOL_THREADS = Math.max(4, 2 * Runtime.getRuntime().availableProcessors());
    private static final long IDLE_SECONDS = 30;

    private final ThreadPoolExecutor pool;

    PlatformThreads() {
        AtomicInteger n = new AtomicInteger();
        pool = new ThreadPoolExecutor(POOL_THREADS, POOL_THREADS, IDLE_SECONDS, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
                task -> daemon("zmux-pool-" + n.incrementAndGet(), task));
        pool.allowCoreThreadTimeOut(true);
    }

    @Override
    public Thread unstarted(String name, Runnable task) {
        return daemon(name, task);
    }

    @Override
    public void execute(String name, Runnable task) {
        pool.execute(task);
    }

    @Override
    public boolean virtual() {
        return false;
    }

    static Thread daemon(String name, Runnable task) {
        Thread t = new Thread(task, name);
        t.setDaemon(true);
        return t;
    }
}
