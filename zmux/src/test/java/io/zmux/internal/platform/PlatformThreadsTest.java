package io.zmux.internal.platform;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The platform-thread source Android uses: short tasks share a bounded pool, blocking tasks get daemon threads. */
class PlatformThreadsTest {
    @Test void shortTasksShareABoundedPool() throws Exception {
        var source = new PlatformThreads();
        Set<Thread> ran = ConcurrentHashMap.newKeySet();
        int tasks = 1000;
        var done = new CountDownLatch(tasks);
        for (int i = 0; i < tasks; i++) {
            source.execute("zmux-test", () -> {
                ran.add(Thread.currentThread());
                done.countDown();
            });
        }
        assertTrue(done.await(30, TimeUnit.SECONDS));
        assertTrue(ran.size() <= PlatformThreads.POOL_THREADS, ran.size() + " threads for " + tasks + " tasks");
        for (Thread t : ran) {
            assertFalse(t.isVirtual());
            assertTrue(t.isDaemon());
        }
    }

    @Test void blockingTasksGetNamedDaemonPlatformThreads() {
        Thread t = new PlatformThreads().unstarted("zmux-test-reader", () -> { });
        assertEquals("zmux-test-reader", t.getName());
        assertFalse(t.isVirtual());
        assertTrue(t.isDaemon());
        assertEquals(Thread.State.NEW, t.getState());
    }
}
