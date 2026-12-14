package io.zmux.internal.platform.jvm;

/**
 * Virtual threads, a thread per task. Loaded only where {@code Thread.ofVirtual} exists: Android never loads this
 * class (tools/android-api-check.py keeps this package out of the Android check).
 */
public final class VirtualThreads {
    private VirtualThreads() {}

    public static Thread unstarted(String name, Runnable task) {
        return Thread.ofVirtual().name(name).unstarted(task);
    }

    public static void execute(String name, Runnable task) {
        Thread.ofVirtual().name(name).start(task);
    }
}
