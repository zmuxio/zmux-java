package io.zmux.internal.platform;

/** One way of starting zmux's own threads; {@link ZmuxThreads} holds the process's. */
interface ThreadSource {
    /** A new, not yet started thread for a task that may block. */
    Thread unstarted(String name, Runnable task);

    /** Runs a short task that needs no thread of its own. */
    void execute(String name, Runnable task);

    /** Whether the threads are virtual. */
    boolean virtual();
}
