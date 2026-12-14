package io.zmux;

/**
 * Where zmux writes its log lines: the per-session sink of {@link ZmuxConfig.Builder#logger(LogSink)} and
 * {@link ListenerConfig.Builder#logger(LogSink)}, and the process-wide one of {@link ZmuxRuntime.Builder#log(LogSink)}.
 *
 * <p>zmux logs rarely: failed callbacks and hooks, failures inside the endpoint. A sink is called on whichever thread
 * noticed the condition, never on a queue, so it must not block for long; an exception it throws is ignored.
 *
 * <p>The process-wide default forwards to {@link System.Logger} {@code io.zmux} on a JVM and to
 * {@code java.util.logging} {@code io.zmux} on Android, whose runtime hands that to {@code android.util.Log}.
 */
@FunctionalInterface
public interface LogSink {
    /** The severity of a line. */
    enum Level { DEBUG, INFO, WARNING, ERROR }

    /**
     * Writes one line.
     *
     * @param error the failure the line reports, or null
     */
    void log(Level level, String message, Throwable error);
}
