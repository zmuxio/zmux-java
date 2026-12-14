package io.zmux.internal.platform;

import io.zmux.LogSink;
import io.zmux.internal.platform.jvm.SystemLoggerSink;
import java.util.logging.Logger;

/**
 * Writing to a {@link LogSink}, and the process's default sink for lines no session or listener logger receives:
 * the one of {@link io.zmux.ZmuxRuntime.Builder#log}, else {@link System.Logger} {@code io.zmux} on a JVM, else
 * {@code java.util.logging} {@code io.zmux} on Android, whose runtime hands it to {@code android.util.Log}.
 */
public final class Logs {
    private static final String NAME = "io.zmux";

    private Logs() {}

    /** Writes to sink, if any; a failing sink is ignored. */
    public static void log(LogSink sink, LogSink.Level level, String message, Throwable error) {
        if (sink == null) return;
        try {
            sink.log(level, message, error);
        } catch (RuntimeException ignored) {
            // A logger is no event source: its failure changes nothing.
        }
    }

    /** Writes to the process's default sink. */
    public static void log(LogSink.Level level, String message, Throwable error) {
        log(Holder.DEFAULT, level, message, error);
    }

    private static final class Holder {
        static final LogSink DEFAULT = choose(RuntimeChoice.freeze().log());

        private static LogSink choose(LogSink installed) {
            if (installed != null) return installed;
            return Platform.ANDROID ? new JulSink(Logger.getLogger(NAME)) : SystemLoggerSink.of(NAME);
        }
    }

    /** Through {@code java.util.logging}, which Android routes to its log. */
    private record JulSink(Logger logger) implements LogSink {
        @Override
        public void log(LogSink.Level level, String message, Throwable error) {
            java.util.logging.Level l = switch (level) {
                case DEBUG -> java.util.logging.Level.FINE;
                case INFO -> java.util.logging.Level.INFO;
                case WARNING -> java.util.logging.Level.WARNING;
                case ERROR -> java.util.logging.Level.SEVERE;
            };
            java.util.logging.LogRecord r = new java.util.logging.LogRecord(l, message);
            r.setLoggerName(logger.getName());
            r.setThrown(error);
            logger.log(r);
        }
    }
}
