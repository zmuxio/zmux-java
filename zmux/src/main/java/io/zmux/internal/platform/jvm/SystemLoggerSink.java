package io.zmux.internal.platform.jvm;

import io.zmux.LogSink;

/** A {@link LogSink} of {@link System.Logger}, which Android lacks: loaded only on a JVM. */
public record SystemLoggerSink(System.Logger logger) implements LogSink {
    public static SystemLoggerSink of(String name) {
        return new SystemLoggerSink(System.getLogger(name));
    }

    @Override
    public void log(LogSink.Level level, String message, Throwable error) {
        System.Logger.Level l = switch (level) {
            case DEBUG -> System.Logger.Level.DEBUG;
            case INFO -> System.Logger.Level.INFO;
            case WARNING -> System.Logger.Level.WARNING;
            case ERROR -> System.Logger.Level.ERROR;
        };
        if (error == null) logger.log(l, message);
        else logger.log(l, message, error);
    }
}
