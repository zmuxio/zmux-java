package io.zmux;

import java.util.concurrent.ConcurrentLinkedQueue;

/** A {@link LogSink} that keeps what it is given, for tests of what zmux logs. */
final class CapturingLogger implements LogSink {
    record Entry(Level level, String message, Throwable thrown) {}

    final ConcurrentLinkedQueue<Entry> entries = new ConcurrentLinkedQueue<>();

    @Override public void log(Level level, String message, Throwable thrown) { entries.add(new Entry(level, message, thrown)); }

    boolean has(String fragment) {
        for (Entry e : entries) if (e.message() != null && e.message().contains(fragment)) return true;
        return false;
    }
}
