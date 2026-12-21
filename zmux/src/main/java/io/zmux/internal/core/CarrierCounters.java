package io.zmux.internal.core;

/** The native send and loss counters of one carrier connection, the same object for everything that sends on it. */
public interface CarrierCounters {
    /**
     * What the carrier had sent and declared lost, as unsigned totals. Samples compare when their sources are equal and
     * their generation, which advances on a counter reset, is the same.
     *
     * @param at the time of the sample in the clock of the counters, in nanoseconds
     */
    record Sample(long at, Object source, long generation, long sent, long lost) {}

    /** The latest sample, the same object until the next; null before the first or while the carrier reports no counts. */
    Sample latest();

    /**
     * Asks for a newer sample in the background, unless one is under way or the latest is recent enough. Returns the
     * nanoseconds until asking again can help.
     */
    long request();
}
