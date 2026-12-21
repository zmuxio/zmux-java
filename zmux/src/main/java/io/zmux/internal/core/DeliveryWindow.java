package io.zmux.internal.core;

/**
 * The delivery window one outbound pipe accumulates from the advances of its cumulative acknowledgement point. A window
 * opens at one advance and closes at a later one, after a whole round trip of R_p's count and at least the peer's
 * maximum ACK delay, or at the first advance past 1 s when the round trip is longer. No time bounds a window: where
 * the cumulative point advances more rarely, the next advance closes it. The closing advance opens the next window, so
 * consecutive windows share their boundary. An idle pipe, a change of topology or direction generation and a
 * multipath pipe that is not active discard the open window: a window never spans a gap or a multipath stall.
 */
final class DeliveryWindow {
    /**
     * When a window closes without waiting for a whole round trip, and the longest span a report merges from several
     * windows. It bounds no window: a window that closes later is reported whole.
     */
    static final long TARGET = Time.SECOND;

    /**
     * What keeps a batch's bytes from proving a backlog: an application-limited moment in flight when it was sent, a
     * block by peer credit in flight, or stream data whose share of the pipe is not proven (or a local limit).
     */
    static final int BUBBLE = 1, RESTRICTED = 2, CREDIT = 4;

    /** The first advance at or after it is examined, as is R_p's round end; 0 while no window is open. */
    private long due;
    /** Receipt of the opening advance on the local clock, and its arrival. */
    private long start, opened;
    /** Receipt of the opening advance on the peer's clock (µs), when timed. */
    private long peer;
    /** The cumulative point at the opening advance. */
    private long cum;
    /** R_p's round count the window must pass: the round of a window opened at a round end, the next otherwise. */
    private long round;
    /** The direction's state at the opening advance. */
    private long topology, generation;
    /** The limits of the batches acknowledged since the opening advance. */
    private int limits;
    /** One of them carried stream data. */
    private boolean carried;
    private boolean open, timed;
    /** Opened at the close of the previous window. */
    private boolean chained;

    /**
     * Opens the window at an advance received at (on the peer's clock too, when timed) and arriving now. round: R_p's
     * count it must pass; chained: it follows the window that the same advance closed.
     */
    void open(long at, long now, long peer, boolean timed, long round, long cum, long topology, long generation, boolean chained) {
        this.round = round;
        due = Time.add(now, TARGET);
        start = at;
        opened = now;
        this.peer = peer;
        this.cum = cum;
        this.topology = topology;
        this.generation = generation;
        limits = 0;
        carried = false;
        open = true;
        this.timed = timed;
        this.chained = chained;
    }

    boolean isOpen() { return open; }

    /** Whether an advance arriving now is examined without a round end. */
    boolean due(long now) { return now >= due; }

    /** Takes the limits of batches an advance acknowledged, and whether one of them carried stream data. */
    void acknowledged(int limits, boolean carried) {
        this.limits |= limits;
        this.carried |= carried;
    }

    /** Whether it opened in this state of its direction. */
    boolean spans(long topology, long generation) { return this.topology == topology && this.generation == generation; }

    /**
     * The time from the opening advance to one received at. It is measured on the peer's clock when both advances carry
     * it; the local receipt times only place the window, so consecutive windows stay contiguous on the local clock.
     */
    long duration(long at, long peer, boolean timed) {
        return timed && this.timed && peer > this.peer ? Time.mul(peer - this.peer, Time.MICROSECOND) : at - start;
    }

    /** Whether an advance arriving now closes it after duration; otherwise when the next one is examined is set. */
    boolean closes(long duration, long floor, long round, long now) {
        boolean passed = round > this.round;
        if (duration >= floor && (passed || duration >= TARGET)) return true;
        due = passed ? Time.add(now, Math.max(floor - duration, 0)) : Time.add(opened, Math.max(TARGET, floor));
        return false;
    }

    long start() { return start; }

    /** The bytes acknowledged since the opening advance, at the cumulative point cum. */
    long bytes(long cum) { return cum - this.cum; }

    int limits() { return limits; }

    boolean carried() { return carried; }

    boolean chained() { return chained; }

    void discard() {
        due = start = opened = peer = cum = round = topology = generation = 0;
        limits = 0;
        carried = open = timed = chained = false;
    }
}
