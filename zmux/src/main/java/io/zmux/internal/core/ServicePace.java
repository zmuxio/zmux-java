package io.zmux.internal.core;

/**
 * The pace at which one outbound pipe has shown to move its bytes, from the gaps between the advances of its cumulative
 * acknowledgement. It tells how long bytes may take before their acknowledgement is late, so a slow pipe is not taken
 * for a dead one.
 */
final class ServicePace {
    /** What travels in one packet anywhere: so few bytes take no time beyond the round trip the RTT estimate covers. */
    static final long PACKET = 1200;

    /** The pace: these bytes took this time. No bytes: nothing shown yet. */
    private long bytes, time;
    /** The gaps since the pace was last compared, none of them slow. */
    private long runBytes, runTime;
    /** The last gap if the pace does not explain it. */
    private long slowBytes, slowTime;
    /** When the last advance's bytes arrived at the peer, a constant delay later. */
    private long arrivedAt = Long.MIN_VALUE;

    /** The time n bytes take at the pace of of bytes in time. */
    private static double scale(long of, long time, long n) { return (double) n * time / of; }

    /**
     * Takes the gap that an advance to cum from from ends. The peer held the acknowledgement back for held. oldest is
     * the oldest unacknowledged batch, null with nothing outstanding; newest the last one the advance reaches, null
     * when the times of the batches are not known.
     *
     * <p>The pipe moved nothing but these bytes since the previous advance or, had it been idle by then, since they can
     * have reached the bottleneck: no earlier than the oldest and no later than the newest of them.
     */
    void advanced(long from, long cum, Pipe.Sample oldest, Pipe.Sample newest, long held, RttEstimator rtt, long jitter, long now) {
        long previous = arrivedAt;
        arrivedAt = Time.sub(now, held);
        if (oldest == null || newest == null || !rtt.has()) return;
        long n = cum - Math.max(from, oldest.end() - oldest.lead());
        if (n <= 0) return;
        long least = Time.sub(arrivedAt, Math.max(previous, Time.add(newest.sent(), rtt.min())));
        long most = Time.sub(arrivedAt, Math.max(previous, Time.add(oldest.sent(), rtt.min())));
        observe(n, Math.max(least, 0), Math.max(most, 0), jitter);
    }

    /**
     * Takes one gap of n bytes, which kept the pipe busy for between least and most. One slow gap may be an outage: only
     * a second one in a row slows the pace, to the quicker of the two. The pace gets quicker when at least as many
     * bytes, over one gap or more, surely took less time.
     */
    void observe(long n, long least, long most, long jitter) {
        if (n <= PACKET) return;
        if (bytes == 0) {
            show(n, least);
        } else if (least > scale(bytes, time, n) + jitter) {
            runBytes = runTime = 0;
            if (slowBytes == 0) {
                slowBytes = n;
                slowTime = least;
                return;
            }
            if (scale(slowBytes, slowTime, n) < least) show(slowBytes, slowTime);
            else show(n, least);
        } else {
            runBytes += n;
            runTime = Time.add(runTime, most);
            if (runBytes >= bytes) {
                if (scale(runBytes, runTime, bytes) < time) show(runBytes, runTime);
                runBytes = runTime = 0;
            }
        }
        slowBytes = slowTime = 0;
    }

    private void show(long n, long took) {
        bytes = n;
        time = took;
    }

    /** The time n bytes take at the pace; none while there is none. */
    long proven(long n) {
        return bytes == 0 ? 0 : (long) scale(bytes, time, n);
    }

    /** The time n bytes may take: more than twice the bytes of the pace may take as long as unproven. */
    long transmit(long n, long unproven) {
        return n > Math.max(2 * bytes, PACKET) ? Math.max(proven(n), unproven) : proven(n);
    }

    /** The pace in bytes per second, infinite while it shows no bound. */
    double rate() { return time == 0 ? Double.POSITIVE_INFINITY : bytes * 1e9 / time; }
}
