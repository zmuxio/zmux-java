package io.zmux.internal.core;

import io.zmux.internal.wire.VarInt;

/**
 * The carrier sample this session's next loss report counts from. The session's pipes on one carrier share it, so it
 * lasts as long as the last of them; another session on the carrier has its own.
 */
final class LossBaseline {
    private final CarrierCounters counters;
    /** The last sample reported, or the one the count began at; null before the first. */
    private CarrierCounters.Sample from;
    /** The last sample compared with from, and the loss it gave until that is reported. */
    private CarrierCounters.Sample examined;
    private Loss due;
    private long nextRequest;

    LossBaseline(CarrierCounters counters) {
        this.counters = counters;
        from = counters.latest();
    }

    /** Bytes of a pipe on the carrier were acknowledged at now: keeps the counts current for the next report. */
    void acknowledged(long now) {
        if (now < nextRequest) return;
        if (from == null) from = counters.latest();
        nextRequest = Time.add(now, counters.request());
    }

    CarrierCounters counters() { return counters; }

    /** What the carrier sent and lost in the interval nanoseconds up to a sample. */
    record Loss(LossBaseline carrier, CarrierCounters.Sample to, long interval, long sent, long lost) {
        /** A record carries this loss: the next one counts from its end. */
        void reported() {
            carrier.from = to;
            carrier.due = null;
        }
    }

    /** The loss since the last reported sample, null when there is none to report. */
    Loss due() {
        var latest = counters.latest();
        if (latest != examined) {
            examined = latest;
            due = since(latest);
        }
        return due;
    }

    /** Only counts that do not compare move the baseline here. */
    private Loss since(CarrierCounters.Sample to) {
        if (to == null) return null;
        if (from == null) {
            from = to;
            return null;
        }
        long interval = to.at() - from.at();
        if (interval <= 0) return null;
        long sent = to.sent() - from.sent(), lost = to.lost() - from.lost();
        if (!from.source().equals(to.source()) || from.generation() != to.generation()
                || Long.compareUnsigned(to.sent(), from.sent()) < 0 || Long.compareUnsigned(to.lost(), from.lost()) < 0
                || Long.compareUnsigned(sent, VarInt.MAX) > 0) {
            from = to;
            return null;
        }
        // Packets sent before the interval can be declared lost within it: a longer interval covers them.
        return interval < Time.MICROSECOND || sent == 0 || Long.compareUnsigned(lost, sent) > 0 ? null : new Loss(this, to, interval, sent, lost);
    }
}
