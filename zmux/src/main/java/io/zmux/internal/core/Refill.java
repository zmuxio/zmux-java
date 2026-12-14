package io.zmux.internal.core;

/** Owner-loop evidence of sustained queue limitation. Never supplies send credit. */
final class Refill {
    private final long start;
    private long handed, accepted, available, elapsed, service;
    private int refills;
    private boolean handedSinceRefill;

    Refill(long now) { start = now; }

    void handed(long bytes) {
        handed += bytes;
        available += bytes;
        handedSinceRefill = bytes > 0;
    }

    void accepted(long bytes) {
        long n = Math.min(available, bytes);
        if (n == 0) return;
        available -= n;
        accepted += n;
        if (handedSinceRefill) refills++;
        handedSinceRefill = false;
    }

    void limited(long now) {
        elapsed = Time.sub(now, start);
        service = refills >= 2 && elapsed > 0 ? Math.min(accepted, handed) : 0;
    }

    boolean measured() { return service > 0; }

    long prediction(double horizonNanos) {
        if (!measured() || horizonNanos <= 0) return 0;
        return horizonNanos >= elapsed ? service : (long) (service * horizonNanos / elapsed);
    }
}
