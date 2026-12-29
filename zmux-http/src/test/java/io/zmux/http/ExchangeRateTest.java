package io.zmux.http;

import static org.junit.jupiter.api.Assertions.assertTrue;
import io.zmux.internal.exchange.ExchangeAccess;
import org.junit.jupiter.api.Test;

/** One virtual FIFO link. DOWN confirmations can advance only in piece order. */
class ExchangeRateTest {
    private static final int LIMIT = Exchange.BODY_MAX - Exchange.REQ_OVERHEAD;
    private record Flight(long sent, long ack, int bytes, boolean retry) {}
    private record Sample(double rate, long bytes, long waitNanos) {}

    private static final class Link {
        final PieceSizing sizing = new PieceSizing();
        final Flight[] slots;
        final boolean down;
        final int turn;
        long now = 1_000_000_000L, link = now, lastAck;
        int seed;
        boolean fixed;

        Link(int count, int floor, boolean down, int ms, int seed) {
            slots = new Flight[count];
            this.down = down;
            this.seed = seed;
            turn = floor / 2;
            sizing.offered(turn);
            sizing.delivered(1, count, LIMIT, now - ms * 1_000_000L, now);
        }

        int send(int ms, int mb, boolean varied) {
            int k = 0;
            for (int i = 1; i < slots.length && slots[k] != null; i++) {
                if (slots[i] == null || slots[i].ack < slots[k].ack) k = i;
            }
            Flight old = slots[k];
            if (old != null) {
                now = old.ack;
                if (!fixed && !old.retry) sizing.delivered(old.bytes, slots.length, LIMIT, old.sent, now);
            }
            int n = sizing.size(LIMIT, now);
            seed = seed * 1664525 + 1013904223;
            long d = ms * 1_000_000L;
            if (varied) d += 3 * d * (seed >>> 16) / 65536;
            long serial = (long) n * 8000 / mb;
            link = Math.max(link, now) + serial;
            boolean retry = varied && Integer.remainderUnsigned(seed, 100) == 0;
            long ack = link + d + (retry ? d + serial : 0);
            if (down) ack = Math.max(ack, lastAck);
            lastAck = ack;
            slots[k] = new Flight(now, ack, n, retry);
            return n;
        }

        void run(int count, int ms, int mb, boolean varied) {
            for (int i = 0; i < count; i++) send(ms, mb, varied);
        }

        Sample measure(int ms, int mb, boolean varied) {
            send(ms, mb, varied);
            long start = now, total = 0, delay = 0;
            int ahead = turn;
            for (int i = 0; i < 512; i++) {
                long busy = link;
                int n = send(ms, mb, varied);
                total += n;
                if (ahead >= 0) {
                    if (ahead < n) delay = Math.max(busy, now) - start + (long) ahead * 8000 / mb;
                    ahead -= n;
                }
            }
            return new Sample(total * 8000.0 / (now - start), total / 512, delay);
        }
    }

    private static double ceiling(int ms, int mb, int k) {
        return Math.min(mb, k * LIMIT * 8000.0 / (ms * 1e6 + LIMIT * 8000.0 / mb));
    }

    @Test void saturatedRequestsAndPriority() {
        for (int floor : new int[]{32768, 131072})
            for (int ms : new int[]{1, 20, 100, 300})
                for (int mb : new int[]{10, 100, 1000})
                    for (int k : new int[]{1, 2, 4})
                        for (boolean down : new boolean[]{false, true}) {
                            var l = new Link(k, floor, down, ms, 1);
                            l.run(256, ms, 10, false);
                            l.run(64 * k, ms, mb, false);
                            Sample s = l.measure(ms, mb, false);
                            long bdp = 125L * ms * mb;
                            long bound = Math.min(LIMIT, k == 1 ? Math.max(floor, 9 * bdp)
                                    : Math.max(Math.ceilDiv(floor / 2, k), Math.ceilDiv(bdp, k - 1)));
                            String details = floor + " " + ms + " " + mb + " " + k + " " + down + " " + s;
                            assertTrue(s.rate >= 0.9 * ceiling(ms, mb, k), details);
                            assertTrue(s.bytes <= bound + 1, details);
                            long gap = Math.max(k * bound - bdp, bdp - (k - 2) * bound);
                            long worst = s.waitNanos, sum = worst;
                            for (int i = 1; i < k; i++) {
                                long wait = l.measure(ms, mb, false).waitNanos;
                                worst = Math.max(worst, wait);
                                sum += wait;
                            }
                            long cycle = Math.max(k * (k * bound - bdp), bdp + bound);
                            assertTrue(sum <= (cycle + k * (floor / 2L + k)) * 8000 / mb, details + " sum " + sum);
                            assertTrue(s.waitNanos > 0 && worst <= (gap + floor / 2 + k) * 8000 / mb,
                                    details + " worst " + worst);
                        }
    }

    @Test void changingPathsAndRetries() {
        int[][] paths = {{20,1000,200,1000}, {200,1000,20,1000}, {20,1000,20,10}, {20,10,20,1000},
                {20,10,200,10}, {200,10,20,10}, {20,100,200,100}, {200,100,20,100}};
        for (int k : new int[]{1,2,4})
            for (boolean down : new boolean[]{false,true})
                for (int seed : new int[]{1,42,1234})
                    for (int[] c : paths) {
                        int ms = c[2], mb = c[3];
                        var l = new Link(k, 32768, down, c[0], seed);
                        l.run(40 * k, c[0], c[1], false);
                        l.run((ExchangeAccess.RATE_ROUNDS + 2) * k, ms, mb, false);
                        String details = java.util.Arrays.toString(c) + " " + k + " " + down + " " + seed;
                        if (c[1] > mb) assertTrue(l.sizing.size(LIMIT, l.now) <= 10 * ms * mb * 125 / k, details);
                        l.run((30 - ExchangeAccess.RATE_ROUNDS) * k, ms, mb, false);
                        Sample clean = l.measure(ms, mb, false);
                        assertTrue(clean.rate >= 0.9 * ceiling(ms, mb, k), details + clean);
                        var reference = new Link(k, 32768, down, ms, l.seed);
                        reference.fixed = true;
                        l.run(32 * k, ms, mb, true);
                        reference.run(32 * k, ms, mb, true);
                        Sample noisy = l.measure(ms, mb, true);
                        var full = reference.measure(ms, mb, true);
                        assertTrue(noisy.rate >= 0.9 * full.rate, details + noisy + full);
                    }
    }

    @Test void restartAfterIdleAndSmallWrites() {
        for (int k : new int[]{1, 2, 4}) {
            for (boolean down : new boolean[]{false, true}) {
                var l = new Link(k, 32768, down, 20, 42);
                l.run(40 * k, 20, 10, false);
                l.now = l.link + ExchangeAccess.MIN_RTT_WINDOW + 1_000_000_000L;
                java.util.Arrays.fill(l.slots, null);
                org.junit.jupiter.api.Assertions.assertEquals(LIMIT, l.sizing.size(LIMIT, l.now));
                for (int i = 0; i < 64; i++) {
                    long sent = l.now;
                    l.now += 1_000_000L;
                    l.sizing.delivered(1, k, LIMIT, sent, l.now);
                }
                org.junit.jupiter.api.Assertions.assertEquals(LIMIT, l.sizing.size(LIMIT, l.now));
                l.run(32 * k, 1, 1000, false);
                Sample sample = l.measure(1, 1000, false);
                assertTrue(sample.rate >= 0.9 * ceiling(1, 1000, k), sample.toString());
            }
        }
    }
}
