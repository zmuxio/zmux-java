package io.zmux.internal.core;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget;
import java.nio.ByteBuffer;
import java.util.Locale;

/**
 * Opt-in, deterministic two-pipe send accounting probe. Run the main method
 * with row names (S-5, S-5-auto, H-3, H-7, H-8) on the test class path.
 * Pass --shared before the rows for a single 1 GiB ledger and diagnostics
 * over the first three seconds after warmup.
 * Both endpoints run the real scheduler, ACK engine and receive-window tuner.
 * Use the same observation periods as the model rows, including peak byte counts from warmup.
 */
final class SendBudgetSimulation {
    private static final int LOW_WATER = 32 << 10;
    private static final long MS = Time.MILLISECOND;

    private record Lane(Session from, Session to, int id, AckSimTest.Link link, Batch batch) {
        Lane(Session from, Session to, int id, double rate, long delay) {
            this(from, to, id, new AckSimTest.Link(rate, delay), new Batch());
        }

        void arrive(long now) throws Exception {
            from.unsentReported(id, 0, (long) link.queued(now));
            from.setWritable(id, 0, link.queued(now) < LOW_WATER, now);
            while (!link.at.isEmpty() && link.head() <= now) {
                link.at.remove();
                var data = ByteBuffer.wrap(link.data.remove());
                var root = new ReadBuf(data, null);
                try {
                    int length = data.remaining();
                    if (to.receive(id, 0, root, data, 0, length, now) != length)
                        throw new AssertionError("incomplete input");
                } finally { root.unref(); }
            }
        }

        void send(long now) throws Exception {
            while (link.queued(now) < LOW_WATER && from.pollTransmit(id, 0, batch, Session.DEFAULT_BATCH, now)) {
                link.send(now, BatchFixture.flat(batch));
                from.writeDone(batch, null, now);
            }
        }
    }

    public static void main(String[] rows) throws Exception {
        boolean shared = rows.length > 0 && rows[0].equals("--shared");
        int first = shared ? 1 : 0;
        if (rows.length == first) throw new IllegalArgumentException("specify S-5, S-5-auto, H-3, H-7 or H-8");
        for (int i = first; i < rows.length; i++) {
            String row = rows[i];
            switch (row) {
                case "S-5", "S-5-auto" -> run(row, shared, 1, 5 * MS, 55 * MS);
                case "H-3" -> run(row, shared, 1, 50 * MS, 100 * MS);
                case "H-7" -> run(row, shared, 10, 50 * MS, 50 * MS);
                case "H-8" -> run(row, shared, 10, MS / 4, MS / 4);
                default -> throw new IllegalArgumentException(row);
            }
        }
    }

    private static void run(String row, boolean shared, int gbps, long firstDelay, long secondDelay) throws Exception {
        boolean fixed = row.equals("S-5");
        var ledger = shared ? new MemoryBudget(1L << 30, null) : null;
        var pair = CounterSemanticsTest.establishedPair(c -> {
            c.policy(CoreConfig.Policy.SPREAD_ETA).probation(0).probeJitter(0).noAutotune(fixed);
            if (fixed) {
                c.local().maxStreamDataBidiRemote = c.local().maxStreamDataBidiLocal = 32L << 20;
                c.local().initialMaxData = 32L << 20;
            }
            c.budget(shared ? ledger : new MemoryBudget(1L << 30, null));
        });
        Session a = pair[0], b = pair[1];
        try {
            // The fixture bypasses Joins. Restore its initial probe so the reverse
            // path also has an RTT sample before the periodic liveness probe.
            for (var endpoint : pair) {
                var pipe = HeldFixture.addBidi(endpoint, 2);
                endpoint.mp().health.requestPing(pipe, endpoint.now());
            }
            int warm = row.equals("H-8") ? 1 : 3;
            int end = row.equals("H-8") ? 5 : 20;
            double rate = gbps * 125_000_000d;
            var lanes = new Lane[]{new Lane(a, b, 0, rate, firstDelay), new Lane(a, b, 2, rate, secondDelay),
                    new Lane(b, a, 0, rate, firstDelay), new Lane(b, a, 2, rate, secondDelay)};
            var source = ByteBuffer.allocate(65536);
            var sink = ByteBuffer.allocate(1 << 20);
            var stream = a.streams().openStream(true);
            Stream peer = null;
            var writer = Waiter.inert();
            long read = 0, retained = 0, unsent = 0;
            long peak = 0, steps = 0, low = 0, stalled = 0, exhausted = 0;
            long start = warm * Time.SECOND;
            long tick = gbps == 1 ? MS / 10 : MS / 40;
            for (long now = 0; now < end * Time.SECOND; now += tick) {
                for (var s : pair) s.setNow(now);
                for (var lane : lanes) lane.arrive(now);
                for (var s : pair) {
                    if (DeadlineFixture.next(s) <= now) s.handleTimeout(now);
                    if (s.error() != null) throw new AssertionError(s.error());
                }
                // A backlogged producer can immediately refill its outstanding request.
                while (a.send.write(stream, source.clear(), false) == source.capacity()) {}
                a.send.waitWrite(stream, writer, 32 << 20);
                if (peer == null) peer = b.streams().acceptStream(true);
                if (peer != null) {
                    for (int n; (n = b.receiving().read(peer, sink.clear()).n()) > 0;) {
                        if (now >= warm * Time.SECOND) read += n;
                    }
                }
                long sent = a.conn.sent();
                for (var lane : lanes) lane.send(now);
                if (ledger != null) {
                    long committed = ledger.used();
                    peak = Math.max(peak, committed);
                    if (now == start + firstDelay * 2) {
                        System.out.printf(Locale.ROOT, "%d ms, queued %d B, credit %d B, %s%n",
                                now / MS, a.conn.unsent(), a.conn.room(), ledger.snapshot());
                    }
                    if (now >= start && now < start + 3 * Time.SECOND) {
                        steps++;
                        if (ledger.limit() - committed < source.capacity()) low++;
                        if (a.conn.sent() == sent) stalled++;
                        if (a.conn.room() == 0) exhausted++;
                    }
                }
                retained = Math.max(retained, a.path().retained());
                unsent = Math.max(unsent, stream.unsent());
            }
            if (ledger != null) {
                System.out.printf(Locale.ROOT, "%d steps, below 64 KiB %d (%.2f%%), no new data %d, no credit %d, "
                                + "peak at step end %d B, pressure transitions %d%n",
                        steps, low, 100.0 * low / steps, stalled, exhausted, peak, ledger.snapshot().sequence());
            }
            if (unsent > a.cfg.sendBuffer()) throw new AssertionError("unsent " + unsent);
            System.out.printf(Locale.ROOT, "%s %.3f MB/s, unsent %d B, retained %d B, window %d B%n",
                    row, read / ((end - warm) * 1_000_000d), unsent, retained, peer == null ? 0 : peer.rcv.window());
        } finally {
            a.finishClose();
            b.finishClose();
        }
    }
}
