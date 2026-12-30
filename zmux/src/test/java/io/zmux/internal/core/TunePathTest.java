package io.zmux.internal.core;

import static io.zmux.internal.core.Time.MICROSECOND;
import static io.zmux.internal.core.Time.MILLISECOND;
import static io.zmux.internal.core.Time.SECOND;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.Locale;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** One busy stream on a virtual clock. The carrier keeps reporting its first minimum RTT. */
@Timeout(60)
class TunePathTest {
    private static final long TICK = 50 * MICROSECOND;

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "unchanged, 32, 10000, 10, 0, 100",
            "short, 32, 100, 0.1, 0, 1000",
            "before-bulk, 32, 100, 100, 0, 100",
            "10ms, 32, 100, 10, 2, 100",
            "100ms, 32, 100, 100, 2, 100",
            "both-scopes, 1024, 100, 100, 2, 100",
            "10x, 32, 10000, 100, 2, 100",
            "fast, 1024, 100, 100, 2, 1000"
    })
    void longerPath(String name, int kib, int firstUs, double laterMs, int change, int mbps) throws Exception {
        var path = new Path(kib << 10, firstUs * MICROSECOND, mbps * 125000d, 0, 0, false, false);
        Result result = path.simulate(10 * SECOND, change * SECOND, (long) (laterMs * MILLISECOND));
        result.report(name);
        assertTrue(result.mbps >= mbps * 0.99, result.toString());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "slow-reader, 1600, 0, false, false",
            "slow-writer, 0, 4000, false, false",
            "queued-path, 0, 0, true, false",
            "varying-path, 0, 0, true, true"
    })
    void windowStays(String name, int read, int write, boolean deep, boolean varying) throws Exception {
        var path = new Path(1 << 20, 10 * MILLISECOND, 12.5e6, read, write, deep, varying);
        Result result = path.simulate(60 * SECOND, 0, path.first);
        result.report(name);
        assertTrue(result.peak <= 2L * path.window && result.share <= 0.1, result.toString());
    }

    private record Result(double mbps, long window, long peak, double share) {
        void report(String name) {
            System.out.printf(Locale.ROOT, "%s %.2f Mbit/s, final %d KiB, peak %d KiB, trials %.2f%%%n",
                    name, mbps, window >> 10, peak >> 10, share * 100);
        }
    }

    private record Path(int window, long first, double rate, int read, int write, boolean deep, boolean varying) {
        private AckSimTest.End endpoint(CoreConfig.Role role) {
            var cfg = CoreConfig.builder().role(role).transportRole(role);
            cfg.local().initialMaxData = Math.max(1 << 20, window);
            cfg.local().maxStreamDataBidiLocal = cfg.local().maxStreamDataBidiRemote = window;
            var session = new Session(cfg.build(), 0);
            var info = new CarrierInfo(Framing.RECORDS, false, true, false, true);
            session.attachBootstrap(info, info);
            session.tuner.carrierMinRtt(first);
            return new AckSimTest.End(session, new AckSimTest.Link(rate, first / 2), Framing.RECORDS, true);
        }

        private static void arrive(AckSimTest.End end, AckSimTest.Link in, long now) {
            end.s.setNow(now);
            end.deliver(now, in);
            if (DeadlineFixture.next(end.s) <= now) end.s.handleTimeout(now);
            assertNull(end.s.error());
        }

        private void flush(AckSimTest.End end, long now) {
            for (;;) {
                long queued = deep ? 0 : (long) end.out.queued(now);
                end.s.unsentReported(0, 0, queued);
                var snd = end.s.pipes.get(0).out().snd;
                double mark = Math.max(32 << 10, snd.re().value() * snd.rtt().min() / 8e9);
                if (queued >= mark || !end.s.pollTransmit(0, 0, end.b, Session.DEFAULT_BATCH, now)) return;
                for (ByteBuffer message : BatchFixture.messages(end.b)) {
                    byte[] bytes = new byte[message.remaining()];
                    message.get(bytes);
                    end.out.send(now, bytes);
                }
                end.s.writeDone(end.b, null, now);
            }
        }

        Result simulate(long run, long change, long later) throws Exception {
            var a = endpoint(CoreConfig.Role.INITIATOR);
            var b = endpoint(CoreConfig.Role.RESPONDER);
            try {
                long now = 0;
                while (!a.s.established() || !b.s.established()) {
                    now += TICK;
                    arrive(a, b.out, now);
                    flush(a, now);
                    arrive(b, a.out, now);
                    flush(b, now);
                }
                var source = ByteBuffer.allocate(4 << 20);
                var sink = ByteBuffer.allocate(64 << 10);
                var stream = a.s.streams.openStream(true);
                var writer = Waiter.inert();
                Stream peer = null;
                long got = 0, before = 0, sent = 0, peak = 0, trying = 0;
                for (long el = 0; el < run; el += TICK) {
                    now += TICK;
                    if (el == change) a.out.delay = b.out.delay = later / 2;
                    if (varying) a.out.rate = el / (500 * MILLISECOND) % 2 == 0 ? rate : 4e6;
                    if (el == run - 2 * SECOND) before = got;
                    arrive(a, b.out, now);
                    long ms = el / MILLISECOND + 1;
                    long left = write == 0 ? Long.MAX_VALUE : ms * write - sent;
                    if (left > 0) {
                        sent += a.s.send.write(stream, source.clear().limit((int) Math.min(left, source.capacity())), false);
                        a.s.send.waitWrite(stream, writer, source.capacity());
                    }
                    flush(a, now);
                    arrive(b, a.out, now);
                    if (peer == null) peer = b.s.streams.acceptStream(true);
                    long limit = read == 0 ? Long.MAX_VALUE : ms * read;
                    while (peer != null && got < limit) {
                        sink.clear().limit((int) Math.min(limit - got, sink.capacity()));
                        int n = b.s.receiving().read(peer, sink).n();
                        if (n == 0) break;
                        got += n;
                    }
                    flush(b, now);
                    if (peer != null) {
                        peak = Math.max(peak, peer.rcv.window());
                        if (peer.rcv.tune() != null && peer.rcv.tune().delivery.validating()) trying += TICK;
                    }
                }
                assertNotNull(peer);
                return new Result((got - before) * 8 / 2e6, peer.rcv.window(), peak, (double) trying / run);
            } finally {
                a.s.finishClose();
                b.s.finishClose();
            }
        }
    }
}
