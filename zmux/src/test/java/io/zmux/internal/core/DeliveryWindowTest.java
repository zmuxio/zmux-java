package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.PeerReceiveQuality.Load;
import io.zmux.internal.wire.TransportParams;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The delivery windows of an outbound pipe, from scripted sends and acknowledgements on a controlled clock: their
 * timing under clock granularity, clustered and delayed acknowledgements, idle gaps and stalls, the whole-round-trip
 * rule, the limits that decide their load, and the reports built from them.
 */
class DeliveryWindowTest {
    private static final long US = Time.MICROSECOND, MS = Time.MILLISECOND, SEC = Time.SECOND;
    /** The flows run at 768 KiB/s, acknowledged every 16 KiB. */
    private static final long FLOW_RATE = 768 << 10, FLOW_BATCH = 16 << 10;

    record Window(long start, long end, long interval, long bytes, Load load) {}

    /** One outbound pipe of a multipath session with peer reports, driven through the real acknowledgement path. */
    static final class Rig {
        final Session session = PipeTargetTest.session();
        final Pipe pipe;
        final Pipe.OutLane lane;
        final AckEngine.Send ps;
        final AckEngine engine;
        final PeerQuality reports;
        final long peerDelay;
        final List<Window> windows = new ArrayList<>();

        Rig() {
            var info = new CarrierInfo(Framing.BYTES, false, false, false, true); // unpaced: a window may prove a backlog
            var attach = new Attach(true, 2, 0, 0, 0, -1, Double.NaN, Attach.OUT_ACTIVE, Attach.IN_OPEN, false, 0);
            pipe = new Pipe(2, null, new Pipe.OutDir(info), attach, null);
            session.pipes.add(pipe);
            lane = pipe.out().lanes.getFirst();
            ps = pipe.out().snd;
            var none = new TransportParams();
            peerDelay = AckEngine.peerDelay(none);
            reports = new PeerQuality(session.pipes, session.stats, SEC, SEC, session.conn.receiveAccount(),
                    java.util.function.LongUnaryOperator.identity());
            var pacer = new Pacer(CoreConfig.defaults(), 65536, peerDelay, null, true);
            engine = new AckEngine(none, none, session.pipes.all(), pacer, new AckEngine.Port() {
                @Override public void activity() { }
                @Override public void rttSampled(Pipe pipe, long min) { }
                @Override public void advanced(Pipe p, Pipe.OutLane ol, boolean cum) { }
                @Override public boolean quiet() { return false; }
                @Override public void deliveryClosed(Pipe p) {
                    windows.add(new Window(ps.deliveryStart(), ps.deliveryEnd(), ps.deliveryInterval(), ps.deliveryBytes(), ps.deliveryLoad()));
                }
            });
            engine.configure(0, new Features(false, false, false, false, false, true, true, false, true, true,
                    false, false, false, true, true), reports);
        }

        void send(long n, long at) { send(n, at, 0); }

        /** Sends a batch of stream data carrying the given delivery-window limits. */
        void send(long n, long at, int limits) { send(n, at, limits, true); }

        void send(long n, long at, int limits, boolean stream) {
            if (ps.samples().isEmpty()) ps.delivery.discard(); // as onSent does for an idle pipe
            long start = ps.so();
            Poke.set(ps, "so", start + n);
            Poke.set(ps, "elicitEnd", start + n);
            ps.samples().add(new Pipe.Sample(start + n, at, ps.cum(), at, at, 0, false, 0, false, n, 0, 0, 0, 0, stream, 0, limits, false));
            lane.segs.add(start, start + n, start);
        }

        /** Acknowledges through pos, arriving at with the ACK Delay; peer is the ACK Time in the peer's clock (µs), 0: untimed. */
        void ack(long pos, long at, long delay, long peer) {
            engine.receiving(peer != 0, peer);
            engine.acked(lane, pos);
            engine.advanced(pipe, lane, pos, delay / US, at);
        }

        /** The span the next report carries, taken as a written report does; null when there is none. */
        Span report() {
            var send = ps.peerReport();
            var span = send == null ? null : send.report();
            if (span == null) return null;
            var copy = new Span(span.start(), span.end(), span.interval(), span.delivered(), span.load());
            send.reported();
            return copy;
        }
    }

    /** A reported span; its pipe reuses the original. */
    record Span(long start, long end, long interval, long delivered, Load load) {}

    record Arrival(long at, long delay, long peer) {}

    interface Arrive { Arrival at(int k, long receipt); }

    record Event(long at, boolean ack, long pos, long delay, long peer) {}

    private static long transmit(long n) { return (long) ((double) n / FLOW_RATE * 1e9); }

    private static long ceilTo(long t, long g) { return g <= 0 ? t : (t + g - 1) / g * g; }

    /** Whether bytes over d is within FLOW_RATE x (1 ± slack/d). */
    private static boolean within(long bytes, long d, long slack) {
        double got = (double) bytes * 1e9 / d;
        return Math.abs(got / FLOW_RATE - 1) <= (double) slack / d + 1e-9;
    }

    /** A flow at the flow rate acknowledged every batch, rtt apart, each acknowledgement's arrival shaped by arrive. */
    private static List<Event> flow(long length, long rtt, Arrive arrive) {
        var events = new ArrayList<Event>();
        long start = SEC, step = transmit(FLOW_BATCH);
        for (int k = 0; k * step < length; k++) {
            long sent = start + k * step;
            events.add(new Event(sent, false, (k + 1) * FLOW_BATCH, 0, 0));
            var a = arrive.at(k, sent + rtt);
            events.add(new Event(a.at, true, (k + 1) * FLOW_BATCH, a.delay, a.peer));
        }
        // By time, an acknowledgement before a send at the same time.
        events.sort(Comparator.comparingLong(Event::at).thenComparing(e -> !e.ack));
        return events;
    }

    private static List<Event> constantFlow(long length, Arrive arrive) { return flow(length, 50 * MS, arrive); }

    /** Plays the events, taking a report every spacing from 2 s; before runs ahead of each event. */
    private static List<Span> run(Rig r, List<Event> events, long spacing, LongConsumerEvent before) {
        var reports = new ArrayList<Span>();
        long next = 2 * SEC, acked = 0;
        for (var e : events) {
            if (e.at >= next) {
                var q = r.report();
                if (q != null) reports.add(q);
                next += spacing;
            }
            if (before != null) before.accept(e);
            if (!e.ack) {
                r.send(FLOW_BATCH, e.at);
            } else if (e.pos > acked) {
                acked = e.pos;
                r.ack(e.pos, e.at, e.delay, e.peer);
            }
        }
        return reports;
    }

    interface LongConsumerEvent { void accept(Event e); }

    private static List<Span> run(Rig r, List<Event> events) { return run(r, events, SEC, null); }

    /** A flow acknowledged on a clock of granularity g: every window and every report is the rate within 2g over its duration. */
    @ParameterizedTest
    @ValueSource(longs = {MS, 5 * MS, 10 * MS})
    void aCoarseClockMovesAWindowByAtMostItsGranularity(long g) {
        var r = new Rig();
        var reports = run(r, constantFlow(5 * SEC, (k, receipt) -> new Arrival(ceilTo(receipt, g), 0, 0)));
        assertTrue(r.windows.size() >= 20, r.windows.size() + " windows");
        for (var w : r.windows) {
            assertTrue(w.interval >= r.peerDelay && w.interval <= DeliveryWindow.TARGET && within(w.bytes, w.interval, 2 * g), w.toString());
        }
        assertTrue(reports.size() >= 3, reports.size() + " reports");
        for (var q : reports.subList(1, reports.size())) {
            assertTrue(q.interval >= 900 * MS && q.interval <= DeliveryWindow.TARGET && within(q.delivered, q.interval, 2 * g), q.interval + "");
        }
    }

    /** Acknowledgements in clusters of four move a window's ends by at most the cluster's spread. */
    @Test
    void clusteredAcknowledgementsMoveAWindowByAtMostTheClusterSpread() {
        int cluster = 4;
        long spread = transmit((cluster - 1) * FLOW_BATCH);
        var r = new Rig();
        long[] last = {0};
        var reports = run(r, constantFlow(5 * SEC, (k, receipt) -> {
            if (k % cluster == 0) last[0] = receipt + spread;
            return new Arrival(last[0], 0, 0);
        }));
        assertTrue(r.windows.size() >= 10 && reports.size() >= 3);
        for (var w : r.windows) assertTrue(within(w.bytes, w.interval, 2 * spread), w.toString());
        for (var q : reports) assertTrue(within(q.delivered, q.interval, 2 * spread), q.interval + "");
    }

    /**
     * The peer holds each acknowledgement up to its maximum ACK delay and reports the delay: the windows remove it. With
     * ACK Time the peer's clock also removes the acknowledgements' return-trip jitter, and consecutive windows adjoin.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ackDelayAndTheReturnTripAreRemovedFromTheWindows(boolean timed) {
        var r = new Rig();
        run(r, constantFlow(5 * SEC, (k, receipt) -> {
            long delay = jitter(k, r.peerDelay);
            if (!timed) return new Arrival(receipt + delay, delay, 0);
            // The return trip varies by up to 20 ms; the peer's clock is 3 s ahead of ours.
            return new Arrival(receipt + delay + jitter(k + 5, 20 * MS), delay, (receipt + delay + 3 * SEC) / US);
        }));
        assertTrue(r.windows.size() >= 20, r.windows.size() + " windows");
        for (int i = 0; i < r.windows.size(); i++) {
            var w = r.windows.get(i);
            assertTrue(within(w.bytes, w.interval, 2 * US), "only the ACK Delay's microsecond truncation remains: " + w);
            if (i > 0) assertEquals(r.windows.get(i - 1).end, w.start, "each window starts where the previous one ended");
        }
    }

    @Test
    void uncorrectedAckDelaysWouldLeaveTheWindowsOff() {
        var r = new Rig();
        run(r, constantFlow(5 * SEC, (k, receipt) -> new Arrival(receipt + jitter(k, r.peerDelay), 0, 0)));
        assertTrue(r.windows.stream().anyMatch(w -> !within(w.bytes, w.interval, 2 * US)));
    }

    private static long jitter(int k, long limit) { return (long) (k * 7919 % 23) * limit / 23; }

    /** After an idle pipe resumes the first window starts after the pause; a burst shorter than the minimum window is no evidence. */
    @Test
    void aWindowNeverSpansAnIdleGap() {
        var r = new Rig();
        run(r, constantFlow(SEC, (k, receipt) -> new Arrival(receipt, 0, 0)));
        int published = r.windows.size();
        assertTrue(published > 0);
        long resume = 5 * SEC, pos = r.ps.cum();
        for (int i = 0; i < 3; i++) r.send(FLOW_BATCH, resume + (long) i * MS);
        for (int i = 0; i < 3; i++) r.ack(pos + (i + 1) * FLOW_BATCH, resume + 50 * MS + (long) i * 5 * MS, 0, 0);
        assertEquals(published, r.windows.size(), "a burst after the pause published a window");
        var span = r.ps.peerReport() == null ? null : r.ps.peerReport().report();
        assertTrue(span == null || span.end() <= 3 * SEC, "a burst after the pause was reported");
        // A second flow after another pause: its first window starts after it.
        long second = 8 * SEC;
        pos = r.ps.cum();
        long step = transmit(FLOW_BATCH);
        var events = new ArrayList<Event>();
        for (int k = 0; k < 100; k++) {
            long sent = second + k * step;
            events.add(new Event(sent, false, 0, 0, 0));
            events.add(new Event(sent + 50 * MS, true, pos + (k + 1) * FLOW_BATCH, 0, 0));
        }
        events.sort(Comparator.comparingLong(Event::at).thenComparing(e -> !e.ack));
        for (var e : events) {
            if (e.ack) r.ack(e.pos, e.at, 0, 0);
            else r.send(FLOW_BATCH, e.at);
        }
        assertTrue(r.windows.size() > published, "no window after the second resumption");
        var w = r.windows.get(published);
        assertTrue(w.start >= second && within(w.bytes, w.interval, US), "the first window after the pause spans it or is not the rate: " + w);
    }

    /**
     * A window is Backlogged only when no batch it acknowledges was sent in an application-limited bubble or on an
     * unproven share; a bubble sent after the window closed does not reach back into it.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, DeliveryWindow.BUBBLE, DeliveryWindow.RESTRICTED})
    void aWindowTakesTheLimitsOfTheBatchesItAcknowledges(int limit) {
        Load limited = switch (limit) {
            case DeliveryWindow.BUBBLE -> Load.APPLICATION_LIMITED;
            case DeliveryWindow.RESTRICTED -> Load.UNKNOWN;
            default -> Load.BACKLOGGED;
        };
        var r = new Rig();
        long step = transmit(FLOW_BATCH);
        var events = new ArrayList<Event>();
        for (int k = 0; k < 40; k++) {
            long sent = SEC + k * step;
            events.add(new Event(sent, false, (k + 1) * FLOW_BATCH, 0, 0));
            events.add(new Event(sent + 50 * MS, true, (k + 1) * FLOW_BATCH, 0, 0));
        }
        events.sort(Comparator.comparingLong(Event::at).thenComparing(e -> !e.ack));
        // The tenth batch carries the limit: the window acknowledging it takes it, earlier ones do not.
        long limitedEnd = 10 * FLOW_BATCH, acked = 0;
        for (var e : events) {
            if (!e.ack) {
                r.send(FLOW_BATCH, e.at, e.pos == limitedEnd ? limit : 0);
            } else if (e.pos > acked) {
                acked = e.pos;
                r.ack(e.pos, e.at, 0, 0);
            }
        }
        assertTrue(r.windows.size() >= 4, r.windows.size() + " windows");
        long end = FLOW_BATCH; // the first window opens at the first advance
        for (var w : r.windows) {
            long first = end, last = end + w.bytes;
            end = last;
            Load want = first < limitedEnd && limitedEnd <= last ? limited : Load.BACKLOGGED;
            assertEquals(want, w.load, "window over (" + first + ", " + last + "]");
        }
    }

    /** An acknowledgement of all that asked for one leaves no data behind, whatever the bytes after it. */
    @Test
    void aWindowPastTheDataIsNotBacklogged() {
        var r = new Rig();
        run(r, constantFlow(2 * SEC, (k, receipt) -> new Arrival(receipt, 0, 0)));
        assertFalse(r.windows.isEmpty());
        assertEquals(Load.BACKLOGGED, r.windows.getLast().load);
        long now = 4 * SEC;
        r.send(FLOW_BATCH, now);
        r.send(FLOW_BATCH, now);
        r.ack(r.ps.so() - FLOW_BATCH, now + 50 * MS, 0, 0);
        int published = r.windows.size();
        long start = r.ps.so();
        Poke.set(r.ps, "so", start + 20); // an acknowledgement of the peer's, say
        r.lane.segs.add(start, start + 20, start);
        r.ack(start + 20, now + 2 * SEC, 0, 0);
        assertEquals(published + 1, r.windows.size());
        assertNotEquals(Load.BACKLOGGED, r.windows.getLast().load);
    }

    /**
     * A window open when the pipe turns suspect is discarded, also when the advance that recovers the pipe would close
     * it; no window is published while the pipe is suspect, also while acknowledgements still trickle in; and the
     * first window after the recovery is published.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aStallDiscardsTheOpenWindowAndTheAdvanceThatEndsItClosesNone(boolean trickle) {
        var r = new Rig();
        long stallAt = 2 * SEC, recoverAt = 2500 * MS;
        var events = new ArrayList<Event>();
        int k = 0;
        for (var e : constantFlow(5 * SEC, (i, receipt) -> new Arrival(receipt, 0, 0))) {
            // Without trickle no acknowledgement arrives during the stall; with it every fourth does.
            if (e.ack && e.at >= stallAt && e.at < recoverAt && (++k % 4 != 0 || !trickle)) continue;
            events.add(e);
        }
        long[] marks = new long[3]; // suspect, recovered, first advance after
        long acked = 0;
        for (var e : events) {
            if (marks[0] == 0 && e.at >= stallAt) {
                marks[0] = e.at;
                Poke.set(r.pipe.mp().health, "out", Attach.OUT_SUSPECT);
            } else if (marks[0] != 0 && marks[1] == 0 && e.ack && e.at >= recoverAt) {
                marks[1] = e.at; // this advance recovers the pipe, once it has been examined
            } else if (marks[1] != 0 && marks[2] == 0 && e.ack) {
                marks[2] = e.at;
            }
            if (!e.ack) {
                r.send(FLOW_BATCH, e.at);
            } else if (e.pos > acked) {
                acked = e.pos;
                r.ack(e.pos, e.at, 0, 0);
                if (marks[1] == e.at) Poke.set(r.pipe.mp().health, "out", Attach.OUT_ACTIVE);
            }
        }
        assertNotEquals(0, marks[2], "the stall did not end");
        boolean published = false;
        for (var w : r.windows) {
            assertFalse(w.start < marks[1] && w.end > marks[0], "window " + w + " overlaps the stall");
            published |= w.start == marks[2];
        }
        assertTrue(published, "no window opened at the first advance after the recovery");
    }

    /** A window opened between round ends waits for a whole round trip, also one reopened mid-round after a withdrawal. */
    @Test
    void aWindowOpenedMidRoundWaitsForAWholeRoundTrip() {
        long rtt = 300 * MS;
        var r = new Rig();
        var events = flow(5 * SEC, rtt, (k, receipt) -> new Arrival(receipt, 0, 0));
        boolean[] withdrawn = {false};
        run(r, events, SEC, e -> {
            if (!withdrawn[0] && e.ack && e.at >= 3100 * MS) {
                withdrawn[0] = true;
                r.ps.delivery.discard();
            }
        });
        assertTrue(r.windows.size() >= 8, r.windows.size() + " windows");
        for (var w : r.windows) assertTrue(w.interval >= rtt - transmit(FLOW_BATCH), "window " + w + " shorter than the round trip");
    }

    /**
     * Where the position advances less than once a second, as on a slow carrier acknowledged in large units, each
     * window closes at the next advance and a report carries it whole; none is dropped for its length.
     */
    @ParameterizedTest
    @ValueSource(longs = {50, 3000})
    void sparseAdvancesGiveWindowsLongerThanASecond(long rttMs) {
        long gap = 1333 * MS;
        var r = new Rig();
        var events = new ArrayList<>(flow(20 * SEC, rttMs * MS, (k, receipt) -> new Arrival(ceilTo(receipt, gap), 0, 0)));
        // One acknowledgement per gap: the last of those arriving together.
        var last = new java.util.HashMap<Long, Long>();
        for (var e : events) if (e.ack) last.merge(e.at, e.pos, Math::max);
        events.removeIf(e -> e.ack && e.pos != last.get(e.at));
        var reports = run(r, events, SEC, null);
        long covered = 0;
        for (var w : r.windows) {
            if (w.end > 21 * SEC) break; // the flow ended within it
            assertTrue(w.interval >= gap && within(w.bytes, w.interval, 2 * transmit(FLOW_BATCH)), "window " + w);
            covered += w.interval;
        }
        assertTrue(covered >= 14 * SEC && reports.size() >= 5, r.windows.size() + " windows cover " + covered + " ns, " + reports.size() + " reports");
        assertTrue(reports.stream().anyMatch(q -> q.interval >= gap), "a report carries a window whole");
    }

    /** A window that acknowledges no stream data proves no backlog, however unlimited its batches. */
    @Test
    void aWindowWithoutStreamDataIsNotBacklogged() {
        for (boolean stream : new boolean[] {false, true}) {
            var r = new Rig();
            long step = transmit(FLOW_BATCH), acked = 0;
            var events = new ArrayList<Event>();
            for (int k = 0; k < 30; k++) {
                long sent = SEC + k * step;
                events.add(new Event(sent, false, (k + 1) * FLOW_BATCH, 0, 0));
                events.add(new Event(sent + 50 * MS, true, (k + 1) * FLOW_BATCH, 0, 0));
            }
            events.sort(Comparator.comparingLong(Event::at).thenComparing(e -> !e.ack));
            for (var e : events) {
                if (!e.ack) r.send(FLOW_BATCH, e.at, 0, stream);
                else if (e.pos > acked) {
                    acked = e.pos;
                    r.ack(e.pos, e.at, 0, 0);
                }
            }
            assertFalse(r.windows.isEmpty());
            for (var w : r.windows) assertEquals(stream ? Load.BACKLOGGED : Load.UNKNOWN, w.load, "stream data " + stream);
        }
    }

    /** Reports further apart than a second: each is the newest span of at most 1 s, spans never overlap. */
    @Test
    void reportsFurtherApartThanASecondAreTheNewestNonOverlappingSpans() {
        var r = new Rig();
        long spacing = 1300 * MS;
        var reports = run(r, constantFlow(9 * SEC, (k, receipt) -> new Arrival(receipt, 0, 0)), spacing, null);
        assertTrue(reports.size() >= 5, reports.size() + " reports");
        for (int i = 0; i < reports.size(); i++) {
            var q = reports.get(i);
            long taken = 2 * SEC + i * spacing;
            assertTrue(q.interval <= DeliveryWindow.TARGET && within(q.delivered, q.interval, US), "report " + i + " exceeds the bound or is not the rate");
            assertTrue(q.end >= taken - DeliveryWindow.TARGET - 100 * MS, "report " + i + " carries a stale span");
            if (i > 0) assertTrue(q.start >= reports.get(i - 1).end, "report " + i + " overlaps the previous one");
        }
    }
}
