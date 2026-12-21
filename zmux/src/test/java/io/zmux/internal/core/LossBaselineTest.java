package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.PeerReceiveQuality;
import io.zmux.internal.wire.FrameEncoder;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a session reports of its carriers' counters, and for how long it keeps the sample it counts from. */
@Timeout(20)
final class LossBaselineTest {
    /** Two outbound pipes of one session. */
    private static final class Sender {
        final DeliveryWindowTest.Rig rig = new DeliveryWindowTest.Rig();
        final PipeTable pipes = rig.session.pipes;

        Pipe add(long id) {
            var pipe = new Pipe(id, null, new Pipe.OutDir(new CarrierInfo(Framing.BYTES, false, false, false, true)), null, null);
            pipes.add(pipe);
            return pipe;
        }

        /** One window delivered on the pipe until now. */
        static void deliver(Pipe pipe, long now) {
            pipe.out().snd.ensurePeerReport().observe(now - Time.MILLISECOND, now, Time.MILLISECOND, 1200,
                    PeerReceiveQuality.Load.BACKLOGGED, false);
        }

        /** The report written at now in this much room, empty when there is none. */
        Map<String, Object> write(long now, int room) {
            var batch = rig.reports.plan(now, room);
            if (batch == null) return Map.of();
            assertTrue(batch.size() <= room);
            var frame = ByteBuffer.allocate(batch.size());
            batch.encode(frame);
            assertFalse(frame.hasRemaining());
            rig.reports.commit(batch, now);
            return PeerReceiveQualityContractTest.decode(frame.flip(), false);
        }

        /** The losses {pipe, sent, lost, interval, delay} of the report written at now. */
        List<List<Long>> report(long now) { return losses(write(now, FrameEncoder.MAX_QUALITY_SIZE)); }

        static List<List<Long>> losses(Map<String, Object> report) {
            var losses = new ArrayList<List<Long>>();
            for (Object entry : TraceFrames.list(report.getOrDefault("losses", List.of()))) {
                Map<String, Object> e = TraceFrames.map(entry);
                losses.add(java.util.stream.Stream.of("pipe", "sent", "lost", "interval_us", "delay_us").map(k -> TraceFrames.num(e.get(k))).toList());
            }
            return losses;
        }
    }

    private static CarrierCounters.Sample sample(long second, String source, long sent, long lost) {
        return new CarrierCounters.Sample(second * Time.SECOND, source, 0, sent, lost);
    }

    @Test void aBaselineEndsWithTheLastPipeOnItsCarrier() {
        var sender = new Sender();
        var counters = new TestCounters();
        counters.publish(sample(1, "quic", 100, 1));
        Pipe second = sender.add(4), first = sender.pipes.get(2);
        sender.pipes.setCarrierCounters(4, counters);
        sender.pipes.setCarrierCounters(2, counters);
        counters.publish(sample(2, "quic", 200, 3));
        assertEquals(List.of(List.of(2L, 100L, 2L, 1_000_000L, 0L)), sender.report(2 * Time.SECOND));

        counters.publish(sample(3, "quic", 250, 4));
        sender.pipes.remove(first);
        Pipe third = sender.add(6);
        sender.pipes.setCarrierCounters(6, counters);
        assertEquals(List.of(List.of(4L, 50L, 1L, 1_000_000L, 0L)), sender.report(3 * Time.SECOND), "a remaining pipe keeps the baseline");

        counters.publish(sample(4, "quic", 300, 9));
        sender.pipes.remove(second);
        sender.pipes.remove(third);
        sender.add(8);
        sender.pipes.setCarrierCounters(8, counters);
        assertEquals(List.of(), sender.report(4 * Time.SECOND), "a carrier used again counts from its new attachment");
        counters.publish(sample(5, "quic", 310, 10));
        assertEquals(List.of(List.of(8L, 10L, 1L, 1_000_000L, 0L)), sender.report(5 * Time.SECOND));
    }

    @Test void anotherSourceOrCarrierStartsANewCount() {
        var sender = new Sender();
        var counters = new TestCounters();
        counters.publish(sample(1, "quic", 100, 1));
        sender.pipes.setCarrierCounters(2, counters);
        counters.publish(sample(2, "tcp", 500, 5));
        assertEquals(List.of(), sender.report(2 * Time.SECOND));
        counters.publish(sample(3, "tcp", 600, 8));
        assertEquals(List.of(List.of(2L, 100L, 3L, 1_000_000L, 0L)), sender.report(3 * Time.SECOND));

        var moved = new TestCounters();
        moved.publish(sample(3, "tcp", 10, 0));
        sender.pipes.setCarrierCounters(2, moved);
        moved.publish(sample(4, "tcp", 30, 2));
        assertEquals(List.of(List.of(2L, 20L, 2L, 1_000_000L, 0L)), sender.report(4 * Time.SECOND));
        sender.pipes.setCarrierCounters(2, null);
        assertEquals(List.of(), sender.report(5 * Time.SECOND));
    }

    @Test void everySessionOnACarrierReportsTheWholeLoss() {
        var counters = new TestCounters();
        counters.publish(sample(1, "quic", 0, 0));
        Sender a = new Sender(), b = new Sender();
        a.pipes.setCarrierCounters(2, counters);
        b.pipes.setCarrierCounters(2, counters);
        counters.publish(sample(3, "quic", 80, 4));
        var loss = List.of(List.of(2L, 80L, 4L, 2_000_000L, 0L));
        // The sample is dated after the session's reading of its clock: no time has passed since.
        assertEquals(loss, a.report(2 * Time.SECOND));
        assertEquals(loss, b.report(2 * Time.SECOND));
    }

    /** No delivery window is needed: traffic too sparse to close one still has its loss reported. */
    @Test void newlyAcknowledgedBytesAskForASampleOnceItIsDue() {
        var sender = new Sender();
        var rig = sender.rig;
        var counters = new TestCounters();
        sender.pipes.setCarrierCounters(2, counters);
        assertEquals(1, counters.requests(), "the attachment asks for the first");
        counters.publish(sample(1, "quic", 0, 0));
        long[][] acks = {{1000, 2}, {1900, 2}, {2000, 3}, {2999, 3}, {3500, 4}}; // milliseconds, requests after it
        long sent = 0;
        for (long[] ack : acks) {
            long at = ack[0] * Time.MILLISECOND;
            sent += 100;
            rig.send(100, at - 20 * Time.MILLISECOND);
            rig.ack(sent, at, 0, 0);
            assertEquals(ack[1], counters.requests(), ack[0] + " ms");
        }
        assertTrue(rig.windows.isEmpty());
        counters.publish(sample(3, "quic", 50, 5));
        assertEquals(List.of(List.of(2L, 50L, 5L, 2_000_000L, 500_000L)), sender.report(3500 * Time.MILLISECOND));
        assertEquals(Map.of(), sender.write(5 * Time.SECOND, FrameEncoder.MAX_QUALITY_SIZE), "nothing new to report");
    }

    /** With room for one entry the tables take turns, and what was left out stays due. */
    @Test void neitherTableHoldsBackTheOther() {
        var sender = new Sender();
        var counters = new TestCounters();
        counters.publish(sample(0, "quic", 0, 0));
        sender.pipes.setCarrierCounters(2, counters);
        for (int i = 1; i <= 4; i++) {
            counters.publish(sample(i, "quic", i * 100L, i));
            Sender.deliver(sender.pipes.get(2), i * Time.SECOND);
            var report = sender.write(i * Time.SECOND, 20);
            boolean losses = i % 2 == 0;
            assertEquals(losses ? 0 : 1, TraceFrames.list(report.get("entries")).size(), "report " + i);
            assertEquals(losses ? List.of(List.of(2L, 200L, 2L, 2_000_000L, 0L)) : List.of(), Sender.losses(report));
        }
    }

    @Test void aPipeThePeerMayNotHaveNamesNoCarrier() {
        var sender = new Sender();
        var counters = new TestCounters();
        counters.publish(sample(1, "quic", 0, 0));
        sender.pipes.setCarrierCounters(2, counters);
        var joining = new Pipe(1, null, new Pipe.OutDir(new CarrierInfo(Framing.BYTES, false, false, false, true)),
                new Attach(true, 2, 0, 0, 0, -1, Double.NaN, Attach.OUT_JOINING, Attach.IN_JOINING, false, 0), null);
        sender.pipes.add(joining);
        sender.pipes.setCarrierCounters(1, counters);
        counters.publish(sample(2, "quic", 80, 4));
        assertEquals(List.of(List.of(2L, 80L, 4L, 1_000_000L, 0L)), sender.report(2 * Time.SECOND));
    }

    @Test void aReportIsPlannedFromTheRoomOfTheSmallestEntryOn() {
        var sender = new Sender();
        var counters = new TestCounters();
        counters.publish(sample(1, "quic", 100, 1));
        sender.pipes.setCarrierCounters(2, counters);
        counters.publish(sample(2, "quic", 200, 3));
        Sender.deliver(sender.pipes.get(2), 2 * Time.SECOND);
        int room = 1;
        while (sender.rig.reports.plan(2 * Time.SECOND, room) == null) room++;
        var report = sender.write(2 * Time.SECOND, room);
        assertEquals(1, TraceFrames.list(report.get("entries")).size(), "the delivery entry is the smaller one");
        assertEquals(List.of(), Sender.losses(report));
    }
}
