package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.PipeStats.LaneStats;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class LaneOwnershipTest {
    private static Session withLanes(int extraLanes) {
        Session s = new Session(CoreConfig.defaults(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, false, true, false);
        s.pipes().attachBootstrap(info, info);
        Poke.set(s, "peerSeen", true); Poke.set(s, "paramsWritten", true); Poke.set(s, "established", true); Poke.set(s, "state", SessionState.ACTIVE);
        s.peer().maxLanes = 3; s.peer().maxStreamDataBidiRemote = 1 << 20;
        s.streams.peerLimits(10, 0); s.conn.sendLimit(1 << 20);
        Poke.set(s, "feat", new Features(false, false, false, false, false, false, true, false, true, true, false, false, false, false, false));
        Pipe p = s.pipes.get(0); Poke.set(p.out().lo, "offered", true);
        for (int i = 1; i <= extraLanes; i++) {
            var lane = new Pipe.OutLane(i, info, true); p.out().add(lane);
        }
        return s;
    }

    private static Stream stream(Session s, int bytes) throws Exception {
        Stream st = s.streams.openStream(true); s.streams.setPriority(st, 3, true);
        s.send.write(st, ByteBuffer.allocate(bytes), false);
        return st;
    }

    /** Lane n of p at send position pos, acknowledged up to acked. */
    private static Pipe.OutLane at(Pipe p, int n, long pos, long acked) {
        Pipe.OutLane l = p.out().lane(n);
        Poke.set(l.tx, "pos", pos);
        Poke.set(l.ack, "acked", acked);
        return l;
    }

    private static long endOn(Pipe.OutLane l, Stream st) {
        for (Lanes.Bound b : l.bound.values()) if (b.st == st) return b.end();
        throw new AssertionError("not bound to lane " + l.lane);
    }

    /** Builds a batch of ol's writer; commit puts it out on ol (afterBatch), otherwise it is lost. */
    private static boolean writeBatch(Session s, Pipe p, Pipe.OutLane ol, Stream st, boolean commit) {
        Batch b = new Batch(); RecordWriter w = new RecordWriter();
        w.init(b, Framing.BYTES, 65536, 65536);
        try {
            s.tx.writeData(w, p, ol, null); w.end();
            boolean carried = w.touched.contains(st);
            assertNull(p.out().boundLane(st), "bound before the batch went out");
            if (commit) s.tx.afterBatch(w, p, ol);
            return carried;
        } finally { b.discard(); }
    }

    // Every lane's writer asks laneFor about the same direction and gets the same
    // answer; asking binds nothing, and only that lane's writer takes the data.
    @Test void laneForIsPureAndAgreesAcrossLaneWriters() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        at(p, 1, 900, 100); at(p, 2, 300, 100);
        Stream st = stream(s, 1000);
        Pipe.OutLane l2 = p.out().lane(2);
        for (int i = 0; i < 3; i++) assertSame(l2, s.lanes.laneFor(p, st), "least unacknowledged lane");
        assertNull(p.out().boundLane(st));
        for (Pipe.OutLane l : p.out().lanes) assertTrue(l.bound.isEmpty());
        assertFalse(writeBatch(s, p, p.out().lane(0), st, true), "lane 0's writer took another lane's data");
        assertFalse(writeBatch(s, p, p.out().lane(1), st, true), "lane 1's writer took another lane's data");
        assertNull(p.out().boundLane(st));
        assertSame(l2, s.lanes.laneFor(p, st));
        s.streams.release(st);
    }

    @Test void aDirectionBindsOnlyOnceItsBatchIsWritten() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = at(p, 1, 40, 40);
        Stream st = stream(s, 48 << 10);
        assertTrue(writeBatch(s, p, l1, st, true));
        assertSame(l1, p.out().boundLane(st));
        assertEquals(l1.tx.pos(), endOn(l1, st), "the end is the batch's end on its lane");
        assertSame(l1, s.lanes.laneFor(p, st));
        s.streams.release(st);
    }

    @Test void aLostBatchBindsNothingAndAFailedPipeDropsItsBindings() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = p.out().lane(1);
        Stream st = stream(s, 48 << 10);
        assertTrue(writeBatch(s, p, l1, st, false));
        assertNull(p.out().boundLane(st), "a batch that never went out bound its directions");
        assertTrue(l1.bound.isEmpty());
        s.send.write(st, ByteBuffer.allocate(1024), false);
        assertTrue(writeBatch(s, p, l1, st, true));
        assertSame(l1, p.out().boundLane(st));
        p.out().fail();
        assertNull(p.out().boundLane(st));
        for (Pipe.OutLane l : p.out().lanes) assertTrue(l.bound.isEmpty());
        s.streams.release(st);
    }

    @Test void aBoundDirectionNeverMovesAndKeepsItsLatestEnd() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = at(p, 1, 5000, 0), l2 = p.out().lane(2);
        Stream st = stream(s, 1);
        Lanes.bindBatch(p, l1, List.of(st), 3000);
        Lanes.bindBatch(p, l1, List.of(st), 2000);
        assertEquals(3000, endOn(l1, st), "rebinding on the same lane lowered the end");
        Lanes.bindBatch(p, l1, List.of(st), 4000);
        assertEquals(4000, endOn(l1, st));
        assertEquals(1, l1.bound.size());
        assertSame(l1, s.lanes.laneFor(p, st), "a bound direction follows an idler lane");
        assertThrows(IllegalStateException.class, () -> Lanes.bindBatch(p, l2, List.of(st), 10));
        assertTrue(l2.bound.isEmpty());
        assertSame(l1, p.out().boundLane(st));
        s.streams.release(st);
    }

    /** A lane refused before its confirmation does not fail the pipe: its directions are placed again elsewhere. */
    @Test void aRefusedLaneReleasesItsBindings() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = at(p, 1, 500, 0);
        Stream st = stream(s, 1);
        Lanes.bindBatch(p, l1, List.of(st), 500);
        assertSame(l1, p.out().boundLane(st));
        s.lanes.refused(p, l1);
        assertFalse(p.out().failed(), "a refused lane leaves the pipe");
        assertNull(p.out().boundLane(st));
        assertTrue(l1.bound.isEmpty());
        assertNotSame(l1, s.lanes.laneFor(p, st), "placement never picks the refused lane");
        s.streams.release(st);
    }

    @Test void theLanesAcknowledgementOfItsEndUnbinds() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = at(p, 1, 500, 0);
        Stream st = stream(s, 1);
        Lanes.bindBatch(p, l1, List.of(st), 500);
        Poke.set(l1.ack, "acked", 499L);
        s.lanes.acked(p, l1);
        assertSame(l1, p.out().boundLane(st));
        Poke.set(l1.ack, "acked", 500L);
        s.lanes.acked(p, l1);
        assertNull(p.out().boundLane(st));
        assertTrue(l1.bound.isEmpty());
    }

    // The old model rebound a direction to another lane but kept the end on the
    // lane it left: keeping and releasing the binding then compared a position of
    // one lane with the acknowledgement of another. An end now belongs to the
    // one lane the direction is bound to.
    @Test void anEndIsNeverComparedWithAnotherLanesAcknowledgement() throws Exception {
        Session s = withLanes(2);
        Pipe p = s.pipes.get(0);
        Pipe.OutLane l1 = at(p, 1, 5000, 0), l2 = at(p, 2, 9000, 0);
        Stream st = stream(s, 1);
        Lanes.bindBatch(p, l1, List.of(st), 5000);
        Poke.set(l2.ack, "acked", 9000L);
        s.lanes.acked(p, l2);
        assertSame(l1, p.out().boundLane(st), "released by another lane's acknowledgement");
        assertSame(l1, s.lanes.laneFor(p, st), "moved to the idle lane before its own was acknowledged");
        Poke.set(l1.ack, "acked", 5000L);
        s.lanes.acked(p, l1);
        assertNull(p.out().boundLane(st));
    }

    @Test void aDirectionWantsANewLaneOnlyWhenEveryDataLaneIsTaken() throws Exception {
        Session s = withLanes(0);
        Pipe p = s.pipes.get(0);
        Stream a = stream(s, 1), b = stream(s, 1), c = stream(s, 1);
        assertTrue(s.lanes.wantsDataLane(p, a), "no data lane yet");
        assertSame(p.out().lane(0), s.lanes.laneFor(p, a));
        s.peer().maxLanes = 3;
        for (int i = 1; i <= 2; i++) p.out().add(new Pipe.OutLane(i, p.out().lane(0).st.info(), true));
        Pipe.OutLane l1 = at(p, 1, 100, 0), l2 = at(p, 2, 50, 0);
        assertFalse(s.lanes.wantsDataLane(p, a), "a free data lane is left");
        Lanes.bindBatch(p, l1, List.of(a), 100);
        assertFalse(s.lanes.wantsDataLane(p, a), "a bound direction wants no lane");
        assertFalse(s.lanes.wantsDataLane(p, b), "lane 2 is free");
        Lanes.bindBatch(p, l2, List.of(b), 50);
        assertTrue(s.lanes.wantsDataLane(p, c), "every data lane is taken");
        // At the peer's limit no lane is requested: c shares the least loaded lane.
        Poke.set(p.out().lane(0).ack, "acked", 1L);
        s.lanes.want(p);
        assertFalse(p.out().lo.requested(), "a lane requested beyond the limit");
        assertSame(l2, s.lanes.laneFor(p, c), "(bound, unacknowledged, n) order");
        at(p, 2, 500, 0);
        assertSame(l1, s.lanes.laneFor(p, c));
        for (Stream st : List.of(a, b, c)) s.streams.release(st);
    }

    @Test void sharedStreamWorkGrantsItsDataLaneOnly() throws Exception {
        Session session = withLanes(2);
        Pipe pipe = session.pipes.get(0);
        Poke.set(pipe.out().lane(0).tx, "tpSent", true);
        int[] grants = new int[3];
        for (int i = 0; i < grants.length; i++) {
            int lane = i;
            session.pipes.writer(pipe.id, lane, () -> grants[lane]++, null);
        }
        var stream = session.streams.openStream(true);
        session.send.write(stream, ByteBuffer.wrap(new byte[] {7}), false);
        session.routeOutput();
        assertArrayEquals(new int[] {0, 1, 0}, grants);
        session.finishClose();
    }

    @Test void openingTimeoutOnlyRefusesAnUnconfirmedLaneAtItsDeadline() {
        Session s = withLanes(0);
        Pipe p = s.pipes.get(0);
        var info = p.out().lanes.getFirst().st.info();
        assertEquals(1, s.lanes.opened(p.id, info));
        Pipe.OutLane opening = p.out().lane(1);
        long at = s.lanes.deadline();
        assertEquals(s.config().joinDeadline(), at);
        s.lanes.onTimeout(at - 1);
        assertFalse(opening.st.refused());
        s.lanes.onTimeout(at);
        assertTrue(opening.st.refused());
        assertEquals(Time.NEVER, s.lanes.deadline());
        s.lanes.onTimeout(at);
        var actions = new java.util.ArrayList<Action>();
        s.outbox().takeActions(actions);
        assertEquals(List.of(new Action(Action.Kind.RESET_LANE, p.id, opening.lane, Action.DIR_OUT)), actions);
    }

    @Test void snapshotPreservesMissingDirectionsZeroPositionsAndWideLaneIds() {
        Session s = new Session(CoreConfig.defaults(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, false, true, false);
        s.pipes().attachBootstrap(info, info);
        Pipe p = s.pipes.get(0);
        p.out().add(new Pipe.OutLane(1, info, true));
        long wide = 1L << 33;
        var wideInbound = new Pipe.InLane(wide, false, false);
        Poke.set(wideInbound.rx, "pos", wide + 3);
        p.in().add(wideInbound);
        p.in().add(new Pipe.InLane(2, false, false));

        var stats = s.pipeStats(0, 0, 0);
        var zero = OptionalLong.of(0);
        var absent = OptionalLong.empty();
        assertEquals(2L, stats.lanesOut());
        assertEquals(3L, stats.lanesIn());
        assertEquals(zero, stats.epoch());
        assertEquals(absent, stats.replaceBy());
        assertEquals(absent, stats.bytesAcked());
        assertTrue(stats.toString().contains("epoch=OptionalLong[0], replaceBy=OptionalLong.empty"));
        var same = s.pipeStats(0, 0, 0);
        assertEquals(stats, same);
        assertEquals(stats.hashCode(), same.hashCode());
        assertEquals(List.of(
                new LaneStats(0, zero, absent, zero),
                new LaneStats(1, zero, absent, absent),
                new LaneStats(2, absent, absent, zero),
                new LaneStats(wide, absent, absent, OptionalLong.of(wide + 3))), stats.lanes());

        Poke.set(s, "feat", new Features(false, false, false, false, false, false, true, false, true, true, false, false, false, false, false));
        var tracked = s.pipeStats(0, 0, 0);
        assertEquals(zero, tracked.bytesAcked());
        assertEquals(zero, tracked.lanes().get(1).positionAcked());
    }

    @Test void releasingAnUnopenedStreamNeverQueuesControlForAnUnassignedId() throws Exception {
        Session s = new Session(CoreConfig.defaults(), 0);
        Stream stream = s.streams.openStream(true);
        s.streams.release(stream);
        assertFalse(stream.idSet()); assertTrue(stream.snd.cancelled());
        assertNull(s.ctl.first()); assertEquals(0, ControlQueue.bits(stream)); assertEquals(0, s.streams.reserved(0));
    }
    @Test void cancellingAnUnopenedStreamEndsItsImpossibleReverseHalf() throws Exception {
        Session s = new Session(CoreConfig.defaults(), 0);
        Stream stream = s.streams.openStream(true); Waiter reader = Waiter.inert();
        Waiter capacity = Waiter.inert();
        assertFalse(s.send.waitSendCapacity(stream, 1, capacity));
        s.recv.waitRead(stream, reader); s.send.reset(stream, 91);
        var wakes = new java.util.ArrayList<Waiter>(); s.outbox().takeWakes(wakes);
        assertTrue(wakes.contains(reader)); assertTrue(wakes.contains(capacity));
        assertEquals(0, s.send.sendCapacity(stream));
        assertTrue(s.recv.readChunk(stream, 1).fin());
        assertFalse(stream.idSet()); assertNull(s.ctl.first());
    }
    @Test void closingWakesBothObserversOfProvisionalStreams() throws Exception {
        Session s = new Session(CoreConfig.defaults(), 0);
        Stream stream = s.streams.openStream(true); Waiter read = Waiter.inert(), write = Waiter.inert();
        s.recv.waitRead(stream, read); s.send.waitWriteState(stream, write); s.close(0, null);
        var wakes = new java.util.ArrayList<Waiter>(); s.outbox().takeWakes(wakes);
        assertTrue(wakes.contains(read)); assertTrue(wakes.contains(write));
    }

}
