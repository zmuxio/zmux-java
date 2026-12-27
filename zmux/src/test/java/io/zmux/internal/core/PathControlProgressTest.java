package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.shaping.Capability;
import io.zmux.shaping.Effects;
import io.zmux.shaping.Event;
import io.zmux.shaping.RecordCursor;
import io.zmux.shaping.RecordPlan;
import io.zmux.shaping.Shaper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class PathControlProgressTest {
    private static final long START = 2 * Time.SECOND;
    private Session s;
    private Pipe original;
    private Pipe other;

    @BeforeEach void twoPipes() throws Exception {
        s = HeldFixture.session(false, Time.SECOND);
        original = s.pipes().get(0);
        other = HeldFixture.addBidi(s, 2);
        s.setNow(START);
        HeldFixture.drain(s, original.id);
        HeldFixture.drain(s, other.id);
        assertSame(original, s.mp().primary());
    }

    private List<Map<String, Object>> acks(Pipe p) throws Exception {
        return HeldFixture.drain(s, p.id).stream().filter(f -> "PIPE_ACK".equals(f.get("type"))).toList();
    }

    private void primaryAck() throws Exception {
        CoreProbe.ackNow(s);
        assertFalse(acks(s.mp().primary()).isEmpty());
    }

    @Test void repeatedPrimarySnapshotsKeepTheFirstCopyDeadlineAndReportLatestBytes() throws Exception {
        primaryAck();
        var lane = original.in().first();
        for (int ms = 10; ms < 50; ms += 10) {
            s.setNow(START + ms * Time.MILLISECOND);
            Poke.set(lane.rx, "pos", lane.rx.pos() + 100);
            primaryAck();
            assertTrue(acks(other).isEmpty());
        }
        s.setNow(START + 50 * Time.MILLISECOND);
        var copies = acks(other);
        assertEquals(1, copies.size());
        var entries = (List<?>) copies.getFirst().get("entries");
        assertEquals(lane.rx.pos(), ((Map<?, ?>) entries.getFirst()).get("position"));
    }

    @Test void aPrimarySnapshotNeedsAnotherControlPipeToScheduleACopy() throws Exception {
        s.setPipe(other.id, Tiers.PipeSettings.builder().hold(true).build());
        primaryAck();
        assertEquals(Time.NEVER, s.mp().protocolDeadline(ProtocolTimeline.Reason.ACK_COPY, s.now()));
    }

    @Test void onlySuspicionOfTheSenderExpeditesTheCopyOntoTheNewPrimary() throws Exception {
        Pipe third = HeldFixture.addBidi(s, 4);
        primaryAck();
        s.mp().health.makeSuspect(third);
        assertTrue(acks(other).isEmpty(), "unrelated suspicion");
        s.mp().health.makeSuspect(original);
        assertSame(other, s.mp().primary());
        assertTrue(acks(original).isEmpty());
        assertEquals(1, acks(other).size());
    }

    @Test void theCopyAvoidsTheMostRecentPrimaryEvenAfterTheOrderChanges() throws Exception {
        primaryAck();
        Poke.set(original.mp().tier, "sendPrio", 1L);
        assertSame(other, s.mp().primary());
        primaryAck();
        Poke.set(original.mp().tier, "sendPrio", 0L);
        assertSame(original, s.mp().primary());
        s.setNow(START + 50 * Time.MILLISECOND);
        assertTrue(acks(other).isEmpty());
        assertEquals(1, acks(original).size());
    }

    private boolean sendsPing(Pipe p) throws Exception {
        return HeldFixture.drain(s, p.id).contains(Map.of("type", "PIPE_PING"));
    }

    private void spend(int slots) throws Exception {
        for (int i = 0; i < slots; i++) {
            CoreProbe.ping(s, original.id);
            assertTrue(sendsPing(original));
        }
    }

    private void queueBoth() {
        CoreProbe.ping(s, original.id);
        s.setNow(s.now() + Time.MILLISECOND);
        CoreProbe.ping(s, other.id);
    }

    @Test void twoRemainingSlotsLetTheYoungerPipeWriteFirst() throws Exception {
        spend(6);
        queueBoth();
        var wake = new AtomicBoolean();
        s.pipes().sharedWriter(() -> wake.set(true));
        var batch = new Batch();
        assertTrue(s.pollTransmit(other.id, 0, batch, Session.DEFAULT_BATCH, s.now()));
        assertFalse(other.mp().health.needPing());
        assertTrue(wake.get(), "other waiters are notified before the write completes");
        assertTrue(sendsPing(original));
        s.writeDone(batch, null, s.now());
        CoreProbe.ping(s, other.id);
        assertFalse(sendsPing(other));
    }

    @Test void carrierRefusalReleasesTheLastSlotAndWakesTheWaitingWriterOnce() throws Exception {
        spend(7);
        queueBoth();
        assertFalse(sendsPing(other));
        var wake = new AtomicBoolean();
        s.pipes().sharedWriter(() -> wake.set(true));
        s.setWritable(original.id, 0, false, s.now());
        assertTrue(wake.getAndSet(false));
        s.setWritable(original.id, 0, false, s.now());
        assertFalse(wake.get());
        assertTrue(sendsPing(other));
    }

    @Test void aPlannedDelayHandsTheLastSlotToTheWaitingWriter() throws Exception {
        spend(7);
        queueBoth();
        s.setShaper(null, io.zmux.TestBudgets.window(10, 0, 0, Duration.ofMillis(2)));
        s.setPipeShaper(original.id, new Shaper() {
            @Override public Set<Capability> capabilities() { return Set.of(Capability.PLAN); }
            @Override public RecordCursor beginRecords() {
                return unused -> new RecordPlan().delayNanos(2 * Time.MILLISECOND);
            }
            @Override public void onEvent(Event event, Effects effects) {}
        });
        assertFalse(sendsPing(other));
        var wake = new AtomicBoolean();
        s.pipes().sharedWriter(() -> wake.set(true));
        assertFalse(sendsPing(original));
        assertTrue(Shaping.delaying(original, s.now()));
        assertTrue(wake.getAndSet(false));
        assertFalse(sendsPing(original));
        assertFalse(wake.get());
        assertTrue(sendsPing(other));
    }

    @Test void expiringSlotsWakeYoungerWaitersEvenWithOneSlotStillUnused() throws Exception {
        spend(7);
        queueBoth();
        assertFalse(sendsPing(other));
        long due = START + Time.SECOND;
        assertEquals(due, s.mp().protocolDeadline(ProtocolTimeline.Reason.PING, s.now()));
        s.setNow(due);
        var wake = new AtomicBoolean();
        s.pipes().sharedWriter(() -> wake.set(true));
        s.mp().health.pingTimer(due, true);
        assertTrue(wake.getAndSet(false));
        assertEquals(Time.NEVER, s.mp().protocolDeadline(ProtocolTimeline.Reason.PING, due));
        assertTrue(sendsPing(other));
    }
}
