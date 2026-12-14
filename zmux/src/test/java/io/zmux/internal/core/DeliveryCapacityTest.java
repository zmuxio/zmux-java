package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.memory.MemoryBudget;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Optional;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

/** The member view and cache feedback use the same interval, on a virtual link and clock. */
class DeliveryCapacityTest {
    @Test void creditedBacklogSuppliesCapacityOnlyWithoutLocalPacing() throws Exception {
        for (boolean queueSignal : new boolean[] {true, false}) {
            var path = new ProbeStormTest.Path(queueSignal, true);
            path.advance(100 * Time.MILLISECOND);
            var session = path.client.s;
            var pipe = session.pipes().get(0);
            var feedback = new ArrayList<PathEvidence.Delivery>();
            session.performanceFeedback((member, end, until, rtt, rate) -> {
                if (rate == 0) return;
                var sample = pipe.out().snd.quality(pipe.mp().projection.snapshot().send(), end, path.client.s.config()).delivery().orElseThrow();
                assertEquals(pipe.member().id(), member);
                assertEquals(io.zmux.PeerReceiveQuality.Load.BACKLOGGED, sample.load());
                assertEquals((long) sample.bytesPerSecond(), rate);
                assertEquals(sample.validUntil(), until);
                assertEquals(end, sample.end());
                feedback.add(sample);
            });
            var stream = session.streams().openStream(true);
            var bytes = ByteBuffer.allocate(3 << 20);
            assertTrue(session.sending().write(stream, bytes, false) > 256 << 10);
            boolean measured = false;
            for (int i = 0; i < 60; i++) {
                path.advance(10 * Time.MILLISECOND);
                var quality = pipe.out().snd.quality(pipe.mp().projection.snapshot().send(), path.now, path.client.s.config());
                measured |= quality.delivery().isPresent();
                assertEquals(quality, pipe.out().snd.quality(pipe.mp().projection.snapshot().send(), path.now, path.client.s.config()));
            }
            assertTrue(measured);
            assertEquals(queueSignal, !feedback.isEmpty());
        }
    }

    @Test void creditedBacklogCanProveOneOfTwoConfirmedPaths() throws Exception {
        var path = new ProbeStormTest.Path(true, true);
        path.advance(100 * Time.MILLISECOND);
        var session = path.client.s;
        var second = PipeTargetTest.appendOut(session, false, Attach.OUT_ACTIVE, Attach.IN_ENDED);
        assertTrue(session.pipePeerAttached(second.id));
        session.setPipe(second.id, Tiers.PipeSettings.builder().sendStandby(true).build());
        var pipe = session.pipes().get(0);
        assertTrue(session.pipePeerAttached(pipe.id));

        var stream = session.streams().openStream(true);
        assertTrue(session.sending().write(stream, ByteBuffer.allocate(3 << 20), false) > 256 << 10);
        var observed = new ArrayList<Long>();
        session.performanceFeedback((member, end, until, rtt, rate) -> {
            if (rate != 0) observed.add(end);
        });
        path.advance(600 * Time.MILLISECOND);
        assertFalse(observed.isEmpty());
        assertEquals(2, session.pipes().all().size());
    }

    @Test void aCustomStreamInTheAckIntervalPreventsBacklogProofFromAnotherStream() throws Exception {
        var path = new ProbeStormTest.Path(true, true);
        path.advance(100 * Time.MILLISECOND);
        var session = path.client.s;
        var pipe = session.pipes().get(0);
        var witness = session.streams().openStream(true);
        session.sending().write(witness, ByteBuffer.allocate(3 << 20), false);
        path.advance(90 * Time.MILLISECOND);
        assertNotNull(pipe.out().snd.deliveryBacklog());
        assertEquals(witness.id(), pipe.out().snd.deliveryBacklog().stream());

        var other = session.streams().openStream(true);
        session.setStreamPolicy(other, CoreConfig.Policy.CUSTOM);
        session.sending().write(other, ByteBuffer.allocate(16 << 10), false);
        for (int i = 0; i < 100 && !session.wantsPick(); i++) path.advance(Time.MILLISECOND);
        var request = new PathScheduler.PickRequest();
        assertTrue(session.takePick(request));
        var answers = request.frames.stream().map(frame -> new PathScheduler.PickAnswer(0, frame.len(), false)).toList();
        session.answerPick(request, answers, false);

        for (int i = 0; i < 100 && other.snd.sent() == 0; i++) {
            path.advance(Time.MILLISECOND);
        }
        assertTrue(other.snd.sent() > 0);
        long customTo = pipe.out().snd.so();
        long observed = 0;
        boolean covered = false;
        for (int i = 0; i < 200; i++) {
            path.advance(Time.MILLISECOND);
            var delivery = pipe.out().snd.quality(pipe.mp().projection.snapshot().send(), path.now, path.client.s.config()).delivery().orElse(null);
            if (delivery == null || delivery.end() == observed) continue;
            observed = delivery.end();
            long upper = pipe.out().snd.delivered();
            if (upper >= customTo && upper - delivery.bytes() < customTo) {
                assertNotEquals(io.zmux.PeerReceiveQuality.Load.BACKLOGGED, delivery.load());
                covered = true;
            }
        }
        assertTrue(covered, "an ACK sampled the Custom stream together with earlier bytes");
    }

    @Test void onlyPublishedEvidenceNeedsPaidHistoryAndRetirementRefundsIt() throws Exception {
        var budget = new MemoryBudget(32L << 20, null);
        var pair = CounterSemanticsTest.establishedPair(c -> c.budget(budget));
        try {
            var session = pair[0];
            var pipe = HeldFixture.addBidi(session, 2);
            var evidence = pipe.out().snd.qualityEvidence;
            var account = session.conn.receiveAccount();
            // Exclude the bootstrap ACK, which expires in the same sweep as the new lane.
            var bootstrap = session.pipes.get(0).in().first().timing();
            if (bootstrap != null) bootstrap.clear();
            long initial = budget.used();
            for (int i = 0; i < 200; i++) {
                var current = new PathEvidence.Timing(i, 1000, Duration.ofNanos(i + 1));
                evidence.observe(new PathEvidence(1, Optional.of(current), Optional.empty(), Optional.empty()), null, i);
            }
            assertEquals(initial, budget.used());
            var published = evidence.latest(account).getFirst();
            session.peerQuality().track(published.validUntil());
            long paid = budget.used();
            assertTrue(paid > initial);
            for (int i = 0; i < 200; i++) assertSame(published, evidence.latest(account).getFirst());
            assertEquals(paid, budget.used());
            var next = new PathEvidence.Timing(200, 1001, Duration.ofNanos(1));
            evidence.observe(new PathEvidence(1, Optional.of(next), Optional.empty(), Optional.empty()), null, 200);
            assertTrue(evidence.contains(published, 200));
            assertFalse(evidence.contains(published, 1000));
            var receive = PeerQuality.incoming(pipe).evidence;
            var field = PathEvidence.Field.QUEUE_DELAY;
            for (int i = 0; i < 200; i++) assertNotNull(receive.observeReceive(field, i, i, 1000, 1, 200, account));
            assertTrue(budget.used() > paid);
            receive.invalidate(field, 1);
            assertEquals(paid, budget.used());
            session.peerQuality().timedAck(pipe, pipe.in().first(), Time.SECOND, 1);
            assertTrue(budget.used() > paid);
            session.peerQuality().expire(Time.SECOND + session.peerQuality().window());
            assertEquals(initial, budget.used());
            session.peerQuality().timedAck(pipe, pipe.in().first(), 40 * Time.SECOND, 2);
            assertTrue(budget.used() > initial);
            session.pipes.remove(pipe);
            assertEquals(initial, budget.used());
        } finally {
            for (var session : pair) session.finishClose();
        }
        assertEquals(0, budget.used());
    }

    @Test void shortAckExchangesSpillOnlyTheFifthReceiptAndRefundOnExpiry() {
        var budget = new MemoryBudget(16L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 65536, 0, 0, true, 65535);
        var timing = new ReceiveTiming(account);
        long initial = budget.used();
        long step = Time.MILLISECOND;
        long window = 10 * step;
        try {
            for (int i = 0; i < 4; i++) timing.observe(i * step, i * 1000L, step, window);
            assertEquals(initial + 64, budget.used());
            timing.observe(4 * step, 4000, step, window);
            assertEquals(initial + 64 + 96, budget.used());
            for (int i = 0; i < 5; i++) {
                timing.expire(window + i * step, window);
                assertEquals(4 - i, timing.count());
                assertEquals(initial + (i == 4 ? 0 : 64), budget.used());
            }
        } finally {
            timing.clear();
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void equalAckOffsetsRetainExactExpiryWithoutOneNodePerReceipt() {
        var budget = new MemoryBudget(16L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 65536, 0, 0, true, 65535);
        long initial = budget.used();
        var timing = new ReceiveTiming(account);
        long step = Time.MILLISECOND;
        long window = 512 * step;
        try {
            for (int i = 0; i < 1024; i++) {
                timing.observe(i * step, i * 1000L, 2L * i, window);
                assertEquals(Math.min(i + 1, 512), timing.count());
                if (i > 0) {
                    var estimate = timing.estimate(i * step, window);
                    assertEquals(i, estimate.downlink(), "newest minimum supplies the SRTT");
                    assertEquals((i - 1) * step + window, estimate.expires());
                }
            }
            long paid = budget.used() - initial;
            assertTrue(paid >= 510L * Long.BYTES && paid < 512L * 16);
            timing.expire(1533 * step, window);
            assertEquals(2, timing.count());
            assertEquals(initial + 64, budget.used());
            assertNull(timing.estimate(1534 * step, window));
            assertEquals(1, timing.count());
            timing.expire(1535 * step, window);
            assertEquals(initial, budget.used());
        } finally {
            timing.clear();
            account.close();
        }
        assertEquals(0, budget.used());
    }

    @Test void timedAckHistoryExpiresAndAnUnfundedMinimumCannotBiasTheEstimate() {
        var budget = new MemoryBudget(16L << 20, null);
        var account = ConnFlow.reserveInitial(budget, 65536, 0, 0, true, 65535);
        long initial = budget.used();
        var timing = new ReceiveTiming(account);
        long step = Time.MILLISECOND;
        long window = 4 * step;
        for (int i = 0; i < 1000; i++) {
            timing.observe(i * step, i * 999L, step, window);
            if (i >= 3) {
                assertEquals(4, timing.count());
                assertEquals(3 * Time.MICROSECOND, timing.estimate(i * step, window).queue());
            }
        }
        assertTrue(budget.used() > initial);
        assertNull(timing.estimate(1003 * step, window));
        assertEquals(initial, budget.used());
        long limit = budget.limit();
        budget.limit(initial);
        timing.observe(1004 * step, 1004000, step, window);
        assertEquals(initial, budget.used());
        budget.limit(limit);
        timing.observe(1005 * step, 1005000, step, window);
        timing.observe(1006 * step, 1005999, step, window);
        assertNull(timing.estimate(1008 * step - 1, window));
        assertEquals(Time.MICROSECOND, timing.estimate(1008 * step, window).queue());
        timing.clear();
        account.close();
        assertEquals(0, budget.used());
    }

    @Test void samplesSurvivePageBoundariesAndIndependentRevocation() {
        var evidence = new QualityEvidence();
        var field = PathEvidence.Field.DELIVERY;
        var ids = new java.util.ArrayList<PathEvidence.Sample>();
        for (int i = 0; i < 200; i++) ids.add(evidence.observeReceive(field, i, i, 400 - i, i % 3, 200, null));
        evidence.invalidate(field, 1);
        evidence.observeReceive(field, 201, 300, 500, 4, 300, null);
        for (int i = 0; i < 200; i++) assertEquals(i < 100 && i % 3 != 1, evidence.contains(ids.get(i), 300));
        evidence.observeReceive(field, 202, 500, 600, 5, 500, null);
        assertEquals(1, evidence.latest(null).size());
    }

    @Test void withdrawalInvalidatesAnOlderSampleWithinTheSameHealthGeneration() {
        var evidence = new QualityEvidence();
        var empty = java.util.Optional.<PathEvidence.Timing>empty();
        var original = new PathEvidence.Timing(10, 50, java.time.Duration.ofMillis(1));
        var newer = new PathEvidence.Timing(20, 60, java.time.Duration.ofMillis(2));
        evidence.observe(new PathEvidence(3, java.util.Optional.of(original), empty, java.util.Optional.empty()), null, 10);
        var reference = evidence.latest(null).getFirst();
        evidence.observe(new PathEvidence(3, java.util.Optional.of(newer), empty, java.util.Optional.empty()), null, 20);
        assertTrue(evidence.contains(reference, 20));
        assertFalse(evidence.contains(reference, reference.validUntil()));
        var forged = new PathEvidence.Sample(reference.field(), reference.identity(),
                reference.sampledAt(), reference.validUntil() + 1, reference.connection(), reference.counterGeneration());
        assertFalse(evidence.contains(forged, 20));
        evidence.observe(new PathEvidence(3, empty, empty, java.util.Optional.empty()), null, 21);
        evidence.observe(new PathEvidence(3, java.util.Optional.of(newer), empty, java.util.Optional.empty()), null, 22);
        assertFalse(evidence.contains(reference, 22));
        assertEquals(1, evidence.latest(null).size());
    }

    /**
     * Lock 8: an outbound RTT carries its original sample time and its expiry, is reported up to one tick before
     * the expiry and not at it. The current RTT is valid for 30 s, the baseline for 300 s. Only the outbound
     * direction has RTT evidence: {@code CapacitySnapshot.Path} has no inbound quality.
     */
    @Test void outboundRttCarriesItsSampleTimeAndExpiresAtItsValidity() throws Exception {
        assertRttExpiry(new ProbeStormTest.Path(true, true), 30 * Time.SECOND, 300 * Time.SECOND);
    }

    @Test void outboundRttUsesConfiguredValidity() throws Exception {
        long current = 2 * Time.SECOND, minimum = 4 * Time.SECOND;
        assertRttExpiry(new ProbeStormTest.Path(true, true,
                cfg -> cfg.rttEvidenceValidity(current).minRttEvidenceValidity(minimum)), current, minimum);
    }

    private static void assertRttExpiry(ProbeStormTest.Path path, long currentValidity, long minimumValidity) throws Exception {
        path.advance(100 * Time.MILLISECOND);
        var session = path.client.s;
        var stream = session.streams().openStream(true);
        assertTrue(session.sending().write(stream, ByteBuffer.allocate(64 << 10), false) > 0);
        path.advance(600 * Time.MILLISECOND);
        var pipe = session.pipes().get(0);
        var health = pipe.mp().projection.snapshot().send();
        var rtt = pipe.out().snd.rtt();
        assertTrue(rtt.has());
        var quality = pipe.out().snd.quality(health, path.now, path.client.s.config());
        var current = quality.currentRtt().orElseThrow();
        assertEquals(rtt.sampledAt(), current.sampledAt());
        assertEquals(Time.add(current.sampledAt(), currentValidity), current.validUntil());
        assertEquals(java.time.Duration.ofNanos(rtt.smoothed()), current.rtt());
        var baseline = quality.baselineRtt().orElseThrow();
        assertEquals(rtt.minAt(), baseline.sampledAt());
        assertEquals(Time.add(baseline.sampledAt(), minimumValidity), baseline.validUntil());
        // The view is a function of the reading time: read it one tick before and at each expiry.
        assertEquals(current, pipe.out().snd.quality(health, current.validUntil() - 1, path.client.s.config()).currentRtt().orElseThrow());
        assertTrue(pipe.out().snd.quality(health, current.validUntil(), path.client.s.config()).currentRtt().isEmpty());
        assertEquals(baseline, pipe.out().snd.quality(health, baseline.validUntil() - 1, path.client.s.config()).baselineRtt().orElseThrow());
        assertTrue(pipe.out().snd.quality(health, baseline.validUntil(), path.client.s.config()).baselineRtt().isEmpty());
    }
}
