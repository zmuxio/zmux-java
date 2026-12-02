package io.zmux.internal.core;

import static io.zmux.shaping.CoverIntent.Placement.*;
import static io.zmux.shaping.EventKind.*;
import static io.zmux.shaping.RuntimeReason.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.HandshakeCost;
import io.zmux.shaping.*;
import io.zmux.shaping.Event;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises the real record writer and the carrier's progress receipts. */
@Timeout(10)
class CoverWriteTest {
    private static final long US = Time.MICROSECOND;

    private abstract static class Policy implements Shaper {
        final List<Event> feedback = new ArrayList<>();

        @Override public Set<Capability> capabilities() { return Set.of(Capability.PLAN, Capability.BUDGET); }


        @Override public void onEvent(Event event, Effects effects) {
            if (event.kind() == INJECTION_ACCEPTED || event.kind() == INJECTION_REJECTED) feedback.add(event);
        }
    }

    private static Session established() {
        var pair = new ChannelDatagramTest.Pair(null, null);
        pair.pump();
        return pair.a;
    }

    private static void install(Session session, Policy policy, boolean injection) {
        session.setShaper(pipe -> policy, new ShapingBudget(new WireAccount(500, 500, 0, 0), null, injection));
    }

    @Test void recordPlanProducesCoverOnlyAfterOrdinarySelection() throws Exception {
        Session session = established();
        var policy = new Policy() {
            @Override public RecordCursor beginRecords() {
                return view -> {
                    var plan = new RecordPlan();
                    plan.effects().inject(new CoverIntent(1, view.nowNanos(), MERGE_NEXT, 5, false, 0, 0, null));
                    return plan;
                };
            }
        };
        install(session, policy, true);
        long before = session.pipes().get(0).shape().pipeMeters().wireOut();
        Batch batch = new Batch();
        assertFalse(session.pollTransmit(0, 0, batch, 8192, 0));
        assertEquals(0, session.shapingStats().injection().injectionAcceptedRequests());
        session.sendDatagram(null, 0, new byte[] {1, 2, 3});
        assertTrue(session.pollTransmit(0, 0, batch, 8192, US));
        assertEquals(1, batch.messageCount());
        assertEquals(5, session.shapingStats().injectionAcceptedBytes());
        assertTrue(policy.feedback.isEmpty());

        session.writeDone(batch, null, US);
        session.beginShapingTurn(2 * US);
        assertEquals(1, policy.feedback.size());
        assertEquals(US, policy.feedback.getFirst().nowNanos());
        assertEquals(before + batch.bytes(), policy.feedback.getFirst().meters().wireOut());
    }

    @Test void waitingMergeNextSurvivesStreamEnd() throws Exception {
        var pair = new ChannelDatagramTest.Pair(null, null);
        pair.pump();
        Session session = pair.a;
        var ended = new ArrayList<Long>();
        var policy = new Policy() {
            @Override public Set<Capability> capabilities() { return Set.of(Capability.STREAMS); }

            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == STREAM_OPEN) {
                    effects.inject(new CoverIntent(1, 10 * US, MERGE_NEXT, 8, false, 0, 0, null));
                } else if (event.kind() == STREAM_END) {
                    ended.add(event.stream());
                }
            }
        };
        install(session, policy, true);
        var peerStream = pair.b.streams().openStream(true);
        pair.b.sending().write(peerStream, ByteBuffer.wrap(new byte[] {1}), false);
        pair.pump();
        var stream = session.streams().acceptStream(true);
        assertNotNull(stream);
        session.streams().release(stream);
        pair.pump();
        assertEquals(List.of(stream.tab.id()), ended);

        var batch = new Batch();
        assertFalse(session.pollTransmit(0, 0, batch, 8192, 10 * US));
        assertTrue(policy.feedback.isEmpty());
        session.sendDatagram(null, 0, new byte[] {2});
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 10 * US));
        assertEquals(1, batch.messageCount());
        session.writeDone(batch, null, 10 * US);
        session.beginShapingTurn(10 * US);
        assertEquals(1, policy.feedback.size());
        var result = policy.feedback.getFirst();
        assertEquals(INJECTION_ACCEPTED, result.kind());
        assertEquals(1, result.requestId());
        assertEquals(8, result.length());
    }

    @Test void anEarlyFirstFrameEndsTheIntentAndLaterFramesStayOrdinary() throws Exception {
        Session session = established();
        var policy = new Policy() {
            @Override public Set<Capability> capabilities() { return Set.of(Capability.STREAMS); }

            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == STREAM_OPEN) {
                    effects.inject(new CoverIntent(1, 10 * US, MERGE_STREAM_FIRST_FRAME, 8, false, 0, 0, event.stream()));
                }
            }
        };
        install(session, policy, true);
        var stream = session.streams().openStream(true);
        session.sending().write(stream, ByteBuffer.wrap(new byte[] {1}), false);
        var batch = new Batch();
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        session.writeDone(batch, null, 0);
        session.sending().write(stream, ByteBuffer.wrap(new byte[] {2}), false);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 10 * US));
        session.writeDone(batch, null, 10 * US);
        assertEquals(1, policy.feedback.size());
        assertEquals(CLIPPED_ROOM, policy.feedback.getFirst().reason());
        assertEquals(0, session.shapingStats().wireSpent());
    }

    @Test void resetKeepsLifetimeProgressAndExcludesLateProofFromTheNewWindow() throws Exception {
        Session session = established();
        var policy = new Policy() {
            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == START) effects.wake(US);
                if (event.kind() == TIMER) effects.resetWindow(0, 1);
            }
        };
        install(session, policy, true);
        var shape = session.pipes().get(0).shape();
        long before = shape.pipeMeters().wireOut();
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[20]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        int oldLength = batch.bytes();
        session.writeProgress(batch, 2, 0);
        session.handleTimeout(US);
        session.writeProgress(batch, 2, US);
        session.writeDone(batch, null, US);
        assertEquals(before + oldLength, shape.pipeMeters().wireOut());
        assertEquals(0, shape.pipeMeters().windowOut(0));
        assertEquals(oldLength, shape.pipeMeters().windowOut(1));

        session.sendDatagram(null, 0, new byte[10]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 2 * US));
        int newLength = batch.bytes();
        session.writeDone(batch, null, 2 * US);
        assertEquals(before + oldLength + newLength, shape.pipeMeters().wireOut());
        assertEquals(newLength, shape.pipeMeters().windowOut(0));
    }

    @Test void replacementKeepsAttachmentProofAndStartsAnEmptyMachineWindow() throws Exception {
        Session session = established();
        install(session, new Policy() {}, true);
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[] {1});
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        session.writeProgress(batch, 2, 0);
        var pipe = session.pipes().get(0);
        long before = pipe.shape().pipeMeters().wireOut();
        assertEquals(2, pipe.shape().pipeMeters().windowOut(0));

        session.setPipeShaper(0, new Policy() {});
        assertEquals(before, pipe.shape().pipeMeters().wireOut());
        assertEquals(0, pipe.shape().pipeMeters().windowOut(0));
        session.writeDone(batch, null, US);
        assertEquals(before + batch.bytes() - 2, pipe.shape().pipeMeters().wireOut());
        assertEquals(0, pipe.shape().pipeMeters().windowOut(0));
    }

    @Test void targetUsesTheFinalOrdinaryRecordAndItsEncodedSize() throws Exception {
        Session session = established();
        var policy = new Policy() {
            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == START) effects.inject(new CoverIntent(1, 0, MERGE_NEXT, 55, true, 0, 0, null));
            }
        };
        install(session, policy, true);
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[20]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        assertEquals(55, batch.bytes());
        assertEquals(1, batch.messageCount());
        assertTrue(session.shapingStats().injectionAcceptedBytes() > 0);
        session.writeDone(batch, null, 0);
        session.beginShapingTurn(US);
        var event = policy.feedback.getFirst();
        assertEquals(INJECTION_ACCEPTED, event.kind());
        assertEquals(55, event.meters().windowOut(0));
        assertEquals(event.length(), event.wireCost());
    }

    @Test void candidateReservationSettlesInItsDispatchWindowAfterBaselineExpiry() throws Exception {
        Session session = established();
        var policy = new Policy() {
            @Override public Set<Capability> capabilities() { return Set.of(Capability.OUTBOUND, Capability.BUDGET); }

            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == OUTBOUND && event.nowNanos() == 0) {
                    effects.inject(new CoverIntent(1, 0, MERGE_NEXT, event.meters().windowOut(0) + 15, true, 0, 0, null));
                }
            }
        };
        var profile = new ProfileLimits(10, 50_000, 0, Duration.ZERO);
        session.setShaper(pipe -> policy, new ShapingBudget(new WireAccount(200, 200, 0, 0), profile, true));
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[100]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        session.writeDone(batch, null, 0);
        assertTrue(session.shapingMeters().overhead().policy().baselineBytes() >= 100);
        assertEquals(0, session.shapingMeters().overhead().policy().reservedBytes());

        session.sendDatagram(null, 0, new byte[6]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 10 * Time.SECOND - US));
        assertEquals(5, session.shapingMeters().overhead().policy().reservedBytes());

        long completion = 10 * Time.SECOND + US;
        session.setNow(completion);
        var before = session.shapingMeters().overhead().policy();
        assertEquals(0, before.baselineBytes());
        assertEquals(5, before.reservedBytes());
        session.writeDone(batch, null, completion);
        var after = session.shapingMeters().overhead();
        assertEquals(0, after.policy().reservedBytes());
        assertEquals(5, after.policy().consumedBytes());
        assertEquals(5, after.measuredBytes());

        session.setNow(20 * Time.SECOND);
        assertEquals(0, session.shapingMeters().overhead().policy().consumedBytes());
    }

    @Test void measuredTargetPrecedesDisabledAndFeedbackCannotReenterTheSameTurn() {
        Session session = established();
        var policy = new Policy() {
            @Override public void onEvent(Event event, Effects effects) {
                super.onEvent(event, effects);
                if (event.kind() == START) {
                    effects.inject(new CoverIntent(1, event.nowNanos(), MERGE_NEXT, 0, true, 0, 0, null));
                } else if (event.kind() == INJECTION_REJECTED && event.requestId() == 1) {
                    effects.inject(new CoverIntent(2, event.nowNanos(), MERGE_STREAM_FIRST_FRAME, 8, false, 0, 0, null));
                }
            }
        };
        install(session, policy, false);
        session.beginShapingTurn(US);
        assertTrue(policy.feedback.isEmpty());
        assertEquals(1, session.shapingStats().injection().injectionTargetMetRequests());
        session.beginShapingTurn(US);
        assertEquals(List.of(TARGET_MET), policy.feedback.stream().map(Event::reason).toList());
        session.beginShapingTurn(US);
        assertEquals(List.of(TARGET_MET, CLIPPED_ROOM), policy.feedback.stream().map(Event::reason).toList());
        assertEquals(1, session.shapingStats().injection().injectionRejectedRequests());
        assertEquals(0, session.shapingStats().wireSpent());
    }

    @Test void handshakeProofIsDeduplicatedAndDoesNotSpendCoverCredit() {
        var session = new Session(CoreConfig.builder().build(), 0);
        var policy = new Policy() {
            @Override public void onEvent(Event event, Effects effects) {
                if (event.kind() == START) assertEquals(20, event.meters().wireOut());
            }
        };
        install(session, policy, true);
        var unit = new HandshakeCost.Unit(4, 12, 8, 8, 0);
        var receipt = new HandshakeCost(List.of(unit, unit));
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        session.attachBootstrap(info, info, receipt, 4);
        session.transferHandshake(0, receipt, 4);

        var join = new Batch();
        join.wrap(io.zmux.carrier.OutboundBatch.of(ByteBuffer.wrap(new byte[10])));
        join.handshakePadding(new HandshakePlans.Padding(4, 6));
        session.submitHandshake(join, 0, null, 2, false, US);
        join.handshakeProgress(6, false);
        join.handshakeProgress(6, false);
        join.handshakeProgress(10, true);
        join.handshakeProgress(10, true);
        assertEquals(32, session.pipes().get(0).shape().pipeMeters().wireOut());
        assertEquals(14, session.shapingMeters().overhead().handshakePaddingBytes());
        assertEquals(0, session.shapingStats().wireSpent());
    }

    @Test void admissionUsesTheSamePriorityForEveryLayout() {
        var length = new CoverIntent(1, 0, STANDALONE, 8, false, 0, 0, null);
        assertEquals(DISABLED, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, 0, true, true).reason());
        assertEquals(RATE_LIMIT, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, 0, false, true).reason());
        assertEquals(CLIPPED_ROOM, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, 0, false, false).reason());
        assertEquals(INSUFFICIENT_COVER_CREDIT,
                CoverAdmission.decide(length, 8, 1, n -> n, 0, 0, 0, 0, 0, false, false).reason());
        assertEquals(OVERHEAD_LIMIT, CoverAdmission.decide(length, 8, 1, n -> n, 0, 0, 0, 8, 0, false, false).reason());
    }
}
