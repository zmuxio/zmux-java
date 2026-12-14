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
        session.setShaper(pipe -> policy, io.zmux.TestBudgets.cover(500, 500, 0, 0).withInjection(injection));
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
        assertEquals(List.of(stream.id), ended);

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
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "cover").consumedBytes());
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

    @Test void aPartialSizeFieldSettlesOrdinarySizeThenCoverGrowthBeforeTheFrames() throws CoreException {
        Session session = established();
        install(session, new Policy() {
            @Override public RecordCursor beginRecords() {
                return view -> {
                    var plan = new RecordPlan().padTo(64);
                    plan.effects().inject(new CoverIntent(1, view.nowNanos(), MERGE_NEXT, 2, false, 0, 0, null));
                    return plan;
                };
            }
        }, true);
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[20]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        assertEquals(67, batch.bytes(), "a 65-byte record with a two-byte Size field");
        long baseline = session.shapingStats().accounts().get("ongoing").baselineBytes().orElseThrow();

        session.writeProgress(batch, 1, 0);
        var stats = session.shapingStats();
        assertEquals(0, stats.accounts().get("cover").consumedBytes(), "the first Size byte is ordinary");
        assertEquals(0, stats.accounts().get("ongoing").consumedBytes());
        assertEquals(baseline + 1, stats.accounts().get("ongoing").baselineBytes().orElseThrow());

        session.writeProgress(batch, 2, 0);
        stats = session.shapingStats();
        assertEquals(1, stats.accounts().get("cover").consumedBytes(), "the second Size byte pays as cover");
        assertEquals(1, stats.accounts().get("ongoing").consumedBytes(), "only the cover's window chain pays yet");
        assertEquals(baseline + 1, stats.accounts().get("ongoing").baselineBytes().orElseThrow());
        assertEquals(0, stats.injectionSentBytes(), "none of the cover padding was proved");

        session.writeDone(batch, 2, new java.io.IOException("scripted partial write"), US);
        var cover = session.shapingStats().accounts().get("cover");
        assertEquals(1, cover.consumedBytes());
        assertEquals(0, cover.reservedBytes());
        assertEquals(499, cover.left().orElseThrow());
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
        session.setShaper(pipe -> policy, io.zmux.TestBudgets.cover(io.zmux.TestBudgets.window(10, 50_000, 0, Duration.ZERO), 200, 200, 0, 0));
        var batch = new Batch();
        session.sendDatagram(null, 0, new byte[100]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 0));
        session.writeDone(batch, null, 0);
        assertTrue(io.zmux.TestBudgets.account(session.shapingStats(), "ongoing").baselineBytes().orElseThrow() >= 100);
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "ongoing").reservedBytes());

        session.sendDatagram(null, 0, new byte[6]);
        assertTrue(session.pollTransmit(0, 0, batch, 8192, 10 * Time.SECOND - US));
        assertEquals(5, io.zmux.TestBudgets.account(session.shapingStats(), "ongoing").reservedBytes());

        long completion = 10 * Time.SECOND + US;
        session.setNow(completion);
        var before = io.zmux.TestBudgets.account(session.shapingStats(), "ongoing");
        assertEquals(0, before.baselineBytes().orElseThrow());
        assertEquals(5, before.reservedBytes());
        session.writeDone(batch, null, completion);
        var after = io.zmux.TestBudgets.account(session.shapingStats(), "ongoing");
        assertEquals(0, after.reservedBytes());
        assertEquals(5, after.windowBytes().orElseThrow());
        assertEquals(5, after.consumedBytes());

        session.setNow(20 * Time.SECOND);
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "ongoing").windowBytes().orElseThrow());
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
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "cover").consumedBytes());
    }

    @Test void handshakeProofIsDeduplicatedAndDoesNotSpendCoverCredit() {
        var session = new Session(CoreConfig.builder().build(), 0);
        var policy = new Policy() {
            @Override public void onEvent(Event event, Effects effects) {
                if (event.kind() == START) assertEquals(20, event.meters().wireOut());
            }
        };
        install(session, policy, true);
        var unit = new HandshakeCost.Unit(4, 12, 8, null, 0);
        var receipt = new HandshakeCost(List.of(unit, unit));
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        session.attachBootstrap(info, info, session.admitHandshake(-1, receipt), 4);
        session.transferHandshake(0, session.admitHandshake(0, receipt), 4);

        var join = new Batch();
        join.wrap(io.zmux.carrier.OutboundBatch.of(ByteBuffer.wrap(new byte[10])));
        join.handshakePadding(new HandshakePlans.Padding(4, 6,
                session.reserveJoinPadding(session.pipes().get(0).wireObservation(), null, 6)));
        session.submitHandshake(join, 0, null, 2, false, US);
        join.handshakeProgress(6, false);
        join.handshakeProgress(6, false);
        join.handshakeProgress(10, true);
        join.handshakeProgress(10, true);
        assertEquals(32, session.pipes().get(0).shape().pipeMeters().wireOut());
        assertEquals(14, io.zmux.TestBudgets.account(session.shapingStats(), "handshake").consumedBytes());
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "cover").consumedBytes());
    }

    @Test void aFailedHandshakeTransferLeavesNoPipeReadings() {
        var budget = io.zmux.TestBudgets.handshake(50);
        var definitions = new java.util.LinkedHashMap<>(budget.accounts());
        definitions.put("pipe", Account.balance(Account.Scope.PIPE, 100, 100, 0, 0));
        var configured = new ShapingBudget(budget.maxAddedDelay(), budget.injection(), definitions, budget.charges(), budget.defaults());
        var session = new Session(CoreConfig.builder().shapingBudget(configured).build(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        var paid = new HandshakeCost.Unit(0, 10, 30, null, 0);
        var tooMuch = new HandshakeCost.Unit(0, 10, 21, null, 0);

        assertNull(session.admitHandshake(-1, new HandshakeCost(List.of(paid, tooMuch))));
        var stats = session.shapingStats().accounts();
        assertEquals(0, stats.get("pipe").creditedBytes());
        assertEquals(0, stats.get("pipe").voidBytes());
        assertEquals(50, stats.get("handshake").left().orElseThrow());

        var receipts = session.admitHandshake(-1, new HandshakeCost(List.of(paid)));
        assertNotNull(receipts);
        session.attachBootstrap(info, info, receipts, 0);
        stats = session.shapingStats().accounts();
        assertEquals(100, stats.get("pipe").creditedBytes());
        assertEquals(30, stats.get("handshake").consumedBytes());
    }

    /** A shaper reads accounts while the call that delivered the readings runs, and not after it. */
    @Test void accountReadingsHoldOnlyDuringTheCallThatDeliveredThem() {
        Session session = established();
        var policy = new Policy() {
            AccountRef cover;
            Event start;
            long left = -2;
            @Override public void install(ShapingNames names) { cover = names.account("cover"); }
            @Override public void onEvent(Event event, Effects effects) {
                if (event.kind() != START) return;
                start = event;
                left = event.meters().left(cover);
            }
        };
        install(session, policy, true);
        assertEquals(500, policy.left);
        assertThrows(IllegalStateException.class, () -> policy.start.meters().left(policy.cover));
    }

    /** A Join message's padding is reserved whole as it is laid out, and the bytes it pays never count as baseline. */
    @Test void joinPaddingIsReservedAtLayoutAndStaysOutOfTheBaseline() {
        var session = new Session(CoreConfig.builder().shapingBudget(io.zmux.TestBudgets.handshake(10)).build(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        session.attachBootstrap(info, info);
        var output = session.pipes().get(0).wireObservation();
        assertEquals(10, session.handshakeRoom(output, null));
        long payment = session.reserveJoinPadding(output, null, 10);
        // What a layout can no longer pay is never laid out: a reservation beyond the room is a broken invariant.
        assertThrows(IllegalStateException.class, () -> session.reserveJoinPadding(output, null, 1));
        var dropped = new HandshakePlans.Padding(0, 4, payment);
        assertThrows(IllegalArgumentException.class, () -> new HandshakePlans.Padding(0, 4, Accounts.NONE));

        var join = new Batch();
        join.wrap(io.zmux.carrier.OutboundBatch.of(ByteBuffer.wrap(new byte[30])));
        join.handshakePadding(new HandshakePlans.Padding(20, 10, payment));
        session.submitHandshake(join, 0, null, 2, false, US);
        session.dropHandshake(dropped); // A submitted message keeps its reservation.
        join.handshakeProgress(30, true);
        var stats = session.shapingStats();
        assertEquals(10, io.zmux.TestBudgets.account(stats, "handshake").consumedBytes());
        assertEquals(0, io.zmux.TestBudgets.account(stats, "handshake").reservedBytes());
        assertEquals(22, io.zmux.TestBudgets.account(stats, "ongoing").baselineBytes().orElseThrow());
    }

    /** A Join message that is laid out and never submitted gives its padding back. */
    @Test void aDroppedJoinMessageReturnsItsPadding() {
        var session = new Session(CoreConfig.builder().shapingBudget(io.zmux.TestBudgets.handshake(10)).build(), 0);
        var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
        session.attachBootstrap(info, info);
        var output = session.pipes().get(0).wireObservation();
        var padding = new HandshakePlans.Padding(0, 6, session.reserveJoinPadding(output, null, 6));
        assertEquals(4, session.handshakeRoom(output, null));
        session.dropHandshake(padding);
        session.dropHandshake(padding);
        assertEquals(10, session.handshakeRoom(output, null));
        assertEquals(0, io.zmux.TestBudgets.account(session.shapingStats(), "handshake").consumedBytes());
    }

    @Test void admissionUsesTheSamePriorityForEveryLayout() {
        var length = new CoverIntent(1, 0, STANDALONE, 8, false, 0, 0, null);
        assertEquals(DISABLED, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, null, true, true).reason());
        assertEquals(RATE_LIMIT, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, null, false, true).reason());
        assertEquals(CLIPPED_ROOM, CoverAdmission.decide(length, 0, 1, n -> n, 0, 0, 0, 0, null, false, false).reason());
        assertEquals(INSUFFICIENT_CREDIT,
                CoverAdmission.decide(length, 8, 1, n -> n, 0, 0, 0, 0, want -> INSUFFICIENT_CREDIT, false, false).reason());
        assertEquals(OVERHEAD_LIMIT, CoverAdmission.decide(length, 8, 1, n -> n, 0, 0, 0, 0, want -> null, false, false).reason());
    }
}
