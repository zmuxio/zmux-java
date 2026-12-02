package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportParams;
import io.zmux.testutil.Json;
import io.zmux.testutil.SpecFixtures;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HeldFrameGateTest {
    private static final String DATAGRAM = "ext/datagram/copies_next_tier.ndjson";
    private static final String EPOCH = "multipath/epoch/answer_repeated_same_bytes.ndjson";

    /** Replay the existing first flight with hold advertised on both sides. */
    private static TraceRunner replay(String trace, int through, boolean sendParametersFirst) throws Exception {
        var steps = SpecFixtures.ndjson("traces/" + trace);
        var profiles = Json.object(Files.readString(SpecFixtures.root().resolve("fixtures/profiles.json")));
        var runner = new TraceRunner(steps.getFirst(), profiles);
        runner.config.local().present |= TransportParams.PIPE_HOLD;
        var firstFlight = steps.get(3);
        firstFlight.remove("hex");
        var record = TraceFrames.list(TraceFrames.list(firstFlight.get("records")).getFirst());
        TraceFrames.list(TraceFrames.map(record.getFirst()).get("params")).add(Map.of("id", "zmux_pipe_hold"));
        for (int i = 1; i <= through; i++) {
            if (i != 2 || sendParametersFirst) runner.step(steps.get(i));
        }
        assertTrue(runner.s.features().pipeHold());
        return runner;
    }

    private static List<String> frameTypes(TraceRunner runner, long pipe) {
        return runner.pipes.get(pipe).lane(0).frames.stream().map(f -> (String) f.get("type")).toList();
    }

    private static void hold(TraceRunner runner, long pipe, boolean value) throws CoreException {
        runner.s.setPipe(pipe, Tiers.PipeSettings.builder().hold(value).build());
    }

    @Test void whitelistIntersectsEveryOutboundStateAndNamesTheDestination() {
        Session session = PipeTargetTest.session();
        Pipe pipe = PipeTargetTest.appendOut(session, true, Attach.OUT_ACTIVE, Attach.IN_OPEN);
        pipe.setLocalHold(true);
        var allowed = EnumSet.of(FrameKind.PIPE_PING, FrameKind.PADDING, FrameKind.CONNECTION_CLOSE,
                FrameKind.PIPE_STATUS, FrameKind.PIPE_ABANDON);
        for (int state : new int[] {Attach.OUT_ACTIVE, Attach.OUT_SUSPECT, Attach.OUT_DRAINING, Attach.OUT_JOINING,
                Attach.OUT_FAILED, Attach.OUT_CLOSED}) {
            Poke.set(pipe.mp().health, "out", state);
            boolean live = state == Attach.OUT_ACTIVE || state == Attach.OUT_SUSPECT || state == Attach.OUT_DRAINING;
            for (FrameKind kind : FrameKind.values()) {
                assertEquals(live && allowed.contains(kind), FrameClass.maySend(pipe, kind, pipe.id), kind::name);
            }
            assertFalse(FrameClass.maySend(pipe, FrameKind.PIPE_STATUS, 0));
            assertFalse(FrameClass.maySend(pipe, FrameKind.PIPE_ABANDON, 0));
            Poke.set(pipe.mp().link, "ackPair", true);
            assertEquals(live, FrameClass.maySend(pipe, FrameKind.PIPE_ACK, -1));
            Poke.set(pipe.mp().link, "ackPair", false);
        }
        Poke.set(pipe.mp().health, "out", Attach.OUT_DRAINING);
        Poke.set(pipe.mp().health, "abandonSent", true);
        Poke.set(pipe.mp().health, "abandonRecv", true);
        Poke.set(pipe.mp().link, "ackPair", true);
        for (FrameKind kind : FrameKind.values()) {
            assertEquals(kind == FrameKind.PIPE_ACK || kind == FrameKind.CONNECTION_CLOSE,
                    FrameClass.maySend(pipe, kind, pipe.id), kind::name);
        }
    }

    @Test void heldStandbyNeverTakesTheStreamOrDatagramCopyAndAnswersOnlyItsOwnPing() throws Exception {
        var runner = replay(DATAGRAM, 10, true);
        runner.s.setPipe(2, Tiers.PipeSettings.builder().sendStandby(true).recvStandby(true).hold(true).build());
        Stream stream = runner.s.streams().openStream(true);
        runner.s.sending().write(stream, ByteBuffer.wrap(new byte[] {1, 2}), true);
        runner.s.sendDatagram(null, 0, new byte[] {3});
        runner.flush();
        assertTrue(frameTypes(runner, 0).containsAll(List.of("STREAM", "DATAGRAM")));
        assertTrue(frameTypes(runner, 2).isEmpty());

        Pipe primary = runner.s.pipes.get(0);
        Poke.set(primary.mp().health, "out", Attach.OUT_SUSPECT);
        runner.s.mp().tiers.checkTakeover();
        assertFalse(runner.s.pipes.get(2).mp().tier.takeover());
        assertSame(primary, runner.s.mp().primary());
        runner.s.ctl.forceMaxData();
        runner.peerSend(Map.of("pipe", 0, "records", List.of(List.of(Map.of("type", "MAX_DATA", "max", 8193)))));
        runner.flush();
        assertTrue(frameTypes(runner, 0).containsAll(List.of("MAX_DATA", "PIPE_ACK")));
        assertTrue(frameTypes(runner, 2).isEmpty());
        runner.peerSend(Map.of("pipe", 2, "records", List.of(List.of(Map.of("type", "PIPE_PING")))));
        runner.flush();
        assertEquals(List.of("PIPE_ACK"), frameTypes(runner, 2));
    }

    @Test void datagramOfAnUnacknowledgedOpeningWaitsOnHoldDespiteAnActiveAlternate() throws Exception {
        var runner = replay(DATAGRAM, 10, true);
        Stream stream = runner.s.streams().openStream(true);
        runner.s.sending().write(stream, ByteBuffer.wrap(new byte[] {1}), false);
        runner.flush();
        assertSame(runner.s.pipes.get(0), Session.followPipe(stream));
        hold(runner, 0, true);
        runner.s.sendDatagram(stream, 1, new byte[] {8});
        runner.flush();
        assertFalse(frameTypes(runner, 0).contains("DATAGRAM"));
        assertFalse(frameTypes(runner, 2).contains("DATAGRAM"));
        hold(runner, 0, false);
        runner.flush();
        assertTrue(frameTypes(runner, 0).contains("DATAGRAM"));
        assertFalse(frameTypes(runner, 2).contains("DATAGRAM"));
    }

    @Test void holdDuringAsynchronousLaneOpenReleasesTheReservation() throws Exception {
        var session = HeldFixture.session(true, Time.SECOND);
        Pipe pipe = HeldFixture.addBidi(session, 2);
        var info = pipe.out().lanes.getFirst().st.info();
        Poke.set(pipe.out().lo, "requested", true);
        session.setPipe(pipe.id, Tiers.PipeSettings.builder().hold(true).build());
        assertEquals(-1, session.lanes().opened(pipe.id, info));
        assertFalse(pipe.out().lo.requested());
        assertEquals(1, pipe.out().lanes.size());
        session.setPipe(pipe.id, Tiers.PipeSettings.builder().hold(false).build());
        assertEquals(1, session.lanes().opened(pipe.id, info));
    }

    @Test void heldBoundPipeDefersTheOutstandingEpochAnswerUntilRelease() throws Exception {
        var runner = replay(EPOCH, 10, true);
        hold(runner, 2, true);
        var steps = SpecFixtures.ndjson("traces/" + EPOCH);
        runner.step(steps.get(11));
        runner.flush();
        assertFalse(frameTypes(runner, 2).contains("SESSION_EPOCH"));
        hold(runner, 2, false);
        runner.step(steps.get(12));
    }

    @Test void locallyHeldBootstrapStillLeadsWithItsParameters() throws Exception {
        var runner = replay(DATAGRAM, 3, false);
        assertTrue(frameTypes(runner, 0).isEmpty());
        hold(runner, 0, true);
        runner.flush();
        var frames = frameTypes(runner, 0);
        assertEquals("QX_TRANSPORT_PARAMETERS", frames.getFirst());
        assertTrue(frames.contains("CONNECTION_CLOSE"));
    }
}
