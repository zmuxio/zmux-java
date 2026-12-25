package io.zmux.internal.core;

import static io.zmux.internal.core.TraceFrames.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.PipeGoneException;
import io.zmux.FirstRttAdmissionContract;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
public final class FirstRttContractTest {
    private static final CarrierInfo IO = new CarrierInfo(Framing.BYTES, false, false, false, true);

    /** A plain QMux peer has no PIPE_ACK, so no protocol RTT sample ever commits: the wait fails at once, not-in-use. */
    @Test void aSessionWithoutPipeAckFailsTheWaitWithNotNegotiated() throws Exception {
        var config = CoreConfig.builder().keepAlive(CoreConfig.OFF).probeInterval(CoreConfig.OFF).stagedUni(false);
        var peer = config.local().copy();
        peer.present &= ~(TransportParams.PIPE_ACK | TransportParams.MULTIPATH | TransportParams.ACK_TIME);
        var session = new Session(config.build(), 0);
        session.attachBootstrap(IO, IO);
        var early = session.pipes().get(0).receipt.firstRtt().waitFor(Runnable::run, cause -> cause);
        assertFalse(early.isDone(), "until the peer's parameters say, the wait may still get a sample");
        session.processPeerParams(peer);
        assertFalse(session.features().acked());
        assertEquals(CoreException.Reason.PIPE_ACK_NOT_NEGOTIATED,
                assertInstanceOf(CoreException.class, early.exceptionNow()).reason());
        var late = session.pipes().get(0).receipt.firstRtt().waitFor(Runnable::run, cause -> cause);
        assertEquals(CoreException.Reason.PIPE_ACK_NOT_NEGOTIATED,
                assertInstanceOf(CoreException.class, late.exceptionNow()).reason());
    }

    @Test void zeroPingIsReportedOnASinglePipe() throws Exception {
        var clientConfig = CoreConfig.builder().keepAlive(CoreConfig.OFF).probeInterval(CoreConfig.OFF);
        var serverConfig = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).transportRole(CoreConfig.Role.RESPONDER)
                .keepAlive(CoreConfig.OFF).probeInterval(CoreConfig.OFF);
        int ack = TransportParams.PIPE_ACK | TransportParams.ACK_TIME | TransportParams.LANES;
        clientConfig.local().present &= ~ack;
        serverConfig.local().present &= ~ack;
        var client = new Session(clientConfig.build(), 0);
        var server = new Session(serverConfig.build(), 0);
        var carrier = new CarrierInfo(Framing.BYTES, false, true, false, true);
        client.attachBootstrap(carrier, carrier);
        server.attachBootstrap(carrier, carrier);
        HeldControlTest.pump(client, server);
        assertNull(client.pipeStats(0, 0, 0).latestRtt());

        long ticket = client.ping(null);
        HeldControlTest.pump(client, server);
        assertEquals(0, client.pingResult(ticket));
        var stats = client.pipeStats(0, java.time.Duration.ofMillis(1).toNanos(), java.time.Duration.ofMillis(1).toNanos());
        assertEquals(io.zmux.PipeStats.RttSource.PING, stats.rttSource());
        assertEquals(java.time.Duration.ZERO, stats.latestRtt());
        assertEquals(java.time.Duration.ZERO, stats.smoothedRtt());
        assertEquals(java.time.Duration.ofMillis(1), stats.sinceLastRtt());
    }

    @Test void aMultipathProbeCanMeasureZeroRtt() throws Exception {
        var fixture = new Case(Map.of("direction", "send"));
        fixture.carrier("write_ack_eliciting_record", Map.of("kind", "pipe_ping"));
        fixture.carrier("ack_record", Map.of("ack_delay_us", 0L));
        var stats = fixture.s.pipeStats(fixture.attachment.id, java.time.Duration.ofMillis(1).toNanos(), java.time.Duration.ofMillis(1).toNanos());
        assertEquals(io.zmux.PipeStats.RttSource.ACK, stats.rttSource());
        assertEquals(java.time.Duration.ZERO, stats.smoothedRtt());
        assertEquals(java.time.Duration.ZERO, stats.minRtt());
        assertEquals(java.time.Duration.ZERO, stats.latestRtt());
        assertEquals(java.time.Duration.ofMillis(1), stats.sinceLastRtt());
    }

    public static void execute(Map<String, Object> row) throws Exception {
        var steps = list(row.get("steps")).stream().map(TraceFrames::map).toList();
        String first = (String) steps.getFirst().get("action");
        switch (first) {
            case "secure_establish_and_start", "admit_via_handle_pipe", "admit_via_serve_conn" -> FirstRttAdmissionContract.run(steps);
            default -> new Case(map(row.get("setup"))).run(steps);
        }
    }

    private record Wait(CompletableFuture<Void> stage, long deadline) {}

    private static final class Case {
        private final Session s;
        private final Pipe p0, attachment;
        private final ArrayDeque<Runnable> publish = new ArrayDeque<>();
        private final Map<String, Wait> waits = new HashMap<>();
        private long now, position;

        Case(Map<String, Object> setup) throws Exception {
            var config = CoreConfig.builder().psk(new byte[32]).declaredEndToEnd(true).keepAlive(CoreConfig.OFF)
                    .probeInterval(CoreConfig.OFF).stagedUni(false);
            var tp = config.local();
            tp.present |= TransportParams.MULTIPATH | TransportParams.SESSION_CRYPTO;
            tp.present &= ~TransportParams.ACK_TIME;
            tp.secretFlags = TransportParams.SECRET_PSK;
            tp.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
            tp.maxIdleTimeoutMillis = 0;
            s = new Session(config.build(), 0);
            s.attachBootstrap(IO, IO);
            s.processPeerParams(tp.copy());
            p0 = s.pipes().get(0);
            Poke.set(p0.in().first().rx, "expectTp", false);
            Poke.set(p0.in().first().rx, "recs", 1L);
            String direction = (String) setup.get("direction");
            switch (direction) {
                case "send" -> attachment = PipeTargetTest.appendOut(s, true,
                        "pending".equals(setup.get("join")) ? Attach.OUT_JOINING : Attach.OUT_ACTIVE, Attach.IN_NONE);
                case "receive" -> {
                    attachment = new Pipe(2, new Pipe.InDir(new Pipe.InLane(0, false, false)), null,
                            new Attach(true, 1, 0, 0, 0, -1, Double.NaN, Attach.OUT_NONE, Attach.IN_OPEN, false, 0), null);
                    s.pipes().add(attachment);
                }
                default -> attachment = p0;
            }
            // No ACK is delivered for the bootstrap record.
            var boot = new Batch();
            if (s.pollTransmit(0, 0, boot, 65536, 0)) s.writeDone(boot, null, 0);
            boot.release();
        }

        void run(List<Map<String, Object>> steps) throws Exception {
            for (var step : steps) {
                String target = (String) step.get("target");
                String action = (String) step.get("action");
                var args = step.get("args") == null ? Map.<String, Object>of() : map(step.get("args"));
                switch ((String) step.get("op")) {
                    case "advance" -> {
                        now = getU(step, "at_us") * Time.MICROSECOND;
                        s.setNow(now);
                        for (var wait : waits.values()) if (wait.deadline <= now) wait.stage.completeExceptionally(new TimeoutException());
                    }
                    case "call" -> call(target, action, args);
                    case "carrier" -> carrier(action, args);
                    case "barrier" -> {
                        s.settle();
                        for (Runnable work; (work = publish.pollFirst()) != null;) work.run();
                    }
                    case "expect" -> check(waits.get(target).stage, map(step.get("values")));
                    default -> fail(step.toString());
                }
            }
        }

        private void call(String target, String action, Map<String, Object> args) {
            switch (action) {
                case "wait_first_rtt" -> waits.put((String) args.get("bind"),
                        new Wait(attachment.receipt.firstRtt().waitFor(publish::addLast, cause -> cause),
                                args.containsKey("deadline_us") ? getU(args, "deadline_us") * Time.MICROSECOND : Time.NEVER));
                case "cancel" -> waits.get(target).stage.cancel(false);
                case "close" -> {
                    s.mp().health.startDrain(attachment);
                    // The other end of the fixture's drain has handed and received PIPE_ABANDON.
                    Poke.set(attachment.mp().health, "abandonSent", true);
                    Poke.set(attachment.mp().health, "abandonRecv", true);
                    s.mp().health.checkDrain(attachment);
                }
                default -> fail(action);
            }
        }

        private void carrier(String action, Map<String, Object> args) throws Exception {
            switch (action) {
                case "publish_carrier_rtt" -> attachment.out().snd.rtt().initial(getU(args, "rtt_us") * Time.MICROSECOND);
                case "complete_qx_ping" -> {
                    long ticket = s.ping(Waiter.inert());
                    long rtt = getU(args, "rtt_us") * Time.MICROSECOND;
                    now += rtt;
                    deliver(b -> FrameEncoder.ping(b, true, 0));
                    assertEquals(rtt, s.pingResult(ticket));
                }
                case "deliver_application_record" -> deliver(b -> {
                    FrameEncoder.streamHeader(b, 1, 0, 2, false, true);
                    b.put((byte) 0).put((byte) 7);
                });
                case "write_ack_eliciting_record" -> {
                    if ("pipe_ping".equals(args.get("kind"))) s.mp().health.requestPing(attachment, now);
                    else {
                        StreamSend send = s.sending();
                        io.zmux.internal.core.Stream stream = s.streams().openStream(true);
                        assertEquals(1, send.write(stream, ByteBuffer.wrap(new byte[]{42}), false));
                    }
                    var batch = new Batch();
                    assertTrue(s.pollTransmit(attachment.id, 0, batch, 65536, now));
                    position = attachment.out().lanes.getFirst().tx.pos();
                    s.writeDone(batch, null, now);
                    batch.release();
                }
                case "ack_record" -> deliver(b -> {
                    FrameEncoder.pipeAckHeader(b, 1);
                    FrameEncoder.ackEntry(b, attachment.id, 0, position, getU(args, "ack_delay_us"));
                });
                case "join_refused" -> s.mp().health.declined(attachment);
                case "fence_session_commit" -> s.settle();
                default -> fail(action);
            }
        }

        private void deliver(Consumer<ByteBuffer> frame) {
            ByteBuffer b = ByteBuffer.allocate(64);
            b.position(1);
            frame.accept(b);
            int length = b.position();
            b.put(0, (byte) (length - 1)).flip();
            assertEquals(length, s.receive(p0.id, 0, new ReadBuf(b, null), b, 0, length, now));
            assertNull(s.error());
        }
    }

    private static void check(CompletableFuture<Void> future, Map<String, Object> values) {
        switch ((String) values.get("state")) {
            case "pending" -> assertFalse(future.isDone());
            case "success" -> assertEquals(CompletableFuture.State.SUCCESS, future.state());
            case "error" -> {
                switch ((String) values.get("error")) {
                    case "cancelled" -> assertTrue(future.isCancelled());
                    case "deadline" -> assertInstanceOf(TimeoutException.class, future.exceptionNow());
                    case "pipe_direction" -> assertEquals(CoreException.Reason.PIPE_DIRECTION,
                            assertInstanceOf(CoreException.class, future.exceptionNow()).reason());
                    case "pipe_gone" -> assertInstanceOf(PipeGoneException.class, future.exceptionNow());
                    case "join_refused" -> assertEquals(CoreException.Reason.JOIN_REFUSED,
                            assertInstanceOf(CoreException.class, future.exceptionNow()).reason());
                    default -> fail(values.toString());
                }
            }
            default -> fail(values.toString());
        }
    }
}
