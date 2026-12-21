package io.zmux;

import io.zmux.testutil.Watchdog;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.helper.PacketStream;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Datagrams.SendSnapshot;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.zmux.hosttest.HostContract.*;

/**
 * Datagram host contract cases that need a whole {@link ZmuxSession} (its event loop, a scripted carrier or an
 * in-memory pair) and so the package-private session internals; the core-level cases are in
 * {@code io.zmux.internal.core.DatagramHostContractTest}.
 */
public final class DatagramHostSessions {
    private static final Duration WATCHDOG = Watchdog.DURATION;
    private static final long PROBE = Duration.ofSeconds(1).toNanos();
    // Beyond the bootstrap PTO and write stall bound with no reported sender queue.
    private static final long STALLED = Duration.ofSeconds(6).toNanos();

    private DatagramHostSessions() {}

    /** A deadline expires at equality although no path is active, and a queued datagram is dropped, not dispatched. */
    public static void expiresWithoutActivePath(Map<String, Object> vector) throws Exception {
        var setup = object(vector.get("setup"));
        var paths = list(setup.get("paths"));
        require("same_family".equals(setup.get("peer")) && paths.size() == 1, "fixture needs one same-family path");
        var path = object(paths.getFirst());
        require(Boolean.FALSE.equals(path.get("active")) && Boolean.FALSE.equals(path.get("writable")),
                "fixture needs an inactive, unwritable path");

        var clock = ManualClock.host();
        var liveness = Liveness.builder().noKeepAlivePeriod().noStandbyProbe().noDeadTimeout()
                .probeInterval(Duration.ofSeconds(1)).probeJitter(0).build();
        try (var loops = EventLoops.create(1)) {
            var cfg = SessionTestSupport.configBuilder(loops, 2).enableDatagrams(true)
                    .datagram(DatagramConfig.builder().noQueueDelay().build())
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .timeouts(Timeouts.builder().noMaxIdleTimeout().build())
                    .scheduling(Scheduling.builder().liveness(liveness).build()).build();
            var peer = cfg.toCore(CoreConfig.Role.RESPONDER, CoreConfig.Role.RESPONDER).local().toBytes();
            var carrier = new ScriptedCarrier(peer);
            try (var session = Zmux.start(PipeIo.of(carrier, carrier), Role.CLIENT, cfg)) {
                require(session.info().multipath() && session.info().peerIsZmux(),
                        "fixture did not establish with one multipath carrier");
                var pipe = session.pipes().getFirst();
                try {
                    long initial = pipe.stats().orElseThrow().bytesSent();
                    if (initial > 0) carrier.acknowledge(initial, clock.now() / 1000);
                    SessionTestSupport.afterRound(session, WATCHDOG);
                    carrier.arm();
                    clock.advance(PROBE);
                    carrier.awaitBlockedWrite();
                    // The write returns inside SessionRuntime.drive (writeOut); the same drive arms the stall deadline
                    // afterwards (refreshDeadlines, schedule). A host clock holds a deadline armed at or before its
                    // reading until the next advance, so the round must end before the clock passes the deadline.
                    SessionTestSupport.afterRound(session, WATCHDOG);
                    clock.advance(STALLED);
                    SessionTestSupport.afterRound(session, WATCHDOG);
                    var stalled = pipe.stats().orElseThrow();
                    require(stalled.outbound() == PipeState.Outbound.SUSPECT && !stalled.writable(),
                            "fixture's sole carrier is still active or writable");
                    replay(session, pipe, clock, carrier, path, vector);
                } finally {
                    carrier.releaseWrite();
                }
            }
        }
    }

    private static void replay(ZmuxSession session, ZmuxPipe pipe, ManualClock clock, ScriptedCarrier carrier,
                               Map<String, Object> path, Map<String, Object> vector) throws Exception {
        long start = clock.now();
        var initial = session.stats();
        for (var value : list(vector.get("steps"))) {
            var step = object(value);
            switch (string(step.get("op"))) {
                case "call" -> {
                    require("session".equals(step.get("target")) && "send_datagram_with".equals(step.get("action")),
                            "unknown expiry call");
                    var args = object(step.get("args"));
                    var ttl = new DatagramSendOptions.Deadline.After(ManualClock.micros(args.get("ttl_us")));
                    var data = ByteBuffer.wrap(HexFormat.of().parseHex(string(args.get("hex"))));
                    session.datagrams().trySendDatagram(data, DatagramSendOptions.builder().deadline(ttl).build());
                }
                case "advance" -> clock.advance(Math.addExact(start, ManualClock.nanosFromMicros(step.get("at_us"))));
                case "barrier" -> {
                    require("quiesce".equals(step.get("action")), "unknown expiry barrier");
                    SessionTestSupport.afterRound(session, WATCHDOG);
                }
                case "carrier" -> {
                    require(path.get("id").equals(step.get("target"))
                            && "restore_active_and_writable".equals(step.get("action")), "unknown expiry carrier action");
                    long position = pipe.stats().orElseThrow().bytesSent();
                    carrier.releaseWrite();
                    carrier.acknowledge(position, clock.now() / 1000);
                    awaitRecovery(session);
                }
                case "expect" -> {
                    require("session".equals(step.get("target")), "unknown expiry observation");
                    var stats = session.stats();
                    var send = (SendSnapshot) session.run(op -> session.core.datagrams().sendSnapshot());
                    compare(object(step.get("values")), Map.of(
                            "queued", (long) send.queued(),
                            "deadline_dropped", stats.datagramSendDrops().deadline() - initial.datagramSendDrops().deadline(),
                            "originals_dispatched", stats.datagramsSent() - initial.datagramsSent(),
                            "next_sequence", Long.toUnsignedString(send.nextSequence())));
                }
                default -> throw new IllegalArgumentException("unknown expiry step");
            }
        }
    }

    private static void awaitRecovery(ZmuxSession session) throws Exception {
        for (;;) {
            var event = session.nextEvent(WATCHDOG);
            if (event instanceof SessionEvent.PipeRecovered recovered && recovered.pipe().equals(PipeId.BOOTSTRAP)) return;
        }
    }

    /** A strict-native packet on a record-only PACKET session is dropped as {@code no_native_path}, never sent as record or capsule. */
    public static void strictNativeNeverUsesRecordFallback(Map<String, Object> vector) throws Exception {
        var setup = object(vector.get("setup"));
        var paths = list(setup.get("paths"));
        require("same_family".equals(setup.get("peer")) && Boolean.TRUE.equals(setup.get("packet_mode"))
                && paths.size() == 1, "fixture requires one PACKET path");
        var path = object(paths.getFirst());
        require(Boolean.TRUE.equals(path.get("records")) && Boolean.FALSE.equals(path.get("native")),
                "fixture requires a record-only path");
        try (var pair = Pair.memory(ZmuxConfig.builder().enableDatagrams(true).datagram(DatagramConfig.builder().noQueueDelay().build()).build());
             var packets = PacketStream.wrap(pair.client().openBi(Preamble.EMPTY))) {
            DatagramDroppedException.Reason dropped = null;
            for (Object item : list(vector.get("steps"))) {
                var step = object(item);
                switch (string(step.get("op"))) {
                    case "call" -> {
                        var args = object(step.get("args"));
                        require("packet_stream".equals(step.get("target")) && "write_packet_with".equals(step.get("action"))
                                && "require_native".equals(args.get("mode")), "unsupported strict-native call");
                        var options = DatagramSendOptions.builder().carriage(DatagramSendOptions.Carriage.REQUIRE_NATIVE).build();
                        try {
                            packets.sendPacket(0, ByteBuffer.wrap(HexFormat.of().parseHex(string(args.get("hex")))), options);
                        } catch (DatagramDroppedException drop) {
                            dropped = drop.reason();
                        }
                    }
                    case "barrier" -> require("quiesce".equals(step.get("action")), "unknown barrier");
                    case "expect" -> {
                        var stats = pair.client().stats();
                        Map<String, Object> values;
                        if ("session".equals(step.get("target"))) {
                            long nativeDrops = (Long) pair.client().run(op -> pair.client().core.stats().datagramSendDrops(io.zmux.internal.core.CoreException.DatagramDrop.NO_NATIVE_PATH));
                            values = Map.of("no_native_path_dropped", nativeDrops, "originals_dispatched", stats.datagramsSent());
                        } else {
                            require(path.get("id").equals(step.get("target")), "unknown observation target");
                            values = Map.of("datagram_record_writes", Collections.nCopies((int) stats.datagramsSent(), "datagram"),
                                    "capsule_writes", Collections.nCopies((int) packets.stats().sentAsCapsules(), "capsule"));
                        }
                        compare(object(step.get("values")), values);
                    }
                    default -> throw new IllegalArgumentException("unknown strict-native step");
                }
            }
            require(dropped == DatagramDroppedException.Reason.NO_NATIVE_PATH, "the packet was not refused as no_native_path: " + dropped);
        }
    }

    private static final class ScriptedCarrier implements PipeReader, PipeWriter {
        private final byte[] peerParams;
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CompletableFuture<Void> held = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private volatile Sink input;

        ScriptedCarrier(byte[] peerParams) { this.peerParams = peerParams; }

        @Override public void start(Sink sink) {
            input = sink;
            var frame = ByteBuffer.allocate(peerParams.length + 16);
            FrameEncoder.transportParameters(frame, peerParams);
            deliver(frame);
        }

        private void deliver(ByteBuffer frame) {
            int size = frame.position();
            var record = ByteBuffer.allocate(VarInt.length(size) + size);
            VarInt.put(record, size);
            record.put(frame.flip());
            input.onChunk(Chunk.of(record.flip()), () -> {});
        }

        void acknowledge(long position, long atMicros) {
            var frame = ByteBuffer.allocate(48);
            FrameEncoder.pipeAckHeader(frame, atMicros, 1);
            FrameEncoder.ackEntry(frame, 0, 0, position, 0);
            deliver(frame);
        }

        void arm() { armed.set(true); }

        void awaitBlockedWrite() throws Exception { held.get(WATCHDOG.toNanos(), TimeUnit.NANOSECONDS); }

        void releaseWrite() { release.complete(null); }

        @Override public void write(OutboundBatch data, Completion completion) {
            if (armed.compareAndSet(true, false)) {
                release.thenRun(completion::completed);
                held.complete(null);
            } else completion.completed();
        }

        @Override public void close() {}
    }
}
