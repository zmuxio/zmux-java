package io.zmux.internal.core;

import static io.zmux.internal.core.TraceFrames.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.PeerReceiveQuality;
import io.zmux.control.QualityReference;
import io.zmux.control.SessionTarget;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(20)
public final class PeerReceiveQualityContractTest {
    private static final long US = Time.MICROSECOND;
    /** The bytes of a record with nothing but its one-entry PIPE_ACK. */
    private static final int ACK_RECORD = 10;
    private static final CarrierInfo IO = new CarrierInfo(Framing.BYTES, false, false, false, true);

    public static void execute(Map<String, Object> test) throws Exception {
        new Case(map(test.get("setup"))).run(test);
    }

    private static Map<String, Object> misplacedSetup() {
        return Map.of("peer_quality", true, "pipe_ack", true, "attachments", List.of(3), "report_carrier", "carrier",
                "idle_timeout_us", 0L, "measured_srtt_us", 100_000);
    }

    private static Map<String, Object> report(long sequence, long delivered) {
        var entry = Map.<String, Object>of("pipe", 3, "interval_us", 250_000, "report_delay_us", 50_000, "delivered", delivered,
                "load", 4);
        return Map.of("type", "PIPE_QUALITY", "batch_sequence", sequence, "entries", List.of(entry));
    }

    /** A PIPE_QUALITY frame the sender must not send in that place is ignored and counted as discarded; the session stays open. */
    @Test void aSecondReportInOneRecordIsIgnoredAndCounted() throws Exception {
        var test = new Case(misplacedSetup());
        test.now = 2 * Time.SECOND;
        test.deliver(test.paths.get("carrier"), out -> {
            var encoder = new Encoder((unused, unused2) -> 0L);
            encoder.frame(out, report(1, 30_000));
            encoder.frame(out, report(2, 40_000));
        });
        assertEquals(1, test.s.statsSnapshot().qualityEntriesAboveDeliveryBound());
        var delivery = PeerQuality.incoming(test.paths.get("pipe-3")).report();
        assertEquals(1, delivery.sequence());
        assertEquals(30_000, delivery.delivered());
    }

    @Test void aReportInTheFirstRecordOfALaneIsIgnoredAndCounted() throws Exception {
        var test = new Case(misplacedSetup());
        test.now = 2 * Time.SECOND;
        var carrier = test.paths.get("carrier");
        Poke.set(carrier.in().first().rx, "recs", 0L);
        test.deliver(carrier, out -> new Encoder((unused, unused2) -> 0L).frame(out, report(1, 30_000)));
        assertEquals(1, test.s.statsSnapshot().qualityEntriesAboveDeliveryBound());
        assertNull(PeerQuality.incoming(test.paths.get("pipe-3")).report());
    }

    @Test void aReportFollowingTheLaneHeaderIsDiscarded() throws Exception {
        var test = new Case(misplacedSetup());
        var pipe = test.reportPath;
        pipe.in().add(new Pipe.InLane(1, false, true));
        ByteBuffer record = ByteBuffer.allocate(128);
        FrameEncoder.pipeLane(record, new byte[16], pipe.id, 1);
        new Encoder((unused, unused2) -> 0L).frame(record, report(1, 30_000));
        record.flip();
        test.s.receiveMessage(pipe.id, 1, new ReadBuf(record, null), record, 0, record.limit(), test.now);
        assertNull(test.s.error());
        assertEquals(1, test.s.statsSnapshot().qualityEntriesAboveDeliveryBound());
        assertNull(PeerQuality.incoming(test.paths.get("pipe-3")).report());
    }

    @Test void aPendingMultipathReportDoesNotArmAnIdleAck() throws Exception {
        var test = new Case(Map.of("multipath", true));
        test.deliver(test.reportPath, FrameEncoder::pipePing);
        test.drain("a");
        int initialAcks = test.acks.getOrDefault("a", 0);
        assertTrue(initialAcks > 0);

        test.now = 200_000 * US;
        test.carrier("a", "receive_ack_only_with_delivery", Map.of("attachment", 3));
        test.now = 2 * Time.SECOND;
        test.s.handleTimeout(test.now);
        test.drain("a");
        assertEquals(initialAcks, test.acks.getOrDefault("a", 0));
        assertTrue(test.batches.isEmpty());

        test.deliver(test.reportPath, FrameEncoder::pipePing);
        test.drain("a");
        assertTrue(test.reportWithAck);
        assertEquals(1, test.batches.get("a"));
        var snapshot = test.frames.get("a").stream().filter(f -> "PIPE_ACK".equals(f.get("type"))).findFirst().orElseThrow();
        var entry = map(list(snapshot.get("entries")).getFirst());
        assertEquals(test.reportPath.in().first().rx.pos(), getU(entry, "position"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aSendDirectionAckObservationUsesAnExistingRecord(boolean withAck) throws Exception {
        var test = new Case(Map.of());
        var stream = test.s.streams().openStream(true);
        assertEquals(1, test.s.sending().write(stream, ByteBuffer.wrap(new byte[]{19}), false));
        test.drain("carrier");
        var from = test.reportPath;
        long position = from.out().lanes.getFirst().tx.pos();
        test.now = 50_000 * US;
        // The acknowledgement closes the delivery window that opened with the pipe's first advance, 50 ms before.
        ((AckEngine) Poke.get(test.s, "ack")).openDelivery(from, 0, 0, 0, false, true, false);
        test.deliver(from, out -> {
            FrameEncoder.pipeAckHeader(out, 1);
            FrameEncoder.ackEntry(out, 0, 0, position, 0);
        });
        var plan = test.quality.plan(test.now, FrameEncoder.MAX_QUALITY_SIZE);
        assertNotNull(plan);
        test.drain("carrier");
        assertEquals(0, test.batches.getOrDefault("carrier", 0));

        if (withAck) {
            test.deliver(from, out -> {
                FrameEncoder.streamHeader(out, 1, 0, 2, false, true);
                out.put((byte) 0).put((byte) 17);
            });
        } else {
            assertEquals(1, test.s.sending().write(stream, ByteBuffer.wrap(new byte[]{23}), false));
        }
        test.drain("carrier");
        assertEquals(withAck, test.reportWithAck);
        assertEquals(1, test.batches.get("carrier"));
        if (!withAck) assertTrue(test.frames.get("carrier").stream().anyMatch(f -> "STREAM".equals(f.get("type"))));
        var report = test.frames.get("carrier").stream().filter(f -> "PIPE_QUALITY".equals(f.get("type"))).findFirst().orElseThrow();
        var evidence = map(list(report.get("entries")).getFirst());
        assertEquals(position, num(evidence.get("delivered")));
        assertEquals(50_000, num(evidence.get("interval_us")));
    }

    @Test void aReportIsAcceptedWithAnAckAfterItOrWithNoAck() throws Exception {
        var test = new Case(Map.of("attachments", List.of(3), "measured_srtt_us", 100_000));
        var entries = List.of(Map.of("pipe", 3, "interval_us", 250_000, "report_delay_us", 50_000,
                "delivered", 30_000, "load", 4));
        test.now = Time.SECOND;
        test.deliverReport("carrier", Map.of("batch_sequence", 1, "entries", entries, "ack_placement", "after"));
        test.now = 2 * Time.SECOND;
        test.deliverReport("carrier", Map.of("batch_sequence", 2, "entries", entries, "ack_placement", "absent"));
        var reported = test.path(3);
        assertEquals(60_000, PeerQuality.incoming(reported).accepted());
        assertEquals(2, PeerQuality.incoming(reported).sequence());
        assertEquals(1, test.reportPath.out().snd.cum());
        assertEquals(PeerReceiveQuality.Load.BACKLOGGED, test.view(reported).load().orElseThrow().evidence());
        test.drain("carrier");
        assertTrue(test.acks.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aReportAddsOverheadOnlyToAPlannedRecord(boolean shaped) throws Exception {
        var test = new Case(Map.of());
        var pipe = test.reportPath;
        test.now = 250_000 * US;
        test.s.setNow(test.now);
        test.seed(pipe, 0, test.now);
        var report = test.quality.plan(test.now, FrameEncoder.MAX_QUALITY_SIZE);
        assertNotNull(report);
        var budget = io.zmux.TestBudgets.window(10, 0, 100, Duration.ZERO);
        test.s.setShaper(shaped ? ignored -> new io.zmux.shaping.Shaper() {
            @Override public java.util.Set<io.zmux.shaping.Capability> capabilities() {
                return java.util.Set.of(io.zmux.shaping.Capability.PLAN);
            }

            @Override public void onEvent(io.zmux.shaping.Event event, io.zmux.shaping.Effects effects) {}
        } : null, budget);
        var batch = new Batch();
        batch.reset(0, 0);
        var writer = new RecordWriter();
        writer.init(batch, Framing.BYTES, 8192, 8192, pipe);
        writer.shape(pipe.shape());
        writer.peerQuality(test.quality, test.now, false);
        assertTrue(writer.stream(0, 0, ByteBuffer.wrap(new byte[]{1}), Pin.NONE, false, true));
        writer.end();
        assertEquals(shaped ? report.size() + 1 : 0, writer.added());
        assertNull(test.quality.plan(test.now + Time.SECOND, FrameEncoder.MAX_QUALITY_SIZE));
        batch.release();
    }

    /** Bulk data that fills its records leaves room for the report that is due, unless a shaper plans the records. */
    @Test void aFullRecordLeavesRoomForAReport() throws Exception {
        var budget = io.zmux.TestBudgets.window(10, 0, 0, Duration.ZERO);
        fullRecord(s -> {}, true);
        fullRecord(s -> s.setShaper(ignored -> null, budget), true);
        fullRecord(s -> s.setShaper(ignored -> planning(), budget), false);
        fullRecord(s -> {
            s.setShaper(ignored -> planning(), budget);
            s.disableShaping();
        }, true);
    }

    private static io.zmux.shaping.Shaper planning() {
        return new io.zmux.shaping.Shaper() {
            @Override public java.util.Set<io.zmux.shaping.Capability> capabilities() {
                return java.util.Set.of(io.zmux.shaping.Capability.PLAN);
            }
            @Override public void onEvent(io.zmux.shaping.Event event, io.zmux.shaping.Effects effects) {}
        };
    }

    private static void fullRecord(java.util.function.Consumer<Session> shape, boolean reports) throws Exception {
        var test = new Case(Map.of());
        test.now = 250_000 * US;
        test.s.setNow(test.now);
        shape.accept(test.s);
        test.seed(test.reportPath, 0, test.now);
        var stream = test.s.streams().openStream(true);
        test.s.sending().write(stream, ByteBuffer.allocate(200_000), false);
        var batch = new Batch();
        assertTrue(test.s.pollTransmit(0, 0, batch, 65536, test.now));
        assertTrue(batch.bytes() > 65_000, "the record is not full: " + batch.bytes());
        assertEquals(reports, test.quality.plan(test.now, FrameEncoder.MAX_QUALITY_SIZE) == null, "the report was sent");
        test.s.writeDone(batch, null, test.now);
        batch.release();
    }

    /** The unplanned record of a shaped pipe pays for its report; without a shaper no account holds a report back. */
    @Test void onlyAShaperHoldsAReportToTheBudget() throws Exception {
        var test = new Case(Map.of());
        var pipe = test.reportPath;
        test.now = 250_000 * US;
        test.s.setNow(test.now);
        test.seed(pipe, 0, test.now);
        var budget = io.zmux.TestBudgets.window(10, 0, 0, Duration.ZERO);
        for (boolean shaped : new boolean[] {true, false}) {
            if (shaped) test.s.setShaper(ignored -> planning(), budget);
            else test.s.setShaper(ignored -> null, budget);
            var batch = new Batch();
            batch.reset(0, 0);
            var writer = new RecordWriter();
            writer.init(batch, Framing.BYTES, 8192, 8192, pipe);
            writer.shape(test.s.pipes().shaping().of(pipe));
            writer.peerQuality(test.quality, test.now, false);
            assertTrue(writer.stream(0, 0, ByteBuffer.wrap(new byte[]{1}), Pin.NONE, false, true));
            writer.end();
            assertEquals(0, writer.added());
            assertEquals(!shaped, test.quality.plan(test.now, FrameEncoder.MAX_QUALITY_SIZE) == null);
            batch.release();
        }
    }

    private static long pipeId(String target) { return Long.parseLong(target.substring("pipe-".length())); }

    private static Map<String, Object> lossReport(long sequence, long pipe, long sent) {
        return Map.of("type", "PIPE_QUALITY", "batch_sequence", sequence, "entries", List.of(), "losses",
                List.of(Map.of("pipe", pipe, "interval_us", 1_000_000, "delay_us", 0, "sent", sent, "lost", 0)));
    }

    /** The loss entries of a carrier have a sequence of their own, whichever pipe names them. */
    @Test void lossEntriesAreOrderedByTheirCarrier() throws Exception {
        var test = new Case(Map.of("attachments", List.of(3, 5), "share_carrier", List.of(List.of(3, 5)), "measured_srtt_us", 100_000));
        test.now = 10 * Time.SECOND;
        Pipe a = test.path(3), b = test.path(5);
        long[][] steps = {{2, 5, 20, 20}, {1, 3, 10, 20}, {2, 3, 11, 20}, {3, 3, 30, 30}}; // sequence, pipe, sent, sent in view
        for (long[] step : steps) {
            test.deliver(test.reportPath, out -> new Encoder((unused, unused2) -> 0L).frame(out, lossReport(step[0], step[1], step[2])));
            for (Pipe pipe : List.of(a, b)) assertEquals(step[3], test.view(pipe).physicalLoss().orElseThrow().sent());
        }
        assertEquals(0, PeerQuality.incoming(a).sequence());
        test.deliver(test.reportPath, out -> new Encoder((unused, unused2) -> 0L).frame(out, report(1, 100)));
        assertEquals(100, PeerQuality.incoming(a).accepted(), "loss entries leave the delivery sequence alone");
        Pipe later = test.path(7);
        test.s.pipes().setCarrierConn(7, a.receiveCarrier());
        assertEquals(30, test.view(later).physicalLoss().orElseThrow().sent(), "a pipe that joins the carrier shares its loss");
    }

    /** Pipes whose carrier has no known identity keep their losses and sequences apart, and leave nothing behind. */
    @Test void aPipeWithoutCarrierIdentityHasItsLossToItself() throws Exception {
        var test = new Case(Map.of("attachments", List.of(3, 5), "unidentified_carriers", List.of(3, 5), "measured_srtt_us", 100_000));
        test.now = 10 * Time.SECOND;
        Pipe a = test.path(3), b = test.path(5);
        long[][] steps = {{5, 3, 50, 50, 0}, {2, 5, 20, 50, 20}, {4, 3, 40, 50, 20}, {4, 5, 41, 50, 41}}; // sequence, pipe, sent, views of 3 and 5
        for (long[] step : steps) {
            test.deliver(test.reportPath, out -> new Encoder((unused, unused2) -> 0L).frame(out, lossReport(step[0], step[1], step[2])));
            assertEquals(step[3], test.view(a).physicalLoss().orElseThrow().sent());
            assertEquals(step[4], test.view(b).physicalLoss().map(PeerReceiveQuality.PhysicalLoss::sent).orElse(0L));
        }
        assertEquals(5, test.view(b).physicalLoss().orElseThrow().carrierScope().value());
        test.s.pipes().remove(test.paths.remove("pipe-5"));
        Pipe later = test.path(9);
        assertTrue(test.view(later).physicalLoss().isEmpty());
        test.deliver(test.reportPath, out -> new Encoder((unused, unused2) -> 0L).frame(out, lossReport(1, 9, 90)));
        assertEquals(90, test.view(later).physicalLoss().orElseThrow().sent(), "a new pipe starts a sequence of its own");
        assertEquals(50, test.view(a).physicalLoss().orElseThrow().sent());
    }

    private record Ref(Pipe pipe, QualityReference reference) {
        boolean valid(Session session) {
            SessionTarget.QualityInput input = reference.replacementInput(1, 1, pipe.member().id());
            return session.validQualityInput(input.member(), input.pipe(), input.direction(), input.generation(),
                    new PathEvidence.Sample(PathEvidence.Field.valueOf(input.field().name()), input.sampleIdentity(),
                            input.sampledAt(), input.validUntil(), null, input.counterGeneration()));
        }
    }

    private static final class Case {
        final Session s;
        final PeerQuality quality;
        final boolean timed, multipath;
        final Map<String, Pipe> paths = new HashMap<>();
        /** The scripted counters by pipe, one object for the pipes of a carrier. */
        final Map<Long, TestCounters> counters = new HashMap<>();
        final Map<Long, List<Long>> shared = new HashMap<>();
        final Map<String, Ref> refs = new HashMap<>();
        final Map<String, Map<String, Object>> outcomes = new HashMap<>();
        final Map<String, Integer> acks = new HashMap<>(), batches = new HashMap<>();
        final Map<String, List<Map<String, Object>>> frames = new HashMap<>();
        final ByteBuffer wire = ByteBuffer.allocate(65_537);
        long now, nextAckPosition;
        final Pipe reportPath;
        long measured;
        int lastRecordBytes;
        boolean baseline, shaping, snapshotIncludesProgress, reportWithAck, reportWithData;
        long baselinePosition;
        int plannedPadding;

        Case(Map<String, Object> setup) throws Exception {
            timed = getB(setup, "ack_timing");
            multipath = getB(setup, "multipath");
            var config = CoreConfig.builder().peerQuality(true).stagedUni(false).keepAlive(CoreConfig.OFF);
            var tp = config.local();
            tp.maxIdleTimeoutMillis = 0;
            tp.maxLanes = 1;
            if (!timed) tp.present &= ~TransportParams.ACK_TIME;
            if (multipath) {
                config.psk(new byte[32]).declaredEndToEnd(true).probeInterval(CoreConfig.OFF);
                tp.present |= TransportParams.MULTIPATH | TransportParams.SESSION_CRYPTO;
                tp.secretFlags = TransportParams.SECRET_PSK;
                tp.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
            }
            if (setup.containsKey("receive_window_bytes")) tp.initialMaxData = getU(setup, "receive_window_bytes");
            s = new Session(config.build(), 0);
            s.attachBootstrap(IO, IO);
            Pipe boot = s.pipes().get(0);
            reportPath = boot;
            paths.put("carrier", boot);
            paths.put("a", boot);
            paths.put("pipe-0", boot);
            s.processPeerParams(tp.copy());
            quality = s.peerQuality();
            for (String field : List.of("attachments", "pending_observations")) {
                if (setup.containsKey(field)) for (Object id : list(setup.get(field))) path(num(id));
            }
            if (setup.containsKey("pending_observation_pipe")) path(getU(setup, "pending_observation_pipe"));
            if (setup.containsKey("share_carrier")) {
                for (Object group : list(setup.get("share_carrier"))) {
                    Object connection = new Object();
                    var ids = list(group).stream().map(TraceFrames::num).toList();
                    for (long id : ids) {
                        s.pipes().setCarrierConn(id, connection);
                        shared.put(id, ids);
                    }
                }
            }
            if (setup.containsKey("unidentified_carriers")) {
                for (Object id : list(setup.get("unidentified_carriers"))) assertSame(path(num(id)), path(num(id)).receiveCarrier());
            }
            if (setup.containsKey("received_zmux_bytes")) {
                for (var entry : map(setup.get("received_zmux_bytes")).entrySet()) {
                    PeerQuality.incoming(path(Long.parseLong(entry.getKey()))).receivedBytes(num(entry.getValue()));
                }
            }
            if (setup.containsKey("outbound")) paths.put("b", path(99));
            measured = getU(setup, "measured_srtt_us") * US;
            if (measured > 0) measure(boot, measured);
            // The fixture starts with an installed, already framed attachment.
            for (Pipe pipe : paths.values()) Poke.set(pipe.in().first().rx, "recs", 1L);
            Poke.set(boot.in().first().rx, "expectTp", false);
            drain("carrier");
            acks.clear();
            batches.clear();
            if (setup.containsKey("outbound")) {
                for (Object id : list(setup.get("pending_observations"))) seed(path(num(id)), 0, 250_000 * US);
            }
            shaping = getB(setup, "shaping");
        }

        Pipe path(long id) {
            if (id == 0) return reportPath;
            return paths.computeIfAbsent("pipe-" + id, key -> {
                var pipe = new Pipe(id, new Pipe.InDir(new Pipe.InLane(0, false, false)), new Pipe.OutDir(IO), null, null);
                Poke.set(pipe.in().first().rx, "recs", 1L);
                s.pipes().add(pipe);
                return pipe;
            });
        }

        void measure(Pipe pipe, long value) {
            var rtt = new RttEstimator();
            rtt.update(value, 0, 0, now, false);
            pipe.out().snd.useRtt(rtt);
        }

        void run(Map<String, Object> row) throws Exception {
            for (Object raw : list(row.get("steps"))) {
                var step = map(raw);
                String target = (String) step.get("target");
                String action = (String) step.get("action");
                var args = step.get("args") == null ? Map.<String, Object>of() : map(step.get("args"));
                switch ((String) step.get("op")) {
                    case "advance" -> {
                        now = getU(step, "at_us") * US;
                        s.setNow(now);
                        if (baseline) {
                            s.handleTimeout(now);
                            drain("a");
                        }
                    }
                    case "barrier" -> s.settle();
                    case "carrier" -> carrier(target, action, args);
                    case "call" -> call(target, action, args);
                    case "expect" -> subset(map(step.get("values")), values(target), target);
                    default -> fail(step.toString());
                }
            }
        }

        void carrier(String target, String action, Map<String, Object> args) throws Exception {
            switch (action) {
                case "deliver_report_record" -> deliverReport(target, args);
                case "deliver_timed_ack" -> timedAck(getU(args, "ack_time_us"));
                case "establish_measured_srtt" -> {
                    measured = getU(args, "srtt_us") * US;
                    measure(reportPath, measured);
                }
                case "schedule_timed_acks" -> {
                    now = getU(args, "first_at_us") * US;
                    long stamp = getU(args, "first_ack_time_us");
                    for (long i = 0; i < getU(args, "count"); i++) {
                        timedAck(stamp);
                        now += getU(args, "receive_step_us") * US;
                        stamp += getU(args, "ack_time_step_us");
                    }
                }
                case "deliver_zmux_bytes" -> deliver(paths.get(target), out ->
                        out.put(new byte[(int) getU(args, "count") - 1]));
                case "retire_and_rejoin" -> {
                    s.pipes().remove(paths.remove(target));
                    path(getU(args, "replacement_pipe"));
                }
                case "establish_complete_snapshot_baseline" -> {
                    deliver(reportPath, FrameEncoder::pipePing);
                    drain("a");
                    acks.clear();
                    batches.clear();
                    baseline = true;
                    baselinePosition = reportPath.in().first().rx.pos();
                }
                case "drain_ordinary_acks" -> drain(target);
                case "receive_ack_only_with_delivery" -> {
                    seed(path(getU(args, "attachment")), now - 100_000 * US, now);
                    deliver(reportPath, Case::ack);
                }
                case "offer_existing_ack_record" -> offer(target, args);
                case "offer_existing_data_record" -> offerData(target, getU(args, "stream_data_bytes"));
                case "publish_counter_sample" -> publishCounters(pipeId(target), args);
                case "observe_ack_delivery" -> observe(path(pipeId(target)), args, now);
                case "queue_quality_entries" -> {
                    for (Object raw : list(args.get("entries"))) {
                        var e = map(raw);
                        long end = now - getU(e, "report_delay_us") * US;
                        var interval = new HashMap<>(e);
                        interval.put("start_us", (end / US) - getU(e, "interval_us"));
                        observe(path(getU(e, "pipe")), interval, end);
                    }
                }
                case "price_existing_ack_record" -> {
                    var plan = quality.plan(now, FrameEncoder.MAX_QUALITY_SIZE);
                    assertNotNull(plan);
                    var buf = ByteBuffer.allocate(plan.size());
                    plan.encode(buf);
                    var frame = decode(buf.flip(), false);
                    outcomes.put((String) args.get("bind"), Map.of("entry", list(frame.get("entries")).getFirst(),
                            "report_pipes", list(frame.get("entries")).stream().map(e -> map(e).get("pipe")).toList()));
                }
                case "exercise_report_placement" -> excluded(args);
                default -> fail(action);
            }
        }

        private void call(String target, String action, Map<String, Object> args) {
            switch (action) {
                case "capture_quality_reference" -> {
                    Pipe pipe = paths.get(target);
                    var view = view(pipe);
                    var ref = "queue_delay".equals(args.get("field")) ? view.queueDelay().orElseThrow().reference()
                            : view.delivery().orElseThrow().reference();
                    refs.put((String) args.get("bind"), new Ref(pipe, ref));
                }
                case "submit_replace_intent" -> {
                    String name = (String) args.get("bind");
                    Ref ref = refs.get((String) list(args.get("observations")).getFirst());
                    if (ref.valid(s)) {
                        refs.put(name, ref);
                        outcomes.put(name, new HashMap<>(Map.of("accepted", true)));
                    } else outcomes.put(name, Map.of("error", "stale_decision"));
                }
                case "check_drain_commit" -> {
                    String name = (String) args.get("intent");
                    if (!refs.get(name).valid(s)) outcomes.get(name).put("drain_error", "stale_decision");
                }
                default -> fail(action);
            }
        }

        private void timedAck(long stamp) {
            deliver(reportPath, out -> {
                FrameEncoder.pipeAckHeader(out, stamp, 1);
                FrameEncoder.ackEntry(out, 0, 0, 0, 0);
            });
        }

        private static void ack(ByteBuffer out) {
            FrameEncoder.pipeAckHeader(out, 1);
            FrameEncoder.ackEntry(out, 0, 0, 0, 0);
        }

        private void deliverReport(String target, Map<String, Object> args) {
            Pipe carrier = paths.get(target);
            if (carrier == null) {
                carrier = path(97);
                paths.put(target, carrier);
                if (measured > 0) measure(carrier, measured);
            }
            String placement = (String) args.getOrDefault("ack_placement", "before");
            var report = new HashMap<>(args);
            report.put("type", "PIPE_QUALITY");
            long position = "absent".equals(placement) ? 0 : ++nextAckPosition;
            Consumer<ByteBuffer> accompanying = out -> {
                if (timed) FrameEncoder.pipeAckHeader(out, getU(args, "ack_time_us"), 1);
                else FrameEncoder.pipeAckHeader(out, 1);
                FrameEncoder.ackEntry(out, 0, 0, position, 0);
            };
            receive(carrier, out -> {
                if ("before".equals(placement)) accompanying.accept(out);
                new Encoder((unused, unused2) -> 0L).frame(out, report);
                if ("after".equals(placement)) accompanying.accept(out);
                if (args.containsKey("stream_data_bytes")) {
                    int bytes = (int) getU(args, "stream_data_bytes");
                    FrameEncoder.streamHeader(out, 1, 0, bytes, false, true);
                    out.put(new byte[bytes]);
                }
            });
        }

        private void deliver(Pipe pipe, Consumer<ByteBuffer> record) {
            receive(pipe, record);
            assertNull(s.error());
        }

        /** Receives a record that may end the session. */
        private void receive(Pipe pipe, Consumer<ByteBuffer> record) {
            wire.clear().position(2);
            record.accept(wire);
            int end = wire.position();
            int payload = end - 2;
            assertTrue(payload < 16384);
            int start = 2 - VarInt.length(payload);
            wire.position(start);
            VarInt.put(wire, payload);
            wire.limit(end).position(start);
            int read = s.receive(pipe.id, 0, new ReadBuf(wire, null), wire, start, end, now);
            if (s.error() == null) assertEquals(end - start, read);
        }

        /** The first sample of a carrier attaches its pipes to the counters. */
        private void publishCounters(long pipe, Map<String, Object> args) {
            var source = counters.get(pipe);
            boolean attach = source == null;
            if (attach) source = new TestCounters();
            source.publish(now, (String) args.getOrDefault("source", "quic"), getU(args, "sent"), getU(args, "lost"));
            if (!attach) return;
            for (long id : shared.getOrDefault(pipe, List.of(pipe))) {
                path(id);
                s.pipes().setCarrierCounters(id, source);
                counters.put(id, source);
            }
        }

        private void seed(Pipe pipe, long start, long end) {
            observe(pipe, Map.of("start_us", start / US, "delivered", 1200, "load", "unknown"), end);
        }

        private final java.util.IdentityHashMap<Pipe, Long> lastEnd = new java.util.IdentityHashMap<>();

        private void observe(Pipe pipe, Map<String, Object> args, long end) {
            var send = pipe.out().snd;
            var load = args.get("load") instanceof String text ? PeerReceiveQuality.Load.valueOf(text.toUpperCase(Locale.ROOT))
                    : PeerReceiveQuality.Load.fromWire(getU(args, "load"));
            long start = getU(args, "start_us") * US;
            // A window that starts where the pipe's previous one ended continues it.
            boolean chained = lastEnd.get(pipe) != null && lastEnd.get(pipe) == start;
            lastEnd.put(pipe, end);
            send.ensurePeerReport().observe(start, end, end - start, getU(args, "delivered"), load, chained);
        }

        private void excluded(Map<String, Object> args) {
            seed(path(3), 0, 25_000 * US);
            now = 100_000 * US;
            for (Object value : list(args.get("opportunities"))) {
                switch ((String) value) {
                    case "handshake", "join_first_batch", "held_probe_reply", "early_data" ->
                            manualRecord("carrier", false, true, false);
                    case "first_attachment_record" -> manualRecord("carrier", true, true, true);
                    case "idle_without_record" -> manualRecord("carrier", false, false, true);
                    default -> fail(String.valueOf(value));
                }
            }
            outcomes.put("session", Map.of("ack_schedule_changes", 0L, "idle_wakes", 0L));
        }

        private void offer(String target, Map<String, Object> args) {
            plannedPadding = args.containsKey("planned_padding_bytes") ? (int) getU(args, "planned_padding_bytes") : 0;
            // A record of 64 bytes or more has one more length byte, which the padding target covers as well.
            if (ACK_RECORD - 1 + plannedPadding >= 64) plannedPadding++;
            if (shaping) installShaper();
            manualRecord(target, false, true, true);
        }

        private void offerData(String target, long bytes) throws Exception {
            var stream = s.streams().openStream(true);
            assertEquals(bytes, s.sending().write(stream, ByteBuffer.wrap(new byte[(int) bytes]), false));
            drain(target);
        }

        private void manualRecord(String target, boolean first, boolean withAck, boolean eligible) {
            var pipe = paths.get(target);
            var w = new RecordWriter();
            var batch = new Batch();
            batch.reset(pipe.id, 0);
            w.init(batch, Framing.BYTES, 8192, 8194, pipe);
            if (eligible) w.peerQuality(quality, now, first);
            if (shaping) w.shape(s.pipes().shaping().of(pipe));
            if (withAck) {
                var scratch = ByteBuffer.allocate(32);
                ack(scratch);
                assertTrue(w.pathFrame(FrameKind.PIPE_ACK, scratch.position(), false, true, Case::ack));
            }
            w.end();
            if (shaping) {
                s.pipes().shaping().commit(w);
                batch.progress(null, s.pipes().shaping(), batch.bytes(), true);
            }
            read(target, batch);
            batch.release();
        }

        private void installShaper() {
            s.setShaper(pipe -> new io.zmux.shaping.Shaper() {
                @Override public java.util.Set<io.zmux.shaping.Capability> capabilities() {
                    return java.util.Set.of(io.zmux.shaping.Capability.PLAN);
                }
                @Override public io.zmux.shaping.RecordCursor beginRecords() {
                    return unused -> new io.zmux.shaping.RecordPlan().padTo(ACK_RECORD + plannedPadding);
                }
                @Override public void onEvent(io.zmux.shaping.Event event, io.zmux.shaping.Effects effects) {}
            }, io.zmux.TestBudgets.window(10, 0, plannedPadding, Duration.ZERO));
        }

        private void drain(String target) {
            var batch = new Batch();
            long id = paths.get(target).id;
            if (s.pollTransmit(id, 0, batch, 65536, now)) {
                read(target, batch);
                s.writeDone(batch, null, now);
            }
            batch.release();
        }

        private void read(String target, Batch batch) {
            var buf = ByteBuffer.wrap(BatchFixture.flat(batch));
            var decoded = new ArrayList<Map<String, Object>>();
            var decoder = new FrameDecoder();
            decoder.ackTime(timed);
            var frame = new Frame();
            try {
                while (buf.hasRemaining()) {
                    int start = buf.position();
                    int n = (int) VarInt.get(buf, start, buf.limit());
                    int pos = start + VarInt.lengthOf(buf.get(start));
                    int end = pos + n;
                    boolean ack = false, report = false, stream = false;
                    while (pos < end) {
                        pos += decoder.decode(buf, pos, end, frame);
                        switch (frame.kind) {
                            case PIPE_ACK -> {
                                ack = true;
                                var entry = frame.entries(new Frame.AckEntries());
                                if (entry.next()) snapshotIncludesProgress = entry.position > baselinePosition;
                            }
                            case PIPE_QUALITY -> {
                                report = true;
                                batches.merge(target, 1, Integer::sum);
                                lastRecordBytes = end - start;
                            }
                            case STREAM -> stream = true;
                            default -> { }
                        }
                        decoded.add(frameObj(frame));
                    }
                    if (report) {
                        reportWithAck = ack;
                        reportWithData = stream;
                    }
                    if (ack) acks.merge(target, 1, Integer::sum);
                    buf.position(end);
                }
            } catch (io.zmux.internal.wire.WireException error) {
                throw new AssertionError(error);
            }
            if (!decoded.isEmpty()) frames.put(target, decoded);
        }

        private PeerReceiveQuality view(Pipe pipe) {
            return quality.view(pipe, now, s.config().rttEvidenceValidity());
        }

        private Map<String, Object> values(String target) {
            var values = new HashMap<String, Object>();
            if (outcomes.containsKey(target)) values.putAll(outcomes.get(target));
            if (refs.containsKey(target)) values.put("valid", refs.get(target).valid(s));
            if ("session".equals(target)) {
                values.put("quality_batches", batches.values().stream().mapToInt(Integer::intValue).sum());
                values.put("open", !s.isClosing());
                values.put("close_code", s.error() == null ? "" : io.zmux.internal.wire.TransportError.name(s.error().code()));
                values.put("accompanying_acks_processed", reportPath.out().snd.cum());
                var loss = paths.values().stream().map(this::view).flatMap(v -> v.physicalLoss().stream())
                        .collect(java.util.stream.Collectors.toMap(PeerReceiveQuality.PhysicalLoss::carrierScope,
                                PeerReceiveQuality.PhysicalLoss::sent, (left, unused) -> left));
                values.put("unique_physical_loss_observations", loss.size());
                values.put("physical_loss_sent", loss.values().stream().mapToLong(Long::longValue).sum());
                values.put("new_ack_records", acks.values().stream().mapToInt(Integer::intValue).sum());
            }
            if ("peer".equals(target)) {
                var report = frames.values().stream().flatMap(List::stream)
                        .filter(f -> "PIPE_QUALITY".equals(f.get("type"))).findFirst();
                values.put("receive_quality", report.orElse(null));
            }
            Pipe p = paths.get(target);
            if (p != null) {
                var view = view(p);
                var received = PeerQuality.incoming(p);
                values.put("accepted_delivered", received.accepted());
                values.put("last_accepted_batch_sequence", received.sequence());
                values.put("cumulative_bound_discards", received.boundDiscards());
                values.put("delivery", view.delivery().map(x -> Map.of("source", "peer", "bytes", x.bytes(),
                        "bytes_per_s", x.bytesPerSecond(), "start_us", x.start() / US, "at_us", x.reference().at() / US,
                        "valid_until_us", x.reference().validUntil() / US)).orElse(null));
                values.put("load", view.load().map(x -> Map.of("source", "peer", "evidence",
                        x.evidence().name().toLowerCase(Locale.ROOT))).orElse(null));
                values.put("physical_loss", view.physicalLoss().map(x -> Map.of("source", "peer", "start_us", x.start() / US,
                        "at_us", x.end() / US, "valid_until_us", x.reference().validUntil() / US,
                        "sent", x.sent(), "lost", x.lost(), "rate", x.rate().orElse(0))).orElse(null));
                var timing = p.in().first().timing();
                var estimate = timing == null ? null : timing.estimate(now, quality.window());
                values.put("queue_delay", view.queueDelay().map(x -> Map.of("source", "local", "us", x.delay().toNanos() / US)).orElse(null));
                Long downlink = estimate == null || estimate.downlink() < 0 ? null : estimate.downlink() / US;
                values.put("downlink_us", downlink);
                values.put("ack_time_downlink_us", downlink);
                values.put("timing_resets", timing == null ? 0 : timing.generation());
                values.put("timing_observations_in_window", timing == null ? 0 : timing.count());
                values.put("ack_records", acks.getOrDefault(target, 0));
                values.put("quality_batches", batches.getOrDefault(target, 0));
                values.put("quality_with_ack_same_record", reportWithAck);
                values.put("quality_with_data_same_record", reportWithData);
                values.put("last_snapshot_complete", snapshotIncludesProgress);
                values.put("snapshot_includes_ack_only_progress", snapshotIncludesProgress);
                values.put("ack_on_original_schedule", acks.getOrDefault(target, 0) == 2);
                for (var frame : frames.getOrDefault(target, List.of())) {
                    if (!"PIPE_QUALITY".equals(frame.get("type"))) continue;
                    var entries = list(frame.get("entries"));
                    values.put("batch_sequence", frame.get("batch_sequence"));
                    var losses = list(frame.get("losses"));
                    values.put("report_pipes", entries.stream().map(e -> map(e).get("pipe")).toList());
                    values.put("loss_pipes", losses.stream().map(l -> map(l).get("pipe")).toList());
                    values.put("entry", entries.isEmpty() ? null : entries.getFirst());
                    values.put("loss", losses.isEmpty() ? null : losses.getFirst());
                    values.put("quality_frame_bytes", encodedSize(frame));
                    values.put("record_growth_bytes", lastRecordBytes - (ACK_RECORD + plannedPadding));
                    values.put("cover_budget_added", shaping ? s.shapingStats().injection().injectionAcceptedRequests() : 0);
                }
            }
            return values;
        }
    }

    private static int encodedSize(Map<String, Object> frame) {
        var b = ByteBuffer.allocate(FrameEncoder.MAX_QUALITY_SIZE);
        new Encoder((unused, unused2) -> 0L).frame(b, frame);
        return b.position();
    }

    static Map<String, Object> decode(ByteBuffer data, boolean timed) {
        var decoder = new FrameDecoder();
        decoder.ackTime(timed);
        var frame = new Frame();
        try {
            assertEquals(data.limit(), decoder.decode(data, 0, data.limit(), frame));
        } catch (io.zmux.internal.wire.WireException error) {
            throw new AssertionError(error);
        }
        return frameObj(frame);
    }

    private static void subset(Map<String, Object> expected, Map<String, Object> values, String target) {
        expected.forEach((key, wanted) -> {
            assertTrue(values.containsKey(key), target + "." + key);
            Object got = values.get(key);
            String label = target + "." + key;
            if (wanted instanceof Map<?, ?>) subset(map(wanted), map(got), label);
            else if (wanted instanceof Number n && got instanceof Number m) assertEquals(n.doubleValue(), m.doubleValue(), label);
            else assertEquals(wanted, got, label);
        });
    }
}
