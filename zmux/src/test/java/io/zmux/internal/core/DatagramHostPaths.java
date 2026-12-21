package io.zmux.internal.core;

import io.zmux.DatagramCopyPolicy.IndependentPair;
import io.zmux.DatagramSendOptions;
import io.zmux.PipeId;
import io.zmux.carrier.CarrierChannel.Outcome;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.ChannelDatagram;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.VarInt;
import io.zmux.hosttest.Json;
import io.zmux.testutil.SpecFixtures;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.zmux.hosttest.HostContract.*;

/**
 * A multipath same-family session with scripted paths, each with its own carrier channel, round-trip time, connection
 * identity and independence evidence, driven by the datagram host contract. Dispatches are observed at the carrier
 * boundary: channel datagrams as the driver polls them, record datagrams as the writer commits them.
 */
final class DatagramHostPaths {
    private static final String TRACE = "ext/datagram/ack_cross_path.ndjson";
    private static final HexFormat HEX = HexFormat.of();
    private static final long HOUR_MS = 3_600_000;

    /** The carrier channel of one path; its room is what the carrier takes now. */
    private static final class PathChannel implements DatagramChannel {
        int room;

        PathChannel(int room) { this.room = room; }

        @Override public long channelStreamId() { return ChannelDatagram.NO_ID; }
        @Override public int maxChannelDatagram() { return room; }
    }

    private static final class Path {
        final String name;
        final long pipe;
        final PathChannel channel;
        final long eta;
        final Object connection;
        final List<String> nativeWrites = new ArrayList<>();
        final List<String> recordWrites = new ArrayList<>();
        /** Channel dispatches not yet acknowledged, with their dispatch time, for matched timing samples. */
        final ArrayDeque<long[]> unmatched = new ArrayDeque<>();

        Path(String name, long pipe, PathChannel channel, long eta, Object connection) {
            this.name = name;
            this.pipe = pipe;
            this.channel = channel;
            this.eta = eta;
            this.connection = connection;
        }
    }

    private final TraceRunner runner;
    private final Session session;
    private final Map<String, Object> test;
    private final List<Path> paths = new ArrayList<>();
    private final Map<String, Path> byName = new LinkedHashMap<>();
    private final Map<Long, String> labels = new LinkedHashMap<>();
    private final Map<String, List<String>> dispatchPaths = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> results = new LinkedHashMap<>();
    private final List<String> trace;
    private final long start;
    private long baselineSent, baselineCopies, baselineDeadline, baselinePathDrops;

    DatagramHostPaths(Map<String, Object> test) throws Exception {
        this.test = test;
        var setup = object(test.get("setup"));
        require("same_family".equals(setup.get("peer")), "datagram paths need a same-family peer");
        var specs = list(setup.get("paths"));
        require(!specs.isEmpty() && specs.size() <= 3, "one to three paths");
        var root = SpecFixtures.root().resolve("fixtures");
        trace = Files.readAllLines(root.resolve("traces").resolve(TRACE));
        var header = Json.object(trace.getFirst());
        var overrides = new LinkedHashMap<>(object(header.get("overrides")));
        if (setup.containsKey("logical_datagram_cap_bytes")) {
            var tp = new LinkedHashMap<>(object(overrides.get("tp")));
            tp.put("max_datagram_frame_size", integer(setup.get("logical_datagram_cap_bytes")) + 3); // type, Sequence, Flow
            overrides.put("tp", tp);
        }
        var config = new LinkedHashMap<>(object(overrides.get("config")));
        // The script's reliable ACK stall stays an input to the datagram question: no path is suspected within it.
        config.put("suspect_floor", HOUR_MS);
        if (setup.containsKey("copy_budget_rate_percent")) config.put("copy_budget_rate_percent", setup.get("copy_budget_rate_percent"));
        overrides.put("config", config);
        header.put("overrides", overrides);
        runner = new TraceRunner(header, object(read(root.resolve("profiles.json"))));
        session = runner.s;
        for (int i = 0; i < specs.size(); i++) {
            var spec = object(specs.get(i));
            var path = new Path(string(spec.get("id")), 2L * i,
                    new PathChannel(spec.containsKey("native_room") ? (int) integer(spec.get("native_room")) : 1200),
                    Math.multiplyExact(integer(spec.get("eta_us")), Time.MICROSECOND),
                    spec.containsKey("connection") ? string(spec.get("connection")) : null);
            paths.add(path);
            require(byName.put(path.name, path) == null, "duplicate path " + path.name);
        }
        attach();
        start = runner.now;
        setup(setup);
    }

    private void attach() {
        var first = paths.getFirst();
        var info = TraceRunner.INFO.withChannel(first.channel);
        session.attachBootstrap(info, info);
        register(first);
        runner.flush();
        runner.step(Json.object(trace.get(3)));
        session.pipes().get(first.pipe).mp().rtt().update(2 * first.eta, 0, 0, runner.now, false);
        for (var path : paths.subList(1, paths.size())) {
            var remote = new Attach(false, 2, 0, 0, 0, -1, Double.NaN, Attach.OUT_ACTIVE, Attach.IN_OPEN, false, runner.now);
            remote.rtt().update(2 * path.eta, 0, 0, runner.now, false);
            session.pipes().add(new Pipe(path.pipe, new Pipe.InDir(new Pipe.InLane(0, false, false)),
                    new Pipe.OutDir(TraceRunner.INFO.withChannel(path.channel)), remote, null));
            register(path);
        }
        for (var path : paths) if (path.connection != null) session.pipes().setCarrierConn(path.pipe, path.connection);
    }

    private void register(Path path) {
        var wire = new TraceRunner.RPipe(path.pipe);
        wire.in = wire.out = true;
        runner.pipes.put(path.pipe, wire);
    }

    private void setup(Map<String, Object> setup) throws Exception {
        if (setup.containsKey("channel_framing")) {
            require("without_pipe_stream_id".equals(setup.get("channel_framing")), "unknown channel framing");
        }
        if (setup.containsKey("authorized_copy_direction")) {
            require("send".equals(setup.get("authorized_copy_direction")),
                    "the session's outbound copy policy authorizes the sending direction");
        }
        var independent = new HashSet<IndependentPair>();
        for (var value : setup.containsKey("positive_independence") ? list(setup.get("positive_independence")) : List.of()) {
            var pair = list(value);
            independent.add(new IndependentPair(PipeId.of(path(pair.getFirst()).pipe), PipeId.of(path(pair.get(1)).pipe)));
        }
        session.datagramIndependence(independent);
        for (var entry : setup.containsKey("timing_originals_at_origin")
                ? object(setup.get("timing_originals_at_origin")).entrySet() : Set.<Map.Entry<String, Object>>of()) {
            dispatchOriginalsAt(path(entry.getKey()), (int) integer(entry.getValue()));
        }
        if (setup.containsKey("copy_budget_extra_bytes")) {
            require(session.datagrams().budget.remaining(runner.now) >= integer(setup.get("copy_budget_extra_bytes")),
                    "the copy budget does not leave the extra room the fixture needs");
        }
        quiesce();
        var stats = session.statsSnapshot();
        baselineSent = session.stats().datagramsSent();
        baselineCopies = stats.datagramCopiesSent();
        baselineDeadline = stats.datagramSendDrops(CoreException.DatagramDrop.DEADLINE);
        baselinePathDrops = session.stats().datagramCopyPathDropped();
        dispatchPaths.clear();
    }

    private Path path(Object name) {
        var path = byName.get(string(name));
        require(path != null, "unknown path " + name);
        return path;
    }

    /** Real dispatches of the given path alone: every other path's channel takes nothing meanwhile. */
    private void dispatchOriginalsAt(Path only, int count) throws Exception {
        var rooms = new LinkedHashMap<Path, Integer>();
        for (var other : paths) {
            if (other == only) continue;
            rooms.put(other, other.channel.room);
            other.channel.room = 0;
            session.channelChanged(other.pipe, runner.now);
        }
        var options = DatagramSendOptions.builder().carriage(DatagramSendOptions.Carriage.REQUIRE_NATIVE).copies(DatagramSendOptions.Copies.Single.INSTANCE).build();
        for (int i = 0; i < count; i++) session.sendDatagram(null, 0, new byte[] {0x61}, options, runner.now);
        quiesce();
        require(only.unmatched.size() >= count, "originals were not dispatched on " + only.name);
        rooms.forEach((other, room) -> {
            other.channel.room = room;
            session.channelChanged(other.pipe, runner.now);
        });
    }

    void run() throws Exception {
        for (var value : list(test.get("steps"))) step(object(value));
    }

    private void step(Map<String, Object> step) throws Exception {
        switch (string(step.get("op"))) {
            case "call" -> call(string(step.get("target")), string(step.get("action")), object(step.get("args")));
            case "carrier" -> carrier(path(step.get("target")), string(step.get("action")), object(step.get("args")));
            case "advance" -> runner.advance(Math.addExact(start, nanos(step.get("at_us"))) - runner.now);
            case "barrier" -> {
                require("quiesce".equals(step.get("action")), "unknown barrier " + step.get("action"));
                quiesce();
            }
            case "expect" -> compare(object(step.get("values")), observe(string(step.get("target"))));
            default -> throw new IllegalArgumentException("unknown step " + step.get("op"));
        }
    }

    private void call(String target, String action, Map<String, Object> args) throws Exception {
        require("session".equals(target), "unknown call target " + target);
        switch (action) {
            case "path_datagram_payload" -> {
                require(Long.valueOf(0).equals(args.get("flow")) && "require_native".equals(args.get("mode")),
                        "only the session flow's native payload is probed");
                int max = session.datagrams().nativePayload(VarInt.length(integer(args.get("flow"))));
                results.put(string(args.get("id")),
                        Map.of("native_available", max >= 0, "max_payload", (long) Math.max(0, max)));
            }
            case "send_datagram_with" -> send(args);
            default -> throw new IllegalArgumentException("unknown call " + action);
        }
    }

    private void send(Map<String, Object> args) throws Exception {
        byte[] payload = args.containsKey("payload_bytes") ? new byte[(int) integer(args.get("payload_bytes"))]
                : HEX.parseHex(string(args.getOrDefault("hex", "")));
        if (args.containsKey("payload_bytes")) java.util.Arrays.fill(payload, (byte) 0x61);
        DatagramSendOptions.Copies copies = null;
        if (args.containsKey("copies")) {
            copies = new DatagramSendOptions.Copies.Duplicate((int) integer(args.get("copies")));
        } else if (args.containsKey("policy")) {
            copies = switch (string(args.get("policy"))) {
                case "single" -> DatagramSendOptions.Copies.Single.INSTANCE;
                case "adaptive" -> DatagramSendOptions.Copies.Adaptive.INSTANCE;
                default -> throw new IllegalArgumentException("unknown copy policy " + args.get("policy"));
            };
        }
        var carriage = "require_native".equals(args.get("mode")) ? DatagramSendOptions.Carriage.REQUIRE_NATIVE : null;
        DatagramSendOptions.Deadline deadline = args.containsKey("ttl_us")
                ? new DatagramSendOptions.Deadline.After(Duration.ofNanos(nanos(args.get("ttl_us")))) : null;
        Boolean urgent = copies == DatagramSendOptions.Copies.Adaptive.INSTANCE
                ? Boolean.TRUE.equals(args.get("urgent")) : null;
        var datagramOptions = DatagramSendOptions.builder();
        if (deadline != null) datagramOptions.deadline(deadline);
        if (carriage != null) datagramOptions.carriage(carriage);
        if (copies != null) datagramOptions.copies(copies);
        if (urgent != null) datagramOptions.urgent(urgent);
        var options = datagramOptions.build();
        long count = args.containsKey("count") ? integer(args.get("count")) : 1;
        for (long i = 0; i < count; i++) {
            if (args.containsKey("id")) {
                labels.put(session.datagrams().sendSnapshot().nextSequence(), string(args.get("id")));
                dispatchPaths.putIfAbsent(string(args.get("id")), new ArrayList<>());
            }
            session.sendDatagram(null, 0, payload, options, runner.now);
        }
    }

    private void carrier(Path path, String action, Map<String, Object> args) {
        switch (action) {
            case "set_native_room" -> {
                path.channel.room = (int) integer(args.get("native_room"));
                session.channelChanged(path.pipe, runner.now);
            }
            case "finalized_datagram_delta" -> {
                var report = session.reportDatagramLoss(path.pipe, nativeRepresentation(args), runner.now,
                        integer(args.get("generation")), integer(args.get("finalized")), integer(args.get("lost")));
                require(report == Session.DatagramLossReport.ACCEPTED, path.name + ": the loss delta was " + report);
            }
            case "change_source_generation" -> require(session.setDatagramSourceGeneration(
                    path.pipe, nativeRepresentation(args), integer(args.get("generation"))),
                    path.name + ": the source generation was not accepted");
            case "report_reliable_ack_stall" -> {
                var link = session.pipes().get(path.pipe).mp().link;
                Poke.set(link, "unacked", args.get("outstanding"));
                Poke.set(link, "lastAdvance", runner.now - nanos(args.get("elapsed_us")));
            }
            case "report_generic_carrier_delta" -> {
                // A carrier's own packet counts attribute no final outcome to datagrams: no input reaches the core.
            }
            case "update_topology" -> {
                require("unknown".equals(args.get("independence_with_a")), "unsupported independence transition");
                session.datagramIndependence(Set.of());
            }
            case "deliver_matched_timing_samples" -> timing(path, nativeRepresentation(args), list(args.get("samples_us")));
            default -> throw new IllegalArgumentException("unknown carrier action " + action);
        }
    }

    private static boolean nativeRepresentation(Map<String, Object> args) {
        return switch (string(args.get("representation"))) {
            case "native" -> true;
            case "record" -> false;
            default -> throw new IllegalArgumentException("unknown representation " + args.get("representation"));
        };
    }

    /** Acknowledges earlier dispatches of the path with the given elapsed-minus-Ack-Delay values, as a DATAGRAM_ACK record. */
    private void timing(Path path, boolean nativePath, List<?> samples) {
        require(nativePath, "the fixture's dispatches are channel datagrams");
        for (var value : samples) {
            var sent = path.unmatched.pollFirst();
            require(sent != null, path.name + ": a sample has no matching dispatch");
            long elapsed = Time.sub(runner.now, sent[1]) / Time.MICROSECOND;
            long sample = integer(value);
            require(sample < elapsed, "a timing sample exceeds the elapsed time");
            var frame = ByteBuffer.allocate(48);
            FrameEncoder.datagramAckHeader(frame, path.pipe, 1, sent[0], elapsed - sample, 0, 0);
            int size = frame.position();
            var record = ByteBuffer.allocate(VarInt.length(size) + size);
            VarInt.put(record, size);
            record.put(frame.flip());
            record.flip();
            // Feedback names the forward path; the first pipe carries the record, as in a cross-path report.
            int taken = session.receive(0, 0, new ReadBuf(record, null), record, 0, record.limit(), runner.now);
            require(taken == record.limit(), "the DATAGRAM_ACK record was not consumed");
        }
    }

    /** Pumps due timers, then moves every ready datagram to its carrier until nothing more is ready. */
    private void quiesce() {
        runner.advance(0);
        for (int round = 0; round < 64; round++) {
            boolean moved = false;
            for (var path : paths) moved |= pollChannel(path);
            int[] before = paths.stream().mapToInt(path -> frames(path).size()).toArray();
            runner.flush();
            for (int i = 0; i < paths.size(); i++) moved |= scanRecords(paths.get(i), before[i]);
            if (!moved) return;
        }
        throw new AssertionError("the datagram script did not quiesce at " + runner.now);
    }

    private boolean pollChannel(Path path) {
        var packets = new ArrayList<byte[]>();
        var tickets = new ArrayList<Datagrams.ChannelSent>();
        session.pollChannel(path.pipe, packets, tickets, runner.now);
        for (int i = 0; i < packets.size(); i++) {
            path.nativeWrites.add(HEX.formatHex(packets.get(i)));
            var ticket = tickets.get(i);
            dispatched(path, ticket.sequence);
            path.unmatched.addLast(new long[] {ticket.sequence, runner.now});
            session.channelDone(ticket, Outcome.ACCEPTED, runner.now);
        }
        return !packets.isEmpty();
    }

    private List<Map<String, Object>> frames(Path path) { return runner.pipes.get(path.pipe).lane(0).frames; }

    private boolean scanRecords(Path path, int from) {
        var frames = frames(path);
        boolean datagrams = false;
        for (var frame : frames.subList(from, frames.size())) {
            if (!"DATAGRAM".equals(frame.get("type"))) continue;
            var data = HEX.parseHex(string(frame.get("data")));
            path.recordWrites.add(HEX.formatHex(data));
            dispatched(path, VarInt.get(ByteBuffer.wrap(data), 0, data.length));
            datagrams = true;
        }
        return datagrams;
    }

    private void dispatched(Path path, long sequence) {
        var label = labels.get(sequence);
        if (label != null) dispatchPaths.get(label).add(path.name);
    }

    private Map<String, Object> observe(String target) {
        if (byName.containsKey(target)) {
            var path = byName.get(target);
            return Map.of("native_writes", path.nativeWrites, "datagram_record_writes", path.recordWrites);
        }
        return switch (target) {
            case "session" -> {
                var stats = session.statsSnapshot();
                var send = session.datagrams().sendSnapshot();
                long copies = stats.datagramCopiesSent() - baselineCopies;
                var values = new LinkedHashMap<String, Object>();
                values.put("queued", (long) send.queued());
                values.put("deadline_dropped", stats.datagramSendDrops(CoreException.DatagramDrop.DEADLINE) - baselineDeadline);
                values.put("originals_dispatched", session.stats().datagramsSent() - baselineSent - copies);
                values.put("extra_dispatched", copies);
                values.put("next_sequence", Long.toUnsignedString(send.nextSequence()));
                values.put("size_degradations", session.stats().datagramCopyPathDropped() - baselinePathDrops);
                yield values;
            }
            case "copy_budget" -> {
                var budget = session.datagrams().budget;
                yield Map.of("original_bytes", budget.originals(runner.now), "charged_extra_bytes", budget.charged(runner.now),
                        "room_bytes", budget.remaining(runner.now));
            }
            default -> {
                if (dispatchPaths.containsKey(target)) yield Map.of("dispatch_paths", dispatchPaths.get(target));
                var result = results.get(target);
                require(result != null, "unknown observation target " + target);
                yield result;
            }
        };
    }
}
