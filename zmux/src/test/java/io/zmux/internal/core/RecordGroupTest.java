package io.zmux.internal.core;

import io.zmux.Chunk;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.wire.VarInt;
import io.zmux.shaping.*;
import io.zmux.shaping.Event;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.*;

class RecordGroupTest {
    private static final long NOW = 64 * Time.MICROSECOND;

    private static class Policy implements Shaper {
        final List<RecordView> published = new ArrayList<>();
        final Function<RecordView, RecordPlan> plans;
        AccountRef burst;
        @Override public void install(ShapingNames names) { burst = names.definition("burst") == null ? null : names.account("burst"); }
        Policy(Function<RecordView, RecordPlan> plans) { this.plans = plans; }
        @Override public Set<Capability> capabilities() { return Set.of(Capability.PLAN); }
        @Override public void onEvent(Event e, Effects effects) {}
        @Override public RecordCursor beginRecords() {
            return new RecordCursor() {
                final List<RecordView> sampled = new ArrayList<>();
                @Override public RecordPlan sample(RecordView v) { sampled.add(v); return plans.apply(v); }
                @Override public void finish(int n) { published.addAll(sampled.subList(0, n)); }
            };
        }
    }

    private static Session session() {
        var pair = new ChannelDatagramTest.Pair(null, null);
        pair.pump();
        var s = pair.a;
        // A second inbound attachment permits up to four feedback reports in this opportunity.
        s.pipes().add(new Pipe(1, new Pipe.InDir(new Pipe.InLane(0, true, false)), null, null, null));
        return s;
    }

    private static void reports(Session s, int count) {
        reports(s, count, 0);
    }

    private static void reports(Session s, int count, long received) {
        // Thirty disjoint ranges, a two-byte delay, and the ordinary DATAGRAM_ACK encoder give 69 bytes.
        for (int path = 0; path < count; path++)
            for (int seq = 0; seq < 60; seq += 2) s.datagrams().feedback().arrived(path / 2, path % 2 != 0, seq, received);
    }

    private static void install(Session s, Policy p, int floor) {
        s.setShaper(ignored -> p, io.zmux.TestBudgets.burst(
                io.zmux.TestBudgets.cover(io.zmux.TestBudgets.window(10, 0, floor, Duration.ofMillis(1)), 20, 20, 0, 0), 20, 20));
    }

    /** Record sizes observed at the reader, grouped by actual carrier writes. */
    private static List<List<Integer>> drain(Session s, long now) {
        return drain(s, now, unused -> {});
    }

    private static List<List<Integer>> drain(Session s, long now, Consumer<Batch> dispatched) {
        var writes = new ArrayList<List<Integer>>();
        var pipe = MemoryPipe.pair(io.zmux.carrier.Framing.BYTE_STREAM);
        pipe[1].reader().start(new PipeReader.Sink() {
            @Override public void onChunk(Chunk chunk, Runnable consumed) {
                try (chunk) {
                    var in = ByteBuffer.wrap(chunk.copy());
                    var sizes = new ArrayList<Integer>();
                    while (in.hasRemaining()) {
                        int at = in.position();
                        int size = Math.toIntExact(VarInt.get(in, at, in.limit()));
                        sizes.add(size);
                        in.position(at + VarInt.lengthOf(in.get(at)) + size);
                    }
                    writes.add(sizes);
                }
                consumed.run();
            }
            @Override public void onError(Throwable error) { fail(error); }
            @Override public void onEnd() {}
        });
        var b = new Batch();
        while (s.pollTransmit(0, 0, b, Session.DEFAULT_BATCH, now)) {
            dispatched.accept(b);
            pipe[0].writer().write(b, new PipeWriter.Completion() {
                @Override public void completed() { s.writeDone(b, b.bytes(), null, now); }
                @Override public void failed(Throwable cause) { fail(cause); }
            });
        }
        pipe[0].writer().close();
        pipe[1].reader().close();
        return writes;
    }

    @Test void completeFeedbackGroupUsesOnlyItsAcceptedSamples() {
        record Case(int floor, int max, boolean onlyFirst, boolean flush, boolean grantFirst,
                    List<List<Integer>> writes, int paid, int rejected) {}
        var ordinary = List.of(List.of(207));
        var split = List.of(List.of(69, 69, 69));
        for (var c : List.of(
                new Case(0, 0, false, false, false, ordinary, 0, 0),
                new Case(2, 100, false, false, false, ordinary, 0, 2),
                new Case(4, 100, false, false, false, split, 4, 0),
                new Case(2, 100, true, false, false, List.of(List.of(69, 138)), 2, 0),
                new Case(0, 100, false, false, true, split, 4, 0),
                new Case(4, 100, false, true, false, List.of(List.of(69), List.of(69), List.of(69)), 4, 0))) {
            var s = session();
            var installed = new Policy[1];
            var policy = new Policy(v -> {
                var plan = new RecordPlan().maxLength(c.onlyFirst && v.seq() > 0 ? 0 : c.max).flush(c.flush);
                if (v.seq() != 0 || c.grantFirst) plan.effects().release(installed[0].burst, 4, 10_000_000);
                return plan;
            });
            installed[0] = policy;
            install(s, policy, c.floor);
            reports(s, 3);
            assertEquals(c.writes, drain(s, NOW), c::toString);
            var stats = s.shapingStats();
            int records = c.writes.stream().mapToInt(List::size).sum();
            assertEquals(records - 1, stats.recordSplits(), c::toString);
            assertEquals(c.rejected, stats.recordSplitRejectedOverheadLimit());
            assertEquals(c.paid, io.zmux.TestBudgets.account(stats, "ongoing").consumedBytes()
                    + io.zmux.TestBudgets.account(stats, "burst").consumedBytes());
            assertEquals(records, policy.published.size());
            for (int i = 0; i < records; i++) {
                assertEquals(i, policy.published.get(i).seq());
                assertEquals(i == 0 || c.flush, policy.published.get(i).writeStart());
            }
            assertEquals(4L * (records - 1 + (c.grantFirst ? 1 : 0)), io.zmux.TestBudgets.account(stats, "burst").releasedBytes());
        }
    }

    @Test void interveningStreamOpenPublishesTheCommonPrefixOnce() throws Exception {
        var s = session();
        var order = new ArrayList<String>();
        Shaper policy = new Shaper() {
            private int committed;
            private boolean opened;

            @Override public Set<Capability> capabilities() { return Set.of(Capability.PLAN, Capability.STREAMS); }
            @Override public void onEvent(Event e, Effects effects) {
                if (e.kind() == EventKind.STREAM_OPEN) {
                    assertEquals(1, committed);
                    order.add("open");
                    opened = true;
                }
            }
            @Override public RecordCursor beginRecords() {
                boolean afterOpen = opened;
                return new RecordCursor() {
                    @Override public RecordPlan sample(RecordView view) {
                        order.add(afterOpen ? "suffix" : "first");
                        return new RecordPlan().maxLength(afterOpen ? 0 : 100);
                    }
                    @Override public void finish(int n) {
                        committed += n;
                        order.add("accept " + n);
                    }
                };
            }
        };
        s.setShaper(ignored -> policy, io.zmux.TestBudgets.window(10, 0, 0, Duration.ZERO));
        reports(s, 1);
        var stream = s.streams().openStream(true);
        s.sending().write(stream, ByteBuffer.wrap(new byte[80]), false);
        assertEquals(1, drain(s, NOW).getFirst().size());
        assertEquals(List.of("first", "accept 1", "open", "suffix", "accept 0"), order);
    }

    @Test void exactTerminalLimitAndFlushHaveNoSuccessorToCharge() {
        var s = session();
        var policy = new Policy(unused -> new RecordPlan().maxLength(71).flush(true));
        install(s, policy, 0);
        reports(s, 1);
        assertEquals(List.of(List.of(69)), drain(s, NOW));
        assertEquals(0, s.shapingStats().recordSplits());
        assertEquals(0, s.shapingStats().recordSplitRejectedOverheadLimit());
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
    }

    @Test void suffixDelayStartsARealWriteAndKeepsTheSelectedData() throws Exception {
        var s = session();
        var policy = new Policy(v -> {
            var plan = new RecordPlan();
            if (v.seq() == 0) plan.maxLength(100);
            if (v.seq() == 1) {
                plan.delayNanos(200 * Time.MICROSECOND);
                plan.effects().gate(NOW + Time.MILLISECOND, 0, 0);
            }
            return plan;
        });
        install(s, policy, 20);
        reports(s, 1);
        var stream = s.streams().openStream(true);
        assertEquals(60, s.sending().write(stream, ByteBuffer.wrap(new byte[60]), false));
        var lane = s.pipes().get(0).out().lane(0);
        long before = lane.tx.pos();
        assertEquals(List.of(List.of(69)), drain(s, NOW));
        assertEquals(before + 71, lane.tx.pos());
        assertEquals(2, policy.published.size());
        assertFalse(policy.published.get(1).writeStart());
        assertTrue(drain(s, NOW + 199 * Time.MICROSECOND).isEmpty());
        assertEquals(1, drain(s, NOW + 200 * Time.MICROSECOND).size());
        assertEquals(2, policy.published.size());
        assertEquals(Duration.ofNanos(200 * Time.MICROSECOND), s.shapingMeters().maxAddedDelay());
    }

    @Test void futureStandaloneCoverCannotTakeTheSplitReservation() {
        var s = session();
        var policy = new Policy(v -> {
            var plan = new RecordPlan().maxLength(100);
            if (v.seq() == 0) plan.effects().inject(new CoverIntent(1, NOW + Time.MICROSECOND,
                    CoverIntent.Placement.STANDALONE, 1, false, 0, 0, null));
            return plan;
        });
        s.setShaper(unused -> policy, io.zmux.TestBudgets.cover(io.zmux.TestBudgets.window(10, 0, 4, Duration.ZERO), 10, 10, 0, 0));
        reports(s, 3);
        assertEquals(List.of(List.of(69, 69, 69)), drain(s, NOW));
        assertEquals(4, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
        assertTrue(drain(s, NOW + Time.MICROSECOND).isEmpty());
        assertEquals(0, s.shapingStats().injection().injectionAcceptedRequests());
        assertEquals(0, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
    }

    @Test void urgentCloseReleasesTheUndispatchedDelayedSuffix() {
        var s = session();
        install(s, new Policy(v -> new RecordPlan().maxLength(v.seq() == 0 ? 100 : 0)
                .delayNanos(v.seq() == 1 ? Time.MILLISECOND : 0)), 4);
        reports(s, 3);
        assertEquals(List.of(List.of(69)), drain(s, NOW));
        assertEquals(2, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        s.close(0, new byte[0]);
        var b = new Batch();
        assertTrue(s.pollTransmit(0, 0, b, 8192, NOW));
        var bytes = BatchFixture.flat(b);
        assertEquals(io.zmux.internal.wire.FrameType.CLOSE_APPLICATION, bytes[VarInt.lengthOf(bytes[0])]);
        s.writeDone(b, null, NOW);
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
    }

    private record ParkedCover(Session session, List<Event> results) {}

    private static ParkedCover parkMergedCover() throws Exception {
        var s = session();
        var stream = s.streams().openStream(true);
        s.sending().write(stream, ByteBuffer.wrap(new byte[]{42}), false);
        assertEquals(1, drain(s, NOW).size());
        var results = new ArrayList<Event>();
        var policy = new Policy(v -> {
            var plan = new RecordPlan();
            if (v.seq() <= 1) {
                if (v.seq() == 0) plan.maxLength(100);
                else plan.delayNanos(Time.MILLISECOND);
                plan.effects().inject(new CoverIntent(1 + v.seq(), NOW, CoverIntent.Placement.MERGE_NEXT,
                        1, false, 0, 0, null));
            }
            return plan;
        });
        s.setShaper(unused -> policy, io.zmux.TestBudgets.cover(io.zmux.TestBudgets.window(10, 0, 4, Duration.ofMillis(1)), 3, 3, 0, 0));
        s.pipes().shaping().observe(e -> {
            if (e.requestId() != 0) results.add(e);
        });
        reports(s, 1);
        // One byte of cover grows this 63-byte STREAM record's Size from one byte to two.
        int header = io.zmux.internal.wire.FrameEncoder.streamHeaderLength(stream.id, stream.snd.sent(), 0, false);
        byte[] payload = new byte[63 - header];
        java.util.Arrays.fill(payload, (byte) 42);
        assertEquals(payload.length, s.sending().write(stream, ByteBuffer.wrap(payload), false));
        var output = s.pipes().get(0).wireObservation();
        assertEquals(List.of(List.of(70)), drain(s, NOW, b -> {
            assertEquals(b.bytes(), output.pending(0, 0));
            // One byte in flight, and the PADDING and Size growth of the delayed record reserved at its layout.
            assertEquals(3, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
        }));
        assertEquals(0, output.pending(0, 0));
        assertEquals(3, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        assertEquals(List.of(EventKind.INJECTION_ACCEPTED, EventKind.INJECTION_CARRIER_COMPLETED),
                results.stream().map(Event::kind).toList());
        assertTrue(results.stream().allMatch(e -> e.requestId() == 1));
        return new ParkedCover(s, results);
    }

    @Test void delayedMergedCoverIsAcceptedAtItsOwnWrite() throws Exception {
        var held = parkMergedCover();
        var s = held.session();
        long due = NOW + Time.MILLISECOND;
        assertTrue(drain(s, due - 1).isEmpty());
        assertEquals(List.of(List.of(64)), drain(s, due, b -> {
            assertEquals(b.bytes(), s.pipes().get(0).wireObservation().pending(0, 0));
            assertEquals(3, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
            assertEquals(2, s.shapingStats().injection().injectionAcceptedRequests());
            assertEquals(1, s.shapingStats().injectionSentBytes());
            var accepted = held.results().getLast();
            assertEquals(EventKind.INJECTION_ACCEPTED, accepted.kind());
            assertEquals(2, accepted.requestId());
            assertEquals(2, accepted.wireCost());
            assertEquals(due, accepted.nowNanos());
        }));
        assertEquals(4, held.results().size());
        assertEquals(EventKind.INJECTION_CARRIER_COMPLETED, held.results().getLast().kind());
        assertEquals(2, s.shapingStats().injectionSentBytes());
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
    }

    @Test void urgentCloseCancelsOnlyUndispatchedMergedCover() throws Exception {
        var held = parkMergedCover();
        var s = held.session();
        s.close(0, new byte[0]);
        assertEquals(1, drain(s, NOW).size());
        assertTrue(drain(s, NOW + Time.MILLISECOND).isEmpty());
        assertCancelledSuffix(held);
        assertEquals(1, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
    }

    @Test void replacementRemovesParkedCoverAndSendsItsOrdinaryFrames() throws Exception {
        var held = parkMergedCover();
        var s = held.session();
        s.setPipeShaper(0, null);
        assertEquals(1, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        assertEquals(List.of(List.of(63)), drain(s, NOW + Time.MILLISECOND, b -> {
            var wire = BatchFixture.flat(b);
            assertEquals(64, wire.length);
            var in = ByteBuffer.wrap(wire);
            in.position(2); // Skip Size and the STREAM type.
            in.position(in.position() + VarInt.lengthOf(in.get(in.position()))); // Stream ID
            in.position(in.position() + VarInt.lengthOf(in.get(in.position()))); // Offset
            while (in.hasRemaining()) assertEquals(42, in.get());
        }));
        assertCancelledSuffix(held);
        assertEquals(2, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());

        // The replacement can use the two credits held for the cancelled PADDING and Size growth.
        s.setPipeShaper(0, new Policy(unused -> {
            var plan = new RecordPlan();
            plan.effects().inject(new CoverIntent(3, NOW, CoverIntent.Placement.MERGE_NEXT, 2, false, 0, 0, null));
            return plan;
        }));
        s.sendDatagram(null, 0, new byte[]{42});
        assertEquals(1, drain(s, NOW + Time.MILLISECOND).size());
        assertEquals(3, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
    }

    private static void assertCancelledSuffix(ParkedCover held) {
        var s = held.session();
        assertEquals(3, held.results().size());
        var result = held.results().getLast();
        assertEquals(EventKind.INJECTION_REJECTED, result.kind());
        assertEquals(2, result.requestId());
        assertEquals(RuntimeReason.CANCELLED, result.reason());
        assertEquals(0, result.wireCost());
        assertEquals(1, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
        assertEquals(1, s.shapingStats().injection().injectionAcceptedRequests());
        assertEquals(1, s.shapingStats().injectionSentBytes());
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
    }

    enum ParkedChange {
        TIMER_CANCEL, TIMER_REPLACE, RESET_OWNER, RESET_OTHER, TARGET_MET, LEN_EXPIRY, TARGET_EXPIRY, LOCAL_LIMIT,
        STANDALONE_CANCEL
    }

    @ParameterizedTest
    @EnumSource(ParkedChange.class)
    void parkedReleaseUsesTheCurrentIntentAndAllowance(ParkedChange change) throws Exception {
        var pair = new ChannelDatagramTest.Pair(new ChannelDatagramTest.FakeChannel(0, 1200),
                new ChannelDatagramTest.FakeChannel(0, 1200));
        pair.pump();
        var s = pair.a;
        long start = Time.SECOND - 200 * Time.MICROSECOND;
        long timer = start + Time.MICROSECOND;
        boolean target = switch (change) {
            case RESET_OWNER, RESET_OTHER, TARGET_MET, TARGET_EXPIRY -> true;
            default -> false;
        };
        boolean expiry = change == ParkedChange.LEN_EXPIRY || change == ParkedChange.TARGET_EXPIRY;
        boolean standalone = change == ParkedChange.STANDALONE_CANCEL;
        var observation = s.pipes().get(0).wireObservation();
        var policy = new Policy(v -> {
            var plan = new RecordPlan();
            if (v.seq() == 0) plan.maxLength(100);
            if (v.seq() == 1) plan.delayNanos(Time.SECOND - start);
            if (v.seq() == (standalone ? 0 : 1)) {
                var placement = standalone ? CoverIntent.Placement.STANDALONE : CoverIntent.Placement.MERGE_NEXT;
                // The selected ordinary bytes are two 71-byte encoded records.
                long amount = target ? observation.proved(7, 0) + 144 : 2;
                plan.effects().inject(new CoverIntent(1, start, placement, amount, target, 7, 0, null));
                plan.effects().wake(timer);
            }
            return plan;
        }) {
            @Override public void onEvent(Event e, Effects effects) {
                if (e.kind() != EventKind.TIMER) return;
                switch (change) {
                    case TIMER_CANCEL, STANDALONE_CANCEL -> effects.noInject();
                    case TIMER_REPLACE -> effects.inject(new CoverIntent(2, timer, CoverIntent.Placement.MERGE_NEXT,
                            1, false, 8, 0, null));
                    case RESET_OWNER -> effects.resetWindow(7, 1);
                    case RESET_OTHER -> effects.resetWindow(8, 1);
                    default -> { }
                }
            }
        };
        s.setShaper(unused -> policy, io.zmux.TestBudgets.cover(io.zmux.TestBudgets.window(1, expiry ? 100_000 : 0, expiry ? 0 : 8, Duration.ofMillis(1)), 8, 8, 0, 0));
        var events = new ArrayList<Event>();
        s.pipes().shaping().observe(e -> { if (e.requestId() > 0) events.add(e); });
        if (expiry) nativeWrite(s, NOW);
        reports(s, 2, start - NOW);
        assertEquals(List.of(List.of(69)), drain(s, start));
        // The cover of the delayed record is reserved at its layout.
        assertEquals(standalone ? 3 : 2, io.zmux.TestBudgets.account(s.shapingStats(), "cover").reservedBytes());
        assertEquals(standalone ? 5 : 4, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        s.handleTimeout(timer);
        if (change == ParkedChange.TARGET_MET) {
            nativeWrite(s, timer);
            s.beginShapingTurn(timer);
        }
        if (change == ParkedChange.LOCAL_LIMIT) s.setShapingLimits(ShapingLimits.defaults()
                .withMaxAddedDelay(Duration.ofMillis(1))
                .withRequired("local", Account.window(Account.Scope.DIRECTION, 1, 0, 1)));

        var reason = switch (change) {
            case TIMER_CANCEL, TIMER_REPLACE, STANDALONE_CANCEL -> RuntimeReason.CLIPPED_ROOM;
            case RESET_OWNER -> RuntimeReason.CANCELLED;
            case TARGET_MET -> RuntimeReason.TARGET_MET;
            case LEN_EXPIRY, LOCAL_LIMIT -> RuntimeReason.OVERHEAD_LIMIT;
            default -> null;
        };
        if (reason != null && reason != RuntimeReason.OVERHEAD_LIMIT) {
            assertEquals(List.of(reason), events.stream().map(Event::reason).toList());
        }
        assertEquals(List.of(List.of(reason == null ? 71 : 69)), drain(s, Time.SECOND));
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        assertEquals(reason == null ? 2 : 0, io.zmux.TestBudgets.spent(s.shapingStats(), "cover"));
        if (reason == null) {
            assertEquals(List.of(EventKind.INJECTION_ACCEPTED, EventKind.INJECTION_CARRIER_COMPLETED),
                    events.stream().map(Event::kind).toList());
        } else {
            assertEquals(1, events.size());
            assertEquals(1, events.getFirst().requestId());
            assertEquals(EventKind.INJECTION_REJECTED, events.getFirst().kind());
            assertEquals(reason, events.getFirst().reason());
            if (change == ParkedChange.TIMER_REPLACE) {
                s.sendDatagram(null, 0, new byte[1300]);
                assertEquals(1, drain(s, Time.SECOND).size());
                assertEquals(2, events.get(1).requestId());
                assertEquals(EventKind.INJECTION_ACCEPTED, events.get(1).kind());
            }
        }
    }

    private static void nativeWrite(Session s, long now) throws Exception {
        s.setNow(now);
        s.sendDatagram(null, 0, new byte[200]);
        var tickets = new ArrayList<Datagrams.ChannelSent>();
        s.pollChannel(0, new ArrayList<>(), tickets, now);
        assertEquals(1, tickets.size());
        s.channelDone(tickets.getFirst(), io.zmux.carrier.CarrierChannel.Outcome.ACCEPTED, now);
    }

    @Test void partialSuffixProvesOnlyItsSizePrefixAndLeavesOnlyTheEnvelopeUnknown() {
        var s = session();
        var lane = s.pipes().get(0).out().lane(0);
        Poke.set(lane.st, "info", lane.st.info().withWriteOverhead(7));
        var policy = new Policy(v -> v.seq() == 0 ? new RecordPlan().maxLength(100).flush(true)
                : new RecordPlan().pad(8));
        install(s, policy, 20);
        reports(s, 3);
        var b = new Batch();
        assertTrue(s.pollTransmit(0, 0, b, 8192, NOW));
        assertEquals(71, b.bytes());
        assertEquals(17, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        s.writeDone(b, null, NOW);
        assertTrue(s.pollTransmit(0, 0, b, 8192, NOW));
        assertEquals(148, b.bytes());
        s.writeProgress(b, 1, NOW);
        assertEquals(1, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
        s.writeDone(b, 1, new java.io.IOException("partial carrier write"), NOW);
        assertEquals(1, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
        // The opaque envelope of the second write stays as an unresolved estimate; nothing remains reserved.
        assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
        assertEquals(7, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").unresolvedBytes());
        assertEquals(ShapingStats.Precision.UNAVAILABLE, s.shapingStats().precision());
    }

    @Test void terminalFlushBetweenMandatoryRecordsRequiresAnActualFollowingWrite() throws Exception {
        for (int scenario = 0; scenario < 4; scenario++) {
            var s = session();
            var lane = s.pipes().get(0).out().lane(0);
            var info = lane.st.info().withMaxRecord(8192).withWriteOverhead(7);
            Poke.set(lane.st, "info", info);
            boolean delayed = scenario == 3;
            var policy = new Policy(v -> new RecordPlan().flush(v.seq() == 0)
                    .delayNanos(delayed && v.seq() == 1 ? Time.MICROSECOND : 0));
            install(s, policy, scenario == 1 ? 6 : 7);
            int count = scenario == 0 ? 1 : 2;
            for (int i = 0; i < count; i++) s.sendDatagram(null, 0, new byte[5000]);
            var writes = drain(s, NOW);
            assertEquals(scenario == 2 ? 2 : 1, writes.size());
            assertEquals(scenario == 1 ? 2 : 1, writes.getFirst().size());
            if (delayed) assertEquals(1, drain(s, NOW + Time.MICROSECOND).size());
            assertEquals(scenario == 2 ? 1 : 0, s.shapingStats().recordSplits());
            assertEquals(scenario == 1 ? 1 : 0, s.shapingStats().recordSplitRejectedOverheadLimit());
            assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").consumedBytes());
            assertEquals(0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").reservedBytes());
            assertEquals(scenario == 2 ? 7 : 0, io.zmux.TestBudgets.account(s.shapingStats(), "ongoing").unresolvedBytes());
        }
    }
}
