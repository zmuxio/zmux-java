package io.zmux.control;

import io.zmux.CarrierKind;
import io.zmux.Directions;
import io.zmux.JoinHint;
import io.zmux.ManualClock;
import io.zmux.PipeId;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxSession;

import io.zmux.control.CacheHostSupport.CountedWriter;
import io.zmux.control.CacheHostSupport.HeldOpener;
import io.zmux.control.CacheHostSupport.HeldReader;
import io.zmux.control.RedialHostContractTest.Observations;
import io.zmux.control.RedialHostContractTest.Split;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.hosttest.HostContract;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

import static io.zmux.control.CacheHostSupport.*;
import static io.zmux.control.ControllerHostSupport.awaitDomain;
import static io.zmux.control.ControllerHostSupport.occupancy;
import static io.zmux.SessionTestSupport.*;
import static io.zmux.hosttest.HostContract.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Reply of a cancelled attempt: a managed send recovery hands its carrier to the
 * Join owner, the binding is revoked, and only then the carrier's Reply is read. A valid Reply reports its handshake to the
 * cache once and commits nothing to the session; the attempt keeps its outcome. One that does not verify, or never comes,
 * credits nothing.
 */
final class CancelledAttemptLateReplyTest {
    private static final String KEY = "k";
    private static final CarrierCache.Key CACHE_KEY = new CarrierCache.Key(KEY, CarrierKind.STREAMING, "");

    /** Every recovery draw takes the full nominal wait. */
    private static java.util.function.DoubleSupplier fullDraw() {
        return () -> 1;
    }

    /** A recovery of controller A whose carrier is handed to the Join owner with its Reply held, then taken over by B. */
    static final class Scenario implements AutoCloseable {
        final Split split;
        final CarrierCache cache;
        final HeldOpener hook = new HeldOpener();
        final HeldReader reply;
        final CountedWriter writer;
        final SessionController a, b;
        final Observations observed;
        final int carriers;
        final Duration cadence;
        private final PipeIo peer;
        private final PipeIo carrier;
        private SessionControl control, next;

        Scenario(UnaryOperator<byte[]> edit) throws Exception {
            split = new Split();
            try {
                var clock = split.clock.domain();
                cache = new CarrierCache(CarrierCache.Config.DEFAULT, clock, fullDraw());
                // A failed recovery of the key leaves a live cadence, which a wrongful reset by the late Reply would clear.
                var demand = new Object();
                cache.recoveryDemand(CACHE_KEY, demand, true);
                try (var permit = cache.acquire(KEY, CarrierKind.STREAMING, "", true, () -> 0, Long.MAX_VALUE).attempt()) {
                    assertNotNull(permit);
                    assertTrue(permit.start());
                    permit.terminal(false, true, clock.now()).join();
                }
                split.clock.advance(Duration.ofSeconds(1).toNanos());
                cadence = cache.retryMetrics(KEY, CarrierKind.STREAMING, "").recoveryNominal();
                assertEquals(Duration.ofSeconds(1), cadence);

                var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
                peer = pair[1];
                reply = new HeldReader(pair[0].reader(), edit);
                writer = new CountedWriter(pair[0].writer());
                carrier = PipeIo.of(reply, writer).withCarrier(CarrierKind.STREAMING);
                var session = split.session();
                // Let pipe 0 retire while both directions can still carry its abandon and ACK. Otherwise it
                // can disappear between the member snapshots taken on either side of the late Reply.
                awaitCapacity(session, capacity -> capacity.members().stream()
                        .noneMatch(member -> member.pipes().contains(PipeId.BOOTSTRAP)),
                        () -> split.clock.advanceWithin(ManualClock.ACK_DELAY_NANOS));
                split.sendPipe().abort();
                awaitCapacity(session, capacity -> capacity.covered() == Directions.RECEIVE);
                // The aborted send pipe's carrier is released at once, but its protocol slot stays until the peer acknowledges its
                // abandon, and with no pipe left that can send nothing does: the slot ends with the repair. Only carriers are
                // counted here, as the receive member's one remains.
                awaitCapacity(session, capacity -> capacity.localCarriers() == 1);
                carriers = session.membership().capacity().localCarriers();
                var repair = Candidate.builder("repair", CarrierKind.STREAMING, hook).cacheKey(KEY).canStart(false).layout(SEND).build();
                a = new SessionController(SessionController.Options.builder("a-" + UUID.randomUUID(), List.of(repair))
                        .cache(cache).clockDomain(clock).build());
                // B holds its own start until the dial may begin, an hour away.
                b = new SessionController(SessionController.Options.builder("b-" + UUID.randomUUID(), List.of(repair))
                        .cache(cache).clockDomain(clock)
                        .dialAfter(Map.of("repair", clock.now() + Duration.ofHours(1).toNanos())).build());
                observed = new Observations(session);
            } catch (Exception | Error failure) {
                split.close();
                throw failure;
            }
        }

        ZmuxSession session() { return split.session(); }

        /** A maintains the missing send direction: its opener is called. */
        void maintain() throws Exception {
            control = a.manage(session(), SessionTarget.builder(0).build(), ManageOptions.DEFAULT);
            get(hook.entered);
            awaitOwners(session());
        }

        /** The host's opener returns the carrier; the peer has answered its Hello, and the Reply is held. */
        void returnCarrier() throws Exception {
            split.fixture.listener.adapter().handle(peer, JoinHint.inBand(null));
            hook.release(carrier);
            get(reply.arrived());
            awaitOwners(session());
        }

        /** B takes the binding over: the attempt of A is cancelled. */
        void revoke(long revision) throws Exception {
            next = b.takeOver(control, SessionTarget.builder(revision).build(), ManageOptions.DEFAULT);
            awaitOwners(session());
        }

        /** The held Reply reaches the session, and the carrier's end is awaited. */
        void deliver() throws Exception {
            reply.release();
            get(writer.ended());
            awaitCarrierRelease();
        }

        void awaitCarrierRelease() throws Exception {
            awaitDomain(a, domain -> occupancy(domain).domainCleanup() == 0 && occupancy(domain).domainOpeners() == 0);
            // Controller cleanup and the session's carrier lease both follow I/O release. The session
            // owner may still have to process the lease return after the controller is clear.
            awaitCapacity(session(), capacity -> capacity.localCarriers() == carriers);
        }

        Map<String, Object> cacheView() {
            var score = cache.score(KEY, CarrierKind.STREAMING, "");
            var metrics = cache.retryMetrics(KEY, CarrierKind.STREAMING, "");
            var view = new LinkedHashMap<String, Object>();
            view.put("successful_handshakes", score.attempts());
            view.put("candidate_failures", metrics.faults());
            view.put("recovery_resets", metrics.recoveryNominal().equals(cadence) ? 0L : 1L);
            return view;
        }

        Map<String, Object> attemptView() throws Exception {
            observed.drain();
            var ended = observed.ended();
            var view = new LinkedHashMap<String, Object>();
            view.put("completions", (long) ended.size());
            view.put("completed_attempts", (long) ended.size());
            view.put("outcome", ended.isEmpty() ? null : ended.getLast().attempt().disposition().name().toLowerCase(Locale.ROOT));
            return view;
        }

        Map<String, Object> sessionView() throws java.io.IOException {
            var capacity = session().membership().capacity();
            var view = new LinkedHashMap<String, Object>();
            view.put("new_covered_directions", capacity.covered().sends() ? List.of("send") : List.of());
            view.put("new_generation_reservations", (long) capacity.reserved());
            return view;
        }

        @Override public void close() throws java.io.IOException {
            hook.fail(new java.io.IOException("fixture finished"));
            reply.release();
            try {
                if (next != null) next.close();
                else if (control != null) control.close();
            } finally {
                try (a; b) {
                    split.close();
                }
            }
        }
    }

    /** Runs the contract case {@code cancelled-attempt-late-success-reply}; see {@link RedialHostContractTest}. */
    static void execute(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require("s".equals(setup.get("session")) && "a".equals(setup.get("binding")) && "A".equals(setup.get("controller"))
                && list(setup.get("controllers")).equals(List.of("A", "B")) && Boolean.TRUE.equals(setup.get("shared_clock"))
                && KEY.equals(setup.get("cache_key")) && Boolean.TRUE.equals(setup.get("hold_reply")), "unsupported late Reply setup");
        long revision = list(test.get("steps")).stream().map(HostContract::object).filter(step -> "take_over".equals(step.get("action")))
                .mapToLong(step -> integer(object(step.get("args")).get("initial_revision"))).findFirst().orElseThrow();
        try (var scenario = new Scenario(bytes -> bytes)) {
            boolean revoked = false, delivered = false;
            for (Object raw : list(test.get("steps"))) {
                var step = object(raw);
                String target = (String) step.get("target");
                switch (string(step.get("op"))) {
                    case "call" -> {
                        switch (string(step.get("action"))) {
                            case "maintain_missing_direction" -> {
                                require("a".equals(target) && "send".equals(object(step.get("args")).get("need")), "unexpected demand");
                                scenario.maintain();
                            }
                            // Java hands the host no handle on an attempt the controller started: the binding's revocation
                            // is what cancels it, and it is the takeover that the script performs next.
                            case "cancel" -> {
                                require("attempt".equals(target), "unexpected cancelled target");
                                scenario.revoke(revision);
                                revoked = true;
                            }
                            case "take_over" -> require(
                                    "B".equals(target) && "a".equals(object(step.get("args")).get("previous")) && revoked,
                                    "the takeover is the revocation that cancelled the attempt");
                            default -> throw new IllegalArgumentException("unsupported call");
                        }
                    }
                    case "carrier" -> {
                        switch (string(step.get("action"))) {
                            case "return_carrier" -> {
                                require("a".equals(target) && "p".equals(object(step.get("args")).get("id")), "unexpected carrier ID");
                                scenario.returnCarrier();
                            }
                            case "deliver_valid_join_reply" -> {
                                require("p".equals(target) && "h".equals(object(step.get("args")).get("observation")), "unexpected Reply");
                                scenario.deliver();
                                delivered = true;
                            }
                            // The observation is read once through the carrier: a repeat finds the carrier gone.
                            case "redeliver" -> require("feedback".equals(target) && delivered, "unexpected redelivery");
                            default -> throw new IllegalArgumentException("unsupported carrier action");
                        }
                    }
                    case "barrier" -> {
                        require("quiesce".equals(step.get("action")), "unexpected barrier");
                        awaitOwners(scenario.session());
                    }
                    case "expect" -> {
                        var actual = switch (target) {
                            case "attempt", "a" -> {
                                var view = new LinkedHashMap<>(scenario.attemptView());
                                view.putAll(scenario.cacheView());
                                yield view;
                            }
                            case "k" -> scenario.cacheView();
                            case "s" -> scenario.sessionView();
                            default -> throw new IllegalArgumentException("unexpected observation target");
                        };
                        compare(object(step.get("values")), actual);
                    }
                    default -> throw new IllegalArgumentException("unsupported redial step");
                }
            }
        }
    }

    @Test void aVerifiedReplyAfterCancellationCreditsTheHandshakeOnce() throws Exception {
        try (var scenario = new Scenario(bytes -> bytes)) {
            scenario.maintain();
            scenario.returnCarrier();
            var before = scenario.session().membership().capacity();
            scenario.revoke(1);
            assertEquals(0, scenario.cache.score(KEY, CarrierKind.STREAMING, "").attempts());
            assertEquals(0, scenario.writer.ends(), "the carrier is kept until its Reply is read");
            assertEquals("cancelled", scenario.attemptView().get("outcome"));
            assertEquals(Directions.RECEIVE, scenario.session().membership().capacity().covered());

            scenario.deliver();

            var cache = scenario.cacheView();
            assertEquals(1L, cache.get("successful_handshakes"));
            assertEquals(0L, cache.get("candidate_failures"));
            assertEquals(0L, cache.get("recovery_resets"));
            assertEquals(Map.of("completions", 1L, "completed_attempts", 1L, "outcome", "cancelled"), scenario.attemptView());
            var capacity = scenario.session().membership().capacity();
            assertEquals(Directions.RECEIVE, capacity.covered());
            assertEquals(0, capacity.reserved());
            assertEquals(before.members().size(), capacity.members().size());
            assertEquals(scenario.carriers, capacity.localCarriers());
            assertEquals(1, scenario.writer.ends());
        }
    }

    @Test void aReplyThatDoesNotVerifyCreditsNothing() throws Exception {
        try (var scenario = new Scenario(bytes -> {
            bytes[bytes.length - 1] ^= 1;
            return bytes;
        })) {
            scenario.maintain();
            scenario.returnCarrier();
            scenario.revoke(1);
            scenario.deliver();

            assertEquals(Map.of("successful_handshakes", 0L, "candidate_failures", 0L, "recovery_resets", 0L), scenario.cacheView());
            assertEquals(Map.of("new_covered_directions", List.of(), "new_generation_reservations", 0L), scenario.sessionView());
            assertEquals(scenario.carriers, scenario.session().membership().capacity().localCarriers());
        }
    }

    @Test void aReplyThatNeverComesEndsAtTheJoinDeadline() throws Exception {
        try (var scenario = new Scenario(bytes -> bytes)) {
            // Jumping to the Join deadline can age an in-flight write on the surviving receive pipe
            // past the peer's stall deadline. Keep that independent failure out of this test.
            var peer = scenario.split.fixture.server;
            peer.tuning().setLiveness(peer.tuning().liveness().toBuilder().noDeadTimeout().build());
            scenario.maintain();
            scenario.returnCarrier();
            scenario.revoke(1);
            assertEquals(0, scenario.writer.ends());
            assertEquals(scenario.carriers + 1, scenario.session().membership().capacity().localCarriers());

            long due = scenario.split.clock.domain().now() + ZmuxConfig.DEFAULT_JOIN_TIMEOUT.toNanos();
            advanceUntil(scenario.split.clock, due, scenario.writer.ended());
            scenario.awaitCarrierRelease();

            assertEquals(Map.of("successful_handshakes", 0L, "candidate_failures", 0L, "recovery_resets", 0L), scenario.cacheView());
            var capacity = scenario.session().membership().capacity();
            assertEquals(Directions.RECEIVE, capacity.covered());
            assertEquals(scenario.carriers, capacity.localCarriers());
            assertEquals(1, scenario.writer.ends());
        }
    }

    @Test void endingTheSessionEndsTheKeptCarrier() throws Exception {
        try (var scenario = new Scenario(bytes -> bytes)) {
            scenario.maintain();
            scenario.returnCarrier();
            scenario.revoke(1);
            assertEquals(0, scenario.writer.ends());

            scenario.session().abort(0, "");
            get(scenario.writer.ended());
            awaitDomain(scenario.a, domain -> occupancy(domain).domainCleanup() == 0);

            assertEquals(0, scenario.cache.score(KEY, CarrierKind.STREAMING, "").attempts());
            assertEquals(1, scenario.writer.ends());
        }
    }
}
