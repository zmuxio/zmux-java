package io.zmux;

import io.zmux.CacheHostSupport.HeldOpener;
import io.zmux.CacheHostSupport.HeldWriter;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.AuthorizationGenerationHostContract;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static io.zmux.CacheHostSupport.*;
import static io.zmux.SessionTestSupport.*;
import static io.zmux.hosttest.HostContract.*;

/** Exercises redial through the controller's public API. */
public final class RedialHostContractTest {
    private RedialHostContractTest() {}

    /** Runs one case; the interop peer calls it as well. */
    public static void execute(Map<String, Object> test) throws Exception {
        String id = string(test.get("id"));
        switch (id) {
            case "finish-only-after-confirmation" -> finishOnlyAfterConfirmation(test);
            case "close-then-late-dial-result" -> closeThenLateDialResult(test);
            case "generation-change-before-claim" -> AuthorizationGenerationHostContract.execute(test);
            case "cancelled-attempt-late-success-reply" -> CancelledAttemptLateReplyTest.execute(test);
            default -> throw new IllegalArgumentException("Java has no host action adapter for redial/" + id);
        }
    }

    /** A session whose send direction is carried by member S and its receive direction by member R. */
    static final class Split implements AutoCloseable {
        final ManualClock clock = ManualClock.host();
        final EventLoops loops = EventLoops.create(2);
        final SessionTestSupport.Fixture fixture;
        final MemberId send;
        final PipeId sendPipe;

        Split() throws Exception {
            SessionTestSupport.Fixture opened = null;
            try {
                opened = new SessionTestSupport.Fixture(configBuilder(loops, 4).clockDomain(clock.domain()).noMaxIdleTimeout()
                        .resumeTimeout(Duration.ofMinutes(2)).build());
                var sent = add(opened, new MemberSpec("send", SEND));
                send = sent.member();
                sendPipe = sent.pipes().getFirst();
                add(opened, new MemberSpec("receive", RECEIVE));
                abortBootstrap(opened.client, () -> null);
            } catch (Exception | Error failure) {
                if (opened != null) opened.close();
                loops.close();
                throw failure;
            }
            fixture = opened;
        }

        /**
         * Aborts pipe 0 and waits until it covers nothing. Its retirement may come first: the peer can acknowledge the
         * PIPE_ABANDON at once, when the end of the carrier reaches it in the same round, and a retired pipe is no longer
         * listed. afterAbort runs between the abort and the wait.
         */
        static void abortBootstrap(ZmuxSession client, java.util.concurrent.Callable<?> afterAbort) throws Exception {
            client.pipes().stream().filter(pipe -> pipe.id().equals(PipeId.BOOTSTRAP)).findFirst().orElseThrow().abort();
            afterAbort.call();
            awaitCapacity(client, capacity -> capacity.members().stream().noneMatch(member ->
                    member.pipes().contains(PipeId.BOOTSTRAP) && member.covered() != Directions.NONE));
        }

        ZmuxSession session() { return fixture.client; }

        ZmuxPipe sendPipe() throws IOException {
            return session().pipes().stream().filter(pipe -> pipe.id().equals(sendPipe)).findFirst().orElseThrow();
        }

        @Override public void close() throws IOException {
            try { fixture.close(); }
            finally { loops.close(); }
        }
    }

    private static SessionController controller(Split split, SessionController.Candidate... candidates) {
        return new SessionController(SessionController.Options.of(UUID.randomUUID().toString(), List.of(candidates))
                .withLimits(SessionController.Limits.DEFAULT.withAttemptTimeout(Duration.ofMinutes(1)))
                .withClockDomain(split.clock.domain()));
    }

    private static SessionController.Candidate candidate(String id, List<AttachmentSpec> layout, CarrierOpener opener) {
        return new SessionController.Candidate(id, id, CarrierKind.STREAMING, "", 0, false, false, layout, opener);
    }

    private static final CarrierOpener UNUSED = (scope, request) -> { throw new AssertionError("the member is already attached"); };

    /** The redial observations of a session, as the contract's {@code RedialCalled} and {@code RedialFinished}. */
    static final class Observations {
        private final ZmuxSession session;
        private final List<SessionEvent> seen = new ArrayList<>();
        private final Map<Long, String> aliases = new LinkedHashMap<>();

        Observations(ZmuxSession session) { this.session = session; }

        /** Reads what the session has committed so far; an empty queue is declared after a short bounded wait. */
        void drain() throws Exception {
            awaitOwners(session);
            for (;;) {
                try {
                    var event = session.nextEvent(Duration.ofMillis(100));
                    if (event instanceof SessionEvent.AttemptStarted || event instanceof SessionEvent.AttemptEnded) seen.add(event);
                } catch (SocketTimeoutException empty) {
                    return;
                }
            }
        }

        /** Waits until an observation of the given type has been committed. */
        void await(Class<? extends SessionEvent> type) throws Exception {
            while (seen.stream().noneMatch(type::isInstance)) {
                var event = session.nextEvent(GUARD);
                if (event instanceof SessionEvent.AttemptStarted || event instanceof SessionEvent.AttemptEnded) seen.add(event);
            }
        }

        private String alias(long attempt) { return aliases.computeIfAbsent(attempt, id -> String.valueOf((char) ('a' + aliases.size()))); }

        List<Map<String, Object>> events(Map<PipeId, String> pipes) {
            var log = new ArrayList<Map<String, Object>>();
            for (var event : seen) {
                var entry = new LinkedHashMap<String, Object>();
                if (event instanceof SessionEvent.AttemptStarted started) {
                    entry.put("name", "RedialCalled");
                    entry.put("attempt", alias(started.attempt().id()));
                    entry.put("cause", switch (started.attempt().cause()) {
                        case REPLACE -> "replace_pipes";
                        default -> started.attempt().cause().name().toLowerCase(Locale.ROOT);
                    });
                } else if (event instanceof SessionEvent.AttemptEnded ended) {
                    entry.put("name", "RedialFinished");
                    entry.put("attempt", alias(ended.attempt().id()));
                    entry.put("outcome", ended.attempt().disposition().name().toLowerCase(Locale.ROOT));
                    entry.put("pipe_ids", ended.attempt().pipes().stream().map(pipes::get).toList());
                }
                log.add(entry);
            }
            return log;
        }

        List<SessionEvent.AttemptEnded> ended() {
            return seen.stream().filter(SessionEvent.AttemptEnded.class::isInstance).map(SessionEvent.AttemptEnded.class::cast).toList();
        }
    }

    private static void finishOnlyAfterConfirmation(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require(list(setup.get("need")).equals(List.of("send")) && Boolean.TRUE.equals(setup.get("managed_session"))
                && list(setup.get("watch")).equals(List.of("RedialCalled", "RedialFinished")), "unsupported redial setup");
        try (var split = new Split()) {
            var hook = new HeldOpener();
            var route = candidate("route", SEND, hook);
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var confirm = new HeldWriter(pair[0].writer(), 1);
            var carrier = PipeIo.of(pair[0].reader(), confirm);
            var target = new SessionTarget(1, List.of(new SessionTarget.Group("g", List.of(
                    SessionTarget.Quota.builder("send").count(1).directions(Directions.SEND).candidates(List.of("route")).build(),
                    SessionTarget.Quota.builder("receive").count(1).directions(Directions.RECEIVE).candidates(List.of("receive")).build()),
                    SessionTarget.Rotation.NONE)), List.of(new SessionTarget.Replacement("replace", Set.of(split.send), 0, List.of())));
            var session = split.session();
            var observed = new Observations(session);
            var pipes = new LinkedHashMap<PipeId, String>();
            try (var controller = controller(split, route, candidate("send", SEND, UNUSED), candidate("receive", RECEIVE, UNUSED))) {
                SessionControl control = null;
                try {
                    boolean replied = false;
                    for (Object raw : list(test.get("steps"))) {
                        var step = object(raw);
                        String target0 = (String) step.get("target");
                        switch (string(step.get("op"))) {
                            case "call" -> {
                                require("session".equals(target0) && "replace_pipes".equals(step.get("action")), "unexpected session action");
                                control = controller.manage(session, target);
                            }
                            case "carrier" -> {
                                switch (string(step.get("action"))) {
                                    case "return_carrier" -> {
                                        require("dial_hook".equals(target0) && "p".equals(object(step.get("args")).get("id")), "unexpected carrier ID");
                                        split.fixture.listener.adapter().handle(pair[1], JoinHint.inBand(null));
                                        hook.release(carrier);
                                    }
                                    case "join_reply_ok" -> {
                                        require("p".equals(target0), "unexpected Reply carrier");
                                        replied = true;
                                    }
                                    case "confirm_peer_attachment" -> {
                                        require("p".equals(target0), "unexpected Confirm carrier");
                                        confirm.release();
                                    }
                                    default -> throw new IllegalArgumentException("unsupported carrier action");
                                }
                            }
                            case "barrier" -> {
                                require("quiesce".equals(step.get("action")), "unexpected barrier");
                                get(hook.entered);
                                observed.await(SessionEvent.AttemptStarted.class);
                                if (replied) get(confirm.requested());
                                awaitOwners(session);
                            }
                            case "expect" -> {
                                require("session".equals(target0), "unexpected observation target");
                                var wanted = object(step.get("values"));
                                if (list(wanted.get("events")).size() == 2) observed.await(SessionEvent.AttemptEnded.class);
                                observed.drain();
                                observed.ended().forEach(ended -> ended.attempt().pipes().forEach(pipe -> pipes.put(pipe, "p")));
                                compare(wanted, Map.of("events", observed.events(pipes)));
                            }
                            default -> throw new IllegalArgumentException("unsupported redial step");
                        }
                    }
                } finally {
                    hook.fail(new IOException("fixture finished"));
                    confirm.release();
                    if (control != null) control.close();
                }
            }
        }
    }

    private static void closeThenLateDialResult(Map<String, Object> test) throws Exception {
        var setup = object(test.get("setup"));
        require(list(setup.get("need")).equals(List.of("send")) && Boolean.TRUE.equals(setup.get("hold_dial_hook")),
                "fixture requires a held send recovery");
        try (var split = new Split()) {
            var hook = new HeldOpener();
            var late = new DiscardProbe();
            var session = split.session();
            var completions = new AtomicLong();
            CapacityChange change = null;
            CompletableFuture<Attempt.Result> completed = null;
            boolean closing = false, returning = false;
            try {
                for (Object raw : list(test.get("steps"))) {
                    var step = object(raw);
                    String target = (String) step.get("target");
                    switch (string(step.get("op"))) {
                        case "carrier" -> {
                            switch (string(step.get("action"))) {
                                case "transport_failure" -> {
                                    require("initial".equals(target), "unexpected failing carrier");
                                    split.sendPipe().abort();
                                    awaitCapacity(session, capacity -> capacity.covered() == Directions.RECEIVE);
                                    change = change(session, new MemberSpec("recover", SEND), Set.of());
                                    var attempt = change.startMember(0, hook);
                                    completed = attempt.completion().thenApply(result -> {
                                        completions.incrementAndGet();
                                        return result;
                                    });
                                }
                                case "return_carrier" -> {
                                    require("dial_hook".equals(target) && "late".equals(object(step.get("args")).get("id")),
                                            "unexpected late carrier");
                                    returning = true;
                                    hook.release(late.carrier());
                                }
                                default -> throw new IllegalArgumentException("unsupported carrier action");
                            }
                        }
                        case "call" -> {
                            require("session".equals(target) && "close".equals(step.get("action")), "unexpected session action");
                            closing = true;
                            session.close();
                        }
                        case "barrier" -> {
                            require("quiesce".equals(step.get("action")), "unexpected barrier");
                            get(hook.entered);
                            if (closing) get(completed);
                            if (returning) late.awaitDiscard();
                        }
                        case "expect" -> {
                            var actual = new LinkedHashMap<String, Object>();
                            if ("session".equals(target)) {
                                var result = completed.getNow(null);
                                actual.put("attempts_completed", completions.get());
                                actual.put("last_outcome", result == null ? null : result.disposition().name().toLowerCase(Locale.ROOT));
                            } else {
                                require("late".equals(target), "unexpected observation target");
                                actual.put("closes", late.closes());
                                actual.put("joins", late.writes());
                            }
                            compare(object(step.get("values")), actual);
                        }
                        default -> throw new IllegalArgumentException("unsupported redial step");
                    }
                }
            } finally {
                hook.fail(new IOException("fixture finished"));
                if (change != null) change.close();
            }
        }
    }
}
