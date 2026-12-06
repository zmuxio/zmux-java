package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.internal.core.CoreProbe;
import io.zmux.testutil.Watchdog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A batch's deadline is its verdict, judged after the input already received: a batch committable then is committed as
 * a commit would, any other rolls back; nothing else expires a batch by reading the clock.
 */
@Timeout(60)
class CapacityDeadlineEventTimeTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());

    private static ZmuxConfig config(EventLoops loops) {
        return ZmuxConfig.builder().eventLoops(loops)
                .sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(2)))
                .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noMaxIdleTimeout()
                .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build();
    }

    private static ChangeRequest grow(ZmuxSession session) throws Exception {
        var capacity = session.capacity();
        return new ChangeRequest(capacity.policyRevision(), capacity.observed(), Duration.ofMinutes(1),
                List.of(new MemberSpec("late", List.of(DUPLEX))), Set.of(), 0);
    }

    /**
     * The acceptor writes on pipe 0 just before the joiner's Confirm, as its own traffic there may: forced, so that
     * every run has a write of the acceptor on pipe 0 ahead of the acknowledgement that attaches the joined pipe.
     * {@code written} completes at the acceptor's next write there.
     */
    private static void acceptorWritesBeforeConfirm(ZmuxSession acceptor, CompletableFuture<Void> written) throws Exception {
        acceptor.run(op -> { CoreProbe.ackNow(acceptor.core); return null; });
        written.get(20, TimeUnit.SECONDS);
    }

    private static void passDeadline(ZmuxSession session, ChangeRequest request) throws Exception {
        session.driver.loop().advanceTimersForTests(request.timeout().toNanos()).get(20, TimeUnit.SECONDS);
        CloseLingerTest.afterRound(session);
    }

    @Test void aBatchReadyBeforeItsDeadlineCommitsAtTheVerdict() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops))) {
            var session = fixture.client;
            var request = grow(session);
            try (var change = session.beginChange(request)) {
                var attempt = change.startMember(0, SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io));
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                // Nobody commits before the deadline: its verdict does.
                passDeadline(session, request);
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
                assertEquals(2, session.capacity().members().size());
            }
        }
    }

    @Test void aBatchNotReadyByItsDeadlineRollsBack() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops))) {
            var session = fixture.client;
            var request = grow(session);
            var release = new CompletableFuture<Void>();
            try (var change = session.beginChange(request)) {
                var attempt = change.startMember(0, (setup, open) -> {
                    release.join();
                    return new CarrierOpener.Opened(List.of());
                });
                try {
                    passDeadline(session, request);
                    assertEquals(CapacityChange.Status.EXPIRED, change.commit().status());
                    assertEquals(Attempt.Disposition.DEADLINE, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                } finally {
                    release.complete(null);
                }
            }
        }
    }

    /**
     * An opener that returned a refusal before the deadline keeps it: the batch's verdict, running between the return
     * and the worker's report, does not turn it into a deadline, and the opener's error stays.
     */
    @Test void anOpenerRefusalBeforeTheVerdictKeepsItsReason() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops))) {
            var session = fixture.client;
            var request = grow(session);
            var refusal = new java.io.IOException("dial refused");
            var returned = new CompletableFuture<Void>();
            var report = new CountDownLatch(1);
            session.afterOpenerReturned = () -> {
                returned.complete(null);
                try { report.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            };
            try (var change = session.beginChange(request)) {
                var attempt = change.startMember(0, (setup, open) -> new CarrierOpener.Opened(List.of(), refusal));
                try {
                    returned.get(20, TimeUnit.SECONDS);
                    // The opener returned; its report has not reached the owner when the verdict runs.
                    passDeadline(session, request);
                } finally {
                    report.countDown();
                }
                var result = attempt.completion().get(20, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.DIAL_FAILED, result.disposition());
                assertSame(refusal, result.error());
                assertEquals(CapacityChange.Status.EXPIRED, change.commit().status());
            }
        }
    }

    @Test void aJoinTheSessionConfirmedBeforeTheDeadlineCommitsThoughItsWorkerReportsLate() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops))) {
            var session = fixture.client;
            var request = grow(session);
            try (var change = session.beginChange(request)) {
                var confirmed = new CompletableFuture<Void>();
                var report = new CountDownLatch(1);
                session.beforeConfirmedReport = () -> {
                    confirmed.complete(null);
                    try { report.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                var attempt = change.startMember(0, SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io));
                try {
                    confirmed.get(20, TimeUnit.SECONDS);
                    // The session holds the member complete before the deadline; the worker has not reported it.
                    SessionTestSupport.awaitCapacity(session, view -> view.members().size() == 2
                            && view.members().stream().allMatch(member -> member.complete()));
                    // Jumping a minute also passes the stall suspicion of any frame unacknowledged or write
                    // incomplete, which comes before the verdict (below): the jump starts with both ends quiet.
                    awaitAcknowledged(session);
                    passDeadline(session, request);
                } finally {
                    report.countDown();
                }
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
            }
        }
    }

    /** Waits until no pipe of this session has an unacknowledged frame or an incomplete carrier write. */
    private static void awaitAcknowledged(ZmuxSession session) throws Exception {
        long deadline = Watchdog.deadline();
        while ((boolean) session.run(op -> CoreProbe.anyStallPending(session.core))) {
            Watchdog.remaining(deadline, "the acknowledgements", () -> "unacknowledged frames");
            // The peer acknowledges within its ack delay; poll at a millisecond rather than every owner round.
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    /**
     * Passing the deadline passes the ack-stall suspicion of a joined pipe whose frame is unacknowledged: that is
     * earlier, so the member no longer serves at the verdict, which rolls the batch back.
     */
    @Test void aJoinedPipeSuspectedBeforeTheVerdictLeavesTheBatchUncommittable() throws Exception {
        try (var loops = EventLoops.create(1); var acceptorLoops = EventLoops.create(1);
             var fixture = new SessionTestSupport.Fixture(config(loops), config(acceptorLoops), MemoryPipe.pair(Framing.BYTE_STREAM))) {
            var session = fixture.client;
            var request = grow(session);
            try (var change = session.beginChange(request)) {
                var confirmed = new CompletableFuture<Void>();
                var report = new CountDownLatch(1);
                session.beforeConfirmedReport = () -> {
                    confirmed.complete(null);
                    try { report.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                var attempt = change.startMember(0, SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io));
                var acceptorHeld = new CountDownLatch(1);
                try {
                    confirmed.get(20, TimeUnit.SECONDS);
                    long joined = SessionTestSupport.awaitCapacity(session, view -> view.members().size() == 2
                            && view.members().stream().allMatch(member -> member.complete()))
                            .members().get(1).pipes().getFirst().value();
                    // The acceptor's owner is held: nothing it would acknowledge reaches the joiner.
                    var holding = new CompletableFuture<Void>();
                    fixture.server.driver.loop().execute(() -> {
                        holding.complete(null);
                        try { acceptorHeld.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    });
                    holding.get(20, TimeUnit.SECONDS);
                    session.run(op -> { CoreProbe.ping(session.core, joined); return null; });
                    long deadline = Watchdog.deadline();
                    while (!(boolean) session.run(op -> CoreProbe.unacked(session.core, joined))) {
                        Watchdog.remaining(deadline, "the joined pipe's PIPE_PING", () -> "not sent");
                        java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                    }
                    passDeadline(session, request);
                } finally {
                    acceptorHeld.countDown();
                    report.countDown();
                }
                assertEquals(Attempt.Disposition.DEADLINE, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.EXPIRED, change.commit().status());
            }
        }
    }

    @Test void aRecoveryTheSessionConfirmedBeforeTheDeadlineIsAdoptedWithAnAlternativeStillPending() throws Exception {
        var ends = new java.util.concurrent.LinkedBlockingQueue<Attempt.Disposition>();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).resumeTimeout(Duration.ofMinutes(2)).tracer(new Tracer() {
                    @Override public void event(SessionId session, SessionEvent event) {
                        if (event instanceof SessionEvent.AttemptEnded ended) ends.add(ended.attempt().disposition());
                    }
                }).noMaxIdleTimeout()
                        .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build())) {
            var session = fixture.client;
            var release = new CompletableFuture<Void>();
            var opened = new java.util.concurrent.atomic.AtomicBoolean();
            var winner = new SessionController.Candidate("winner", "winner", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        if (!opened.compareAndSet(false, true)) {
                            release.join();
                            return new CarrierOpener.Opened(List.of());
                        }
                        return SessionTestSupport.memoryOpener(fixture.listener, (spec, io) -> io).open(setup, request);
                    });
            var alternateEntered = new CompletableFuture<Void>();
            var alternate = new SessionController.Candidate("alternate", "alternate", CarrierKind.STREAMING, "", 1, false, false,
                    List.of(DUPLEX), (setup, request) -> {
                        alternateEntered.complete(null);
                        release.join();
                        return new CarrierOpener.Opened(List.of());
                    });
            var quota = SessionTarget.Quota.builder("recovery").count(1).directions(Directions.BOTH)
                    .candidates(List.of(winner.id(), alternate.id())).build();
            var target = new SessionTarget(1, List.of(new SessionTarget.Group("recovery", List.of(quota), SessionTarget.Rotation.NONE)), List.of());
            Duration bound = Duration.ofSeconds(30);
            var options = SessionController.Options.of(java.util.UUID.randomUUID().toString(), List.of(winner, alternate))
                    .withLimits(SessionController.Limits.DEFAULT.withAttemptTimeout(bound));
            var confirmed = new CompletableFuture<Void>();
            var report = new CountDownLatch(1);
            session.beforeConfirmedReport = () -> {
                confirmed.complete(null);
                try { report.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            };
            session.pipes().getFirst().abort();
            SessionTestSupport.awaitCapacity(session, capacity -> capacity.covered() == Directions.NONE);
            try (var controller = new SessionController(options); var control = controller.manage(session, target)) {
                try {
                    alternateEntered.get(20, TimeUnit.SECONDS);
                    confirmed.get(20, TimeUnit.SECONDS);
                    SessionTestSupport.awaitCapacity(session, capacity -> capacity.covered() == Directions.BOTH);
                    // Both alternatives' deadlines pass: the winner's worker has not reported, the alternate still opens.
                    session.driver.loop().advanceTimersForTests(Duration.ofMinutes(3).toNanos()).get(20, TimeUnit.SECONDS);
                    CloseLingerTest.afterRound(session);
                    report.countDown();
                    // The winner ends confirmed; the alternate still opening ends at its own verdict or as unneeded.
                    var seen = new java.util.ArrayList<Attempt.Disposition>();
                    for (int i = 0; i < 2; i++) seen.add(ends.poll(20, TimeUnit.SECONDS));
                    assertTrue(seen.contains(Attempt.Disposition.CONFIRMED), () -> "the verdict rolled back a recovery confirmed in time: " + seen);
                    assertEquals(Directions.BOTH, session.capacity().covered());
                } finally {
                    report.countDown();
                    release.complete(null);
                    control.release();
                }
            }
        }
    }

    @Test void theBatchVerdictAppliesTheAcknowledgementAlreadyArrivedFirst() throws Exception {
        verdictAppliesTheArrivedAcknowledgement(Duration.ofSeconds(1));
    }

    /** No lateness threshold: a verdict firing exactly at its deadline still reads the carriers first. */
    @Test void anOnTimeBatchVerdictAppliesTheAcknowledgementAlreadyArrivedFirst() throws Exception {
        verdictAppliesTheArrivedAcknowledgement(Duration.ZERO);
    }

    /**
     * The joiner's input is held from the acceptor's write carrying the PIPE_ACK that attaches the joined pipe: the
     * acknowledgement arrives before the deadline and stays unapplied until the verdict's own read. Held any
     * earlier, it would also hold what the acceptor wrote before it on pipe 0, which the acknowledgement follows:
     * a memory carrier reports a write once its reader took it, so that write would never complete, and the
     * acknowledgement would stay in the acceptor until after the verdict.
     */
    private static void verdictAppliesTheArrivedAcknowledgement(Duration late) throws Exception {
        // Each end has its own clock: the acceptor's acknowledgement delay can end without the joiner's timers
        // moving.
        var clock = new SpliceHooksTest.ManualClock();
        var acceptorClock = new SpliceHooksTest.ManualClock();
        var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
        var acceptorPipe0 = pair[1].writer();
        var acknowledged = new CompletableFuture<Void>();
        var acceptor = new CompletableFuture<ZmuxSession>();
        var holding = new java.util.concurrent.atomic.AtomicReference<io.zmux.internal.loop.SessionHost>();
        var nextWrite = new java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>>();
        pair[1] = pair[1].withHalves(pair[1].reader(), new io.zmux.carrier.PipeWriter() {
            @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                // On the acceptor's owner: the write that reports the joined pipe's bytes acknowledged.
                var held = holding.get();
                if (held != null && !acknowledged.isDone() && CoreProbe.joinedPipeAcked(acceptor.join().core)) {
                    io.zmux.internal.loop.SessionHost.holdArrivedForTests = held;
                    acceptorPipe0.write(batch, done);
                    acknowledged.complete(null);
                    return;
                }
                acceptorPipe0.write(batch, done);
                var observer = nextWrite.getAndSet(null);
                if (observer != null) observer.complete(null);
            }
            @Override public void close() { acceptorPipe0.close(); }
            @Override public void abort(Throwable cause) { acceptorPipe0.abort(cause); }
        });
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                eventTimeConfig(loops, clock), eventTimeConfig(loops, acceptorClock), pair)) {
            var session = fixture.client;
            acceptor.complete(fixture.server);
            var loop = session.driver.loop();
            var request = grow(session);
            var confirmWrite = new CompletableFuture<Runnable>();
            var confirmRead = new CompletableFuture<Void>();
            CarrierOpener opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, carrier) -> {
                var lower = carrier.writer();
                return carrier.withHalves(carrier.reader(), new io.zmux.carrier.PipeWriter() {
                    int writes;
                    @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                        if (++writes != 2) {
                            lower.write(batch, done);
                            return;
                        }
                        // The joiner's Confirm goes out when the test says so.
                        confirmWrite.complete(() -> lower.write(batch, new Completion() {
                            @Override public void completed() { done.completed(); confirmRead.complete(null); }
                            @Override public void failed(Throwable cause) { done.failed(cause); confirmRead.completeExceptionally(cause); }
                        }));
                    }
                    @Override public void close() { lower.close(); }
                    @Override public void abort(Throwable cause) { lower.abort(cause); }
                });
            });
            var held = new CountDownLatch(1);
            var lead = Duration.ofNanos(1000);
            try (var change = session.beginChange(request)) {
                // Every timer of the joiner armed from here on is due at or after the batch deadline: only the
                // verdict can read the carriers when the deadline passes.
                clock.advance(request.timeout().minus(lead));
                var attempt = change.startMember(0, opener);
                try {
                    var sendConfirm = confirmWrite.get(20, TimeUnit.SECONDS);
                    var written = new CompletableFuture<Void>();
                    nextWrite.set(written);
                    acceptorWritesBeforeConfirm(fixture.server, written);
                    holding.set(loop);
                    loop.execute(sendConfirm);
                    confirmRead.get(20, TimeUnit.SECONDS);
                    // The acceptor's rounds alone do not bound when it acknowledges the Confirm: the acknowledgement
                    // may wait out its delay, which ends only as the acceptor's clock moves.
                    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    long delay = (long) fixture.server.run(op -> CoreProbe.ackDelay(fixture.server.core));
                    while (!acknowledged.isDone()) {
                        if (System.nanoTime() > end) throw new AssertionError("the acceptor never acknowledged the Confirm");
                        CloseLingerTest.afterRound(fixture.server);
                        if (!acknowledged.isDone()) acceptorClock.advance(Duration.ofNanos(delay));
                    }
                    var stalled = new CompletableFuture<Void>();
                    loop.execute(() -> {
                        stalled.complete(null);
                        try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    });
                    stalled.get(20, TimeUnit.SECONDS);
                    // The deadline passes with the acknowledgement in the carrier, still held: only the verdict's own
                    // read of the arrived input applies it.
                    clock.advance(lead.plus(late));
                    held.countDown();
                    change.done().get(20, TimeUnit.SECONDS);
                } finally {
                    io.zmux.internal.loop.SessionHost.holdArrivedForTests = null;
                    held.countDown();
                }
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
            }
        }
    }

    private static ZmuxConfig eventTimeConfig(EventLoops loops, SpliceHooksTest.ManualClock clock) {
        return ZmuxConfig.builder().eventLoops(loops).clockDomain(clock.domain())
                .sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(2)))
                .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noMaxIdleTimeout()
                .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build();
    }

    @Test void aStartRefusedBeforeTheVerdictKeepsItsDialAfterThoughTheWorkerResumesAfterIt() throws Exception {
        var clock = new SpliceHooksTest.ManualClock();
        var domain = SessionControllerTest.domain(clock);
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).clockDomain(domain).build())) {
            CarrierOpener opener = (setup, request) -> { throw new AssertionError("a refused start opens nothing"); };
            var candidate = new SessionController.Candidate("later", "later", CarrierKind.STREAMING, "", 0, false, false,
                    List.of(DUPLEX), opener);
            var options = SessionController.Options.of("refused-start", List.of(candidate)).withClockDomain(domain);
            try (var controller = new SessionController(options)) {
                var session = fixture.client;
                var snapshot = session.capacity();
                var timeout = Duration.ofSeconds(10);
                var request = new ChangeRequest(snapshot.policyRevision(), snapshot.observed(), timeout,
                        List.of(candidate.member()), Set.of(), 0);
                var gate = new java.util.concurrent.atomic.AtomicLong();
                var refused = new CompletableFuture<Void>();
                var resume = new CountDownLatch(1);
                session.afterStartRefused = () -> {
                    refused.complete(null);
                    try { resume.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                var admitted = CapacityChange.begin(session, request, controller.new Owner(), candidate, false, gate::get, null, null);
                try (var change = admitted.change()) {
                    Attempt attempt;
                    long retryAt = io.zmux.internal.core.Time.add(clock.now(), Duration.ofMinutes(1).toNanos());
                    try {
                        // The host's dial-after refuses the start on the owner, before the deadline.
                        gate.set(retryAt);
                        attempt = change.startControllerMember(0, opener, null, Attempt.Cause.GROWTH);
                        refused.get(20, TimeUnit.SECONDS);
                        // The worker resumes only after the deadline passed and its verdict ran.
                        clock.advance(timeout.plusSeconds(1));
                        change.done().get(20, TimeUnit.SECONDS);
                    } finally {
                        resume.countDown();
                    }
                    var result = attempt.completion().get(20, TimeUnit.SECONDS);
                    assertEquals(Attempt.Disposition.DIAL_AFTER, result.disposition(), () -> "the refusal lost its reason: " + result);
                    assertEquals(retryAt, assertInstanceOf(DialAfterException.class, result.error()).retryAt());
                }
            }
        }
    }

    @Test void aFailureAppliedAfterTheVerdictIsAttributedToTheDeadline() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops))) {
            var session = fixture.client;
            var request = grow(session);
            var release = new CompletableFuture<Void>();
            var failure = new java.io.IOException("dial failed after the verdict");
            try (var change = session.beginChange(request)) {
                var attempt = change.startMember(0, (setup, open) -> {
                    release.join();
                    return new CarrierOpener.Opened(List.of(), failure);
                });
                try {
                    passDeadline(session, request);
                    assertEquals(CapacityChange.Status.EXPIRED, change.commit().status());
                } finally {
                    release.complete(null);
                }
                var result = attempt.completion().get(20, TimeUnit.SECONDS);
                assertEquals(Attempt.Disposition.DEADLINE, result.disposition());
                assertNotSame(failure, result.error());
            }
        }
    }
}
