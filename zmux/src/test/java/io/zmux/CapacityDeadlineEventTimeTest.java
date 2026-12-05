package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
                    passDeadline(session, request);
                } finally {
                    report.countDown();
                }
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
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
        var clock = new SpliceHooksTest.ManualClock();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(ZmuxConfig.builder().eventLoops(loops)
                .clockDomain(clock.domain())
                .sessionPolicy(SessionPolicy.defaults().withLimits(CapacityLimits.defaults().withSteadyAttachments(2)))
                .pipeAuth(PipeAuth.psk(new byte[32]).withEndToEnd()).noMaxIdleTimeout()
                .liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build()).build())) {
            var session = fixture.client;
            var loop = session.driver.loop();
            var request = grow(session);
            var confirmRead = new CompletableFuture<Void>();
            // From the joiner's Confirm on, what reaches the client's carriers (the peer's acknowledgement that
            // attaches the pipe) arrives and stays unapplied.
            CarrierOpener opener = SessionTestSupport.memoryOpener(fixture.listener, (spec, carrier) -> {
                var lower = carrier.writer();
                return carrier.withHalves(carrier.reader(), new io.zmux.carrier.PipeWriter() {
                    int writes;
                    @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion done) {
                        if (++writes != 2) {
                            lower.write(batch, done);
                            return;
                        }
                        io.zmux.internal.loop.SessionHost.holdArrivedForTests = loop;
                        lower.write(batch, new Completion() {
                            @Override public void completed() { done.completed(); confirmRead.complete(null); }
                            @Override public void failed(Throwable cause) { done.failed(cause); confirmRead.completeExceptionally(cause); }
                        });
                    }
                    @Override public void close() { lower.close(); }
                    @Override public void abort(Throwable cause) { lower.abort(cause); }
                });
            });
            var held = new CountDownLatch(1);
            try (var change = session.beginChange(request)) {
                var attempt = change.startMember(0, opener);
                try {
                    confirmRead.get(20, TimeUnit.SECONDS);
                    // The peer has read the Confirm; its next rounds send the acknowledgement.
                    CloseLingerTest.afterRound(fixture.server);
                    CloseLingerTest.afterRound(fixture.server);
                    var stalled = new CompletableFuture<Void>();
                    loop.execute(() -> {
                        stalled.complete(null);
                        try { held.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    });
                    stalled.get(20, TimeUnit.SECONDS);
                    io.zmux.internal.loop.SessionHost.holdArrivedForTests = null;
                    // The deadline passes with the acknowledgement in the carrier; the verdict runs in this round.
                    clock.advance(request.timeout().plusSeconds(1));
                } finally {
                    io.zmux.internal.loop.SessionHost.holdArrivedForTests = null;
                    held.countDown();
                }
                assertEquals(Attempt.Disposition.CONFIRMED, attempt.completion().get(20, TimeUnit.SECONDS).disposition());
                assertEquals(CapacityChange.Status.COMMITTED, change.commit().status());
            }
        }
    }
}
