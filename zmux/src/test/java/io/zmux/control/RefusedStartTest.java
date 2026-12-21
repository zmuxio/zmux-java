package io.zmux.control;
import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ChangeRequest;
import io.zmux.DialAfterException;
import io.zmux.Directions;
import io.zmux.EventLoops;
import io.zmux.ManualClock;
import io.zmux.PipeOptions;
import io.zmux.RuntimeConfig;
import io.zmux.SessionTestSupport;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class RefusedStartTest {
    private static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());
    @Test void aStartRefusedBeforeTheVerdictKeepsItsDialAfterThoughTheWorkerResumesAfterIt() throws Exception {
        var clock = new ManualClock();
        var domain = clock.domain();
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(
                SessionTestSupport.configBuilder(loops, 4).runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(domain).build()).build())) {
            CarrierOpener opener = request -> { throw new AssertionError("a refused start opens nothing"); };
            var candidate = Candidate.builder("later", CarrierKind.STREAMING, opener).canStart(false).layout(List.of(DUPLEX)).build();
            var options = SessionController.Options.builder("refused-start", List.of(candidate)).clockDomain(domain).build();
            try (var controller = new SessionController(options)) {
                var session = fixture.client;
                var snapshot = session.membership().capacity();
                var timeout = Duration.ofSeconds(10);
                var request = ChangeRequest.builder(snapshot.policyRevision(), snapshot.observed(), timeout).add(List.of(candidate.member())).build();
                var gate = new java.util.concurrent.atomic.AtomicLong();
                var refused = new CompletableFuture<Void>();
                var resume = new CountDownLatch(1);
                SessionTestSupport.refused(session, () -> {
                    refused.complete(null);
                    try { resume.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                });
                var admitted = Transaction.begin(session, request, controller.new Owner(), candidate, false, gate::get, null, null);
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

}
