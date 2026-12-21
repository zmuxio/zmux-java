package io.zmux;

import io.zmux.internal.control.BindingState;
import io.zmux.control.CarrierCache;
import io.zmux.control.SessionTarget;
import io.zmux.internal.loop.Operation;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.core.CoreConfig;
import java.io.IOException;

final class SessionAccessImpl implements io.zmux.internal.control.SessionAccess {
    @Override public SessionRuntime driver(ZmuxSession s) {
        return s.driver;
    }

    @Override public BindingState binding(ZmuxSession s) {
        return s.binding;
    }

    @Override public Object run(ZmuxSession s, Operation.Step step) throws IOException {
        return s.run(step);
    }

    @Override public CapacitySnapshot capacity(ZmuxSession s) {
        return s.capacityOnOwner();
    }

    @Override public boolean valid(ZmuxSession s, SessionTarget.QualityInput input) {
        return s.validQualityInput(input);
    }

    @Override public int room(ZmuxSession s, java.util.Set<MemberId> drain) throws IOException {
        return s.replacementJoinRoom(drain);
    }

    @Override public void abortLate(ZmuxSession s, long deadline) {
        s.abortUnlessEstablishedBefore(deadline);
    }

    @Override public void report(ZmuxSession s, java.util.List<CandidateResult> results, CarrierKind chosen, String variant) {
        s.reportCarrier(results, chosen, variant);
    }

    @Override public ZmuxPipe pipe(ZmuxSession s, long id) {
        return new ZmuxPipe(s, id);
    }

    @Override public void joinCarrier(ZmuxSession s, SessionRuntime.JoinAttempt a, PipeOptions options, long deadline) throws IOException {
        s.joinCarrier(a, options, deadline);
    }

    @Override public PipeOptions options(AttachmentSpec attachment) {
        return attachment.joinOptions();
    }

    @Override public io.zmux.internal.core.Joins.JoinOptions join(PipeOptions options) {
        return options.join();
    }

    @Override public Runnable cancel(Cancellation c) {
        return c.cancelNow();
    }

    @Override public CoreConfig.Role client(ZmuxConfig cfg, ClockDomain clock) {
        if (cfg.runtime().clockDomain != null && cfg.runtime().clockDomain() != clock) {
            throw new IllegalArgumentException("session clock domain differs from controller");
        }
        var role = Zmux.core(Role.CLIENT);
        cfg.checkWithoutListener(role);
        return role;
    }

    @Override public ZmuxSession start(io.zmux.carrier.PipeIo pipe, ZmuxConfig cfg, CoreConfig.Role role, ClockDomain clock) throws IOException {
        return Zmux.started(Zmux.startExternal(pipe, cfg, role, role, cfg.driverHooks.withClock(clock)));
    }

    @Override public java.time.Duration handshakeBound(ZmuxConfig cfg) {
        return cfg.handshakeBound();
    }

    @Override public IOException failure(Throwable failure) {
        return Errors.failure(failure);
    }

    @Override public CandidateOutcome outcome(Throwable failure) {
        return CandidateOutcome.outcomeOf(failure);
    }

    @Override public CarrierRetryException retry(Throwable failure) {
        return CarrierRetryException.find(failure);
    }

    @Override public io.zmux.internal.core.SessionCapacity.CandidateIdentity identity(CarrierCache.Key key, java.util.List<Directions> layout) {
        return CapacityViews.identity(key, layout);
    }

    @Override public java.time.Instant wallTime(ClockDomain clock, long at) {
        return clock.wallTime(at);
    }

    @Override public java.time.Instant wallTime(ClockDomain clock) {
        return clock.wallTime();
    }

    @Override public long nextNominal(Backoff backoff, long previous) {
        return backoff.nextNominal(previous);
    }

    @Override public long fullJitter(Backoff backoff, long nominal, double sample) {
        return backoff.fullJitter(nominal, sample);
    }

    @Override public long maximumWait(Backoff backoff) {
        return backoff.maximumWaitNanos();
    }

}
