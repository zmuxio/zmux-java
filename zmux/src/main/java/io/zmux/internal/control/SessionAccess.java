package io.zmux.internal.control;

import io.zmux.AttachmentSpec;
import io.zmux.Backoff;
import io.zmux.Cancellation;
import io.zmux.CandidateOutcome;
import io.zmux.CandidateResult;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierKind;
import io.zmux.CarrierRetryException;
import io.zmux.ClockDomain;
import io.zmux.Directions;
import io.zmux.MemberId;
import io.zmux.PipeOptions;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxPipe;
import io.zmux.ZmuxSession;
import io.zmux.control.CarrierCache;
import io.zmux.control.SessionTarget;
import io.zmux.internal.loop.Operation;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.core.CoreConfig;
import java.io.IOException;

/** Module-private access to session state for the controller and manual transactions. */
public interface SessionAccess {
    SessionRuntime driver(ZmuxSession s);
    BindingState binding(ZmuxSession s);
    Object run(ZmuxSession s, Operation.Step step) throws IOException;
    CapacitySnapshot capacity(ZmuxSession s);
    boolean valid(ZmuxSession s, SessionTarget.QualityInput input);
    int room(ZmuxSession s, java.util.Set<MemberId> drain) throws IOException;
    void abortLate(ZmuxSession s, long deadline);
    void report(ZmuxSession s, java.util.List<CandidateResult> results, CarrierKind chosen, String variant);
    ZmuxPipe pipe(ZmuxSession s, long id);
    void joinCarrier(ZmuxSession s, SessionRuntime.JoinAttempt a, PipeOptions options, long deadline) throws IOException;
    PipeOptions options(AttachmentSpec attachment);
    io.zmux.internal.core.Joins.JoinOptions join(PipeOptions options);
    Runnable cancel(Cancellation c);
    CoreConfig.Role client(ZmuxConfig cfg, ClockDomain clock);
    ZmuxSession start(io.zmux.carrier.PipeIo pipe, ZmuxConfig cfg, CoreConfig.Role role, ClockDomain clock) throws IOException;
    java.time.Duration handshakeBound(ZmuxConfig cfg);
    IOException failure(Throwable failure);
    CandidateOutcome outcome(Throwable failure);
    CarrierRetryException retry(Throwable failure);
    io.zmux.internal.core.SessionCapacity.CandidateIdentity identity(CarrierCache.Key key, java.util.List<Directions> layout);
    java.time.Instant wallTime(ClockDomain clock, long at);
    java.time.Instant wallTime(ClockDomain clock);
    long nextNominal(Backoff backoff, long previous);
    long fullJitter(Backoff backoff, long nominal, double sample);
    long maximumWait(Backoff backoff);
}
