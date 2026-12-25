package io.zmux.internal.loop;

import io.zmux.Admission;
import io.zmux.CarrierRejectedException;
import io.zmux.InboundTransform;
import io.zmux.LogSink;
import io.zmux.RecordMode;
import io.zmux.RejectInfo;
import io.zmux.carrier.Framing;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.spi.AttachmentRelease;
import io.zmux.internal.spi.SetupControl;
import io.zmux.internal.spi.Spi;
import io.zmux.seal.RefusalException;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

/**
 * The inbound transform of one accepted carrier, its slots held: the transform gets the carrier as a pipe input of its
 * framing, and its result goes on to the classification. It is also the listener behind the transform's
 * {@link SetupControl}, whose calls run on the carrier's loop.
 */
final class TransformStage implements SetupControl {
    private final ListenerHub hub;
    private final InboundTransform transform;
    private final io.zmux.JoinHint hint;
    private final SessionBootstrap boot;
    private final CarrierSetup setup;
    private final SetupClock clock;
    private SessionHost loop;
    private Forwarded view;
    private PipeIo given;
    private CompletableFuture<PipeIo> pending;
    private AttachmentRelease processing;
    /** The pipe input of the authenticated client, on which a refusal is told. */
    private volatile PipeIo authenticated;
    /** Stops the host's commit, from its entry on; the stage itself must then report its result. */
    private Runnable interrupt;
    /** The client as the host committed it. */
    private volatile Object committed;
    /** The carrier a refusal is being told on. */
    private Transport told;
    private boolean done;
    private final Runnable shutdown = () -> cancel(new IOException("event loop closed"));

    TransformStage(ListenerHub hub, InboundTransform transform, io.zmux.JoinHint hint, SessionBootstrap boot) {
        this.hub = hub;
        this.transform = transform;
        this.hint = hint;
        this.boot = boot;
        setup = boot.setup;
        clock = boot.clock;
    }

    /** On the carrier's loop: replay (or null) is what the admission read once the input ended. */
    void begin(Transport c, byte[] replay, boolean ended, boolean graceful) {
        loop = c.loop();
        c.taken(); // the layer may read and write on it
        var ci = c.info();
        boolean messages = ci.carrier().framing() == io.zmux.internal.core.Framing.RECORDS;
        setup.phase(loop, () -> cancel(new IOException("carrier setup ended")));
        view = new Forwarded(c, replay, ended, graceful, messages);
        given = PipeIoAccess.get().withCarrierPeer(view.pipe(boot.info, ci.connection()), c.carrierPeer());
        if (!boot.variant().isEmpty()) given = given.withVariant(boot.variant());
        loop.onShutdown(shutdown);
        clock.admitted(clock.now());
        processing = setup.cleanup();
        if (hub.isClosed() || !processing.active()) {
            cancel(new IOException("listener closed"));
            processing.close();
            return;
        }
        clock.watch(loop, this::expired);
        var deadline = new Admission.Deadline(clock.domain, clock::deadline, setup::interrupted);
        var context = SetupControl.context(hint, boot.candidate.entry(), deadline, this);
        var f = setup.stage(() -> transform.transform(given, context));
        pending = f;
        f.whenComplete((r, e) -> {
            // The one point at which an authenticated client becomes a new session, whatever its setup came to meanwhile.
            if (r != null && authenticated != null) boot.candidate.committed(committed);
            // A queued cancellation can still use the attachment while the loop is shutting down.
            loop.enqueueRelease(() -> {
                try { complete(e == null ? r : null, e); }
                finally { processing.close(); }
            });
        });
    }

    // ---- the transform's calls ----

    @Override public void beginHandshake() {
        onLoop(() -> { if (!done) clock.beginHandshake(clock.now()); return null; });
    }

    @Override public void existing() { onLoop(() -> { if (!done) boot.passThrough(); return null; }); }

    @Override public byte[] offer(RecordMode mode, Object layer, int room) {
        return onLoop(() -> {
            if (done || given.reader() == null || given.writer() == null) return new byte[0];
            boolean messageFramed = mode == RecordMode.SEALED || given.framing() == Framing.MESSAGES;
            return boot.offer(mode, messageFramed, layer, room);
        });
    }

    @Override public void delivered() { onLoop(() -> { if (!done) boot.delivered(); return null; }); }

    @Override public boolean authenticated(PipeIo inner) {
        return onLoop(() -> {
            if (!done) authenticated = inner;
            return !done;
        });
    }

    @Override public boolean commit(Runnable interrupt) {
        return onLoop(() -> {
            if (done || setup.interrupted() || !clock.commit(clock.now())) return false;
            this.interrupt = interrupt;
            return true;
        });
    }

    @Override public void committed(Object peer) {
        boot.recognize();
        committed = peer;
    }

    /**
     * Runs call on the loop and waits for it, or at once when the transform itself runs there. A loop accepts no task
     * only once it is gone, and runs every one it accepted.
     */
    private <T> T onLoop(Supplier<T> call) {
        if (loop.inLoop()) return call.get();
        var f = new CompletableFuture<T>();
        if (!loop.tryExecute(() -> {
            try { f.complete(call.get()); }
            catch (RuntimeException | Error failed) { f.completeExceptionally(failed); }
        })) throw new IllegalStateException("event loop closed");
        try {
            return f.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new java.util.concurrent.CancellationException("inbound transform interrupted");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failed) throw failed;
            if (e.getCause() instanceof Error failed) throw failed;
            throw new IllegalStateException(e.getCause());
        }
    }

    // ---- its end ----

    private boolean end() {
        if (done) return false;
        done = true;
        clock.unwatch();
        loop.removeShutdownHook(shutdown);
        return true;
    }

    private void expired(SetupClock.Bound bound) {
        if (!end()) return;
        setup.cancelStage(pending, null);
        if (told()) tell(SetupOutcome.closed(SetupOutcome.Close.REFUSED, ListenerHub.Outcome.TIMED_OUT, SetupOutcome.lapsed(bound).cause()));
        else silent(ListenerHub.Outcome.TIMED_OUT, SetupOutcome.lapsed(bound).cause(), true);
    }

    private void cancel(Throwable cause) {
        if (!end()) return;
        if (interrupt != null) interrupt.run();
        else if (pending != null) setup.cancelStage(pending, cause);
        if (told() && !loop.stopping()) tell(SetupOutcome.cancelled());
        else {
            // Without a decision of this side the carrier itself was lost.
            var count = hub.isClosed() || setup.withdrawn() || loop.stopping() ? ListenerHub.Outcome.REFUSED
                    : clock.failure(ListenerHub.Outcome.SETUP_FAILED);
            boot.finish(SetupOutcome.silent(count, cause), null, () -> view.abort(cause));
            discard(authenticated, cause);
        }
    }

    /** Whether the client was authenticated and has the parameters: it is told of a refusal, every other one is not. */
    private boolean told() { return authenticated != null && boot.parametersSent(); }

    /** The same for a decision: the host's own refusal is told without the parameters too, unless the setup was cancelled. */
    private boolean told(Throwable decision, boolean cancelled) {
        return told() || (authenticated != null && !cancelled && decision instanceof RefusalException);
    }

    /** Closes behind the parameters, on the authenticated pipe input. */
    private void tell(SetupOutcome o) {
        clock.endHandshake(clock.now());
        Transport inner = adopt(authenticated);
        told = inner;
        boot.finish(o, inner, () -> { if (inner == null) view.abort(o.cause()); else setup.close(null); });
    }

    /** Leaves the carrier without a byte to the listener's reject policy; only an unauthenticated one may stall. */
    private void silent(ListenerHub.Outcome count, Throwable cause, boolean stallable) {
        boolean stall = stallable && authenticated == null && hub.stallsRejected();
        boot.finish(SetupOutcome.silent(count, cause), null, () -> {
            view.release();
            hub.applyRejection(setup.borrow(), hint.source(), hub.establishStall(clock), stall);
        });
        discard(authenticated, cause);
    }

    /** The carrier is gone or unusable: a setup failure, not a decision on a client. */
    private void broken(Throwable cause, PipeIo result) {
        boot.finish(SetupOutcome.silent(clock.failure(ListenerHub.Outcome.SETUP_FAILED), cause), null, () -> view.abort(cause));
        discard(result, cause);
    }

    private void discard(PipeIo result, Throwable cause) {
        if (result == null || same(result)) return;
        var cleanup = processing.fork();
        Runnable close = () -> {
            Bootstrap.discard(result, cause);
            cleanup.until(AdapterPorts.released(result));
        };
        // A result over the carrier that a refusal is being told on closes after it.
        if (told == null) Callbacks.EXECUTOR.execute(close);
        else told.whenClosed().whenCompleteAsync((v, e) -> close.run(), Callbacks.EXECUTOR);
    }

    private boolean same(PipeIo r) { return r.reader() == given.reader() && r.writer() == given.writer(); }

    private void complete(PipeIo r, Throwable error) {
        if (!end()) {
            discard(r, new IOException("inbound transform ended"));
            return;
        }
        if (error != null || r == null) {
            refused(error == null ? new NullPointerException("inbound transform returned null") : Spi.completionCause(error));
            return;
        }
        if ((r.reader() == null) != (given.reader() == null) || (r.writer() == null) != (given.writer() == null)
                || r.framing() != given.framing()) {
            var invalid = new IllegalArgumentException("inbound transform changed the carrier's halves or framing");
            if (told()) {
                tell(SetupOutcome.closed(SetupOutcome.Close.REFUSED, clock.failure(ListenerHub.Outcome.SETUP_FAILED), invalid));
                discard(r, invalid);
            } else broken(invalid, r);
            return;
        }
        if (!r.variant().isEmpty()) boot.variant(r.variant());
        clock.endHandshake(clock.now());
        Transport c = setup.borrow();
        if (same(r) && view.untouched()) {
            // The carrier itself: it goes on as it is, its input where the admission left it.
            view.release();
            if (hub.classify(c, boot) && !c.isClosed() && !ListenerHub.parked(c)) c.resumeInput();
            return;
        }
        Transport t = adopt(r);
        if (t == null) broken(new IOException("transformed carrier closed"), null);
        else hub.classify(t, boot);
    }

    private void refused(Throwable cause) {
        boolean cancelled = hub.isClosed() || setup.interrupted();
        if (cause instanceof CarrierRejectedException x) {
            hub.observeReject(new RejectInfo(x.profile(), x.recordMode(), x.reason(), hint.source(), x));
            Throwable reason = x.getCause() == null ? x : x.getCause();
            // A decision on the client stays one, however late; a layer that gave up at the deadline made none.
            var count = TIMEOUT.equals(x.reason()) ? clock.failure(ListenerHub.Outcome.REJECTED) : ListenerHub.Outcome.REJECTED;
            if (!told(reason, cancelled)) silent(count, reason, true);
            else if (cancelled) tell(SetupOutcome.cancelled());
            else tell(count == ListenerHub.Outcome.REJECTED ? SetupOutcome.failed(reason)
                    : SetupOutcome.closed(SetupOutcome.Close.REFUSED, count, reason));
        } else if (told(cause, cancelled)) {
            boolean decided = cause instanceof RefusalException;
            tell(cancelled || decided || clock.expired(clock.now()) == SetupClock.Bound.NONE ? SetupOutcome.failed(cause)
                    : SetupOutcome.closed(SetupOutcome.Close.REFUSED, ListenerHub.Outcome.TIMED_OUT, cause));
        } else {
            broken(cause, authenticated);
        }
    }

    /** The {@link RejectInfo#reason} of a layer that the deadline cut short. */
    private static final String TIMEOUT = "timeout";

    /** The carrier's transport over r, with the properties only the listener sets; null when the carrier is closed. */
    private Transport adopt(PipeIo r) {
        Transport c = setup.borrow();
        var ci = c.info();
        PipeIo io = r.withCarrier(ci.carrier().kind()).withLabel(ci.carrier().label()).withCapabilities(caps -> caps.fateGroup(ci.fateGroup()));
        Transport t;
        try {
            t = Transport.of(c.loop(), io, processing);
        } catch (IllegalArgumentException belowFloor) { // it closed the transform's carrier
            hub.owner().log(LogSink.Level.DEBUG, "the transformed carrier takes records below the floor; refused", belowFloor);
            return null;
        }
        if (t == null || setup.adoptTracked(t)) return t;
        t.reject(null);
        return null;
    }
}
