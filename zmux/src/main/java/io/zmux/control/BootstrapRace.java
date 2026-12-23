package io.zmux.control;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.AttachmentSpec;
import io.zmux.Attempt;
import io.zmux.Cancellation;
import io.zmux.CarrierCredential;
import io.zmux.CarrierOpener;
import io.zmux.ClockDomain;
import io.zmux.DialAfterException;
import io.zmux.Directions;
import io.zmux.OpenRequest;
import io.zmux.PipeOptions;
import io.zmux.ZmuxConfig;

import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.core.Time;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.util.Lists;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Staggers carrier preparation while the caller runs one Bootstrap handshake at a time. */
final class BootstrapRace implements AutoCloseable {
    static final long STAGGER_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
    private static final List<AttachmentSpec> BOOTSTRAP = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));

    private final SessionController controller;
    final SessionController.Owner owner;
    private final CarrierCredential credential;
    private final ClockDomain clock;
    private final long deadline;
    private Runnable cancelDeadline = () -> {};
    private final ArrayList<Candidate> remaining;
    private final LinkedHashSet<Opening> inFlight = new LinkedHashSet<>();
    private final ArrayDeque<Prepared> ready = new ArrayDeque<>();
    private final CompletableFuture<Void> stopped = new CompletableFuture<>();
    /** The race's own changes (a carrier prepared, the stagger released, a stop, the scheduler done). */
    private final ChangeSignal events = new ChangeSignal();
    private long lastStart, nextAttempt;
    private DialAfterException dialAfter;
    private boolean stagger, exhausted;

    BootstrapRace(SessionController controller, SessionController.Owner owner, ZmuxConfig config, SessionTarget target, List<Candidate> ranked) {
        this.controller = controller;
        this.owner = owner;
        credential = target.credential();
        clock = controller.clock();
        deadline = Time.add(clock.now(), Time.nanos(ACCESS.handshakeBound(config)));
        remaining = new ArrayList<>(ranked.stream().filter(Candidate::canStart).collect(Lists.toList()));
    }

    final class Opening {
        final Candidate candidate;
        long id;
        final Cancellation setup = new Cancellation();
        final Cancellation lifetime = new Cancellation();
        final SessionController.Lease lease;
        final long deadline = Math.min(BootstrapRace.this.deadline, Time.add(clock.now(), Time.nanos(controller.timeout())));
        private boolean published;
        private boolean selected;
        private Runnable cancelTimer = () -> {};
        /** Set before setup is cancelled when the cancellation is the deadline rather than a withdrawal. */
        volatile boolean deadlineEnded;

        private Opening(Candidate candidate, SessionController.Lease lease) {
            this.candidate = candidate;
            this.lease = lease;
        }

        void launch() {
            cancelTimer = clock.schedule(deadline, () -> {
                deadlineEnded = true;
                publish(this, new CarrierOpener.Opened(List.of(),
                        new java.net.SocketTimeoutException("bootstrap attempt deadline expired")), false);
                cancelSetup();
            });
            ZmuxThreads.start("zmux-bootstrap-prepare", () -> {
                CarrierOpener.Opened result;
                try {
                    startOpener(this);
                    result = java.util.Objects.requireNonNull(candidate.opener().orElseThrow().open(request(this)));
                } catch (IOException | RuntimeException error) {
                    result = new CarrierOpener.Opened(List.of(), error);
                } catch (Error failure) {
                    publish(this, new CarrierOpener.Opened(List.of(), failure), true);
                    throw failure;
                } finally {
                    lease.hostReturned();
                }
                publish(this, result, true);
            });
        }

        boolean expired() { return clock.now() >= deadline; }

        private void cancelSetup() {
            ZmuxThreads.execute("zmux-bootstrap-cancel", setup::cancel);
        }

        void cancel() {
            lease.finished();
            endSetup(true);
        }

        void endSetup(boolean endLifetime) {
            cancelTimer.run();
            ZmuxThreads.execute("zmux-bootstrap-cancel", () -> {
                try { setup.close(); }
                finally { if (endLifetime) lifetime.close(); }
            });
        }
    }

    private synchronized void startOpener(Opening opening) throws IOException {
        // A deadline that ended the attempt or the race is its expiry, not a withdrawal.
        boolean timedOut = opening.deadlineEnded;
        enter(opening.lease, opening.candidate.id(), !timedOut && (stopped.isDone() || opening.published),
                timedOut || opening.expired());
        opening.id = ++nextAttempt;
    }

    /**
     * Opener entry of a bootstrap attempt: a withdrawn attempt ({@code withdrawn}) refuses at once; otherwise the key's
     * gates in their fixed order, the deadline ({@code expired}) last.
     */
    static void enter(SessionController.Lease lease, String candidate, boolean withdrawn, boolean expired) throws IOException {
        if (withdrawn) {
            lease.suppress(CarrierCache.Suppression.STALE);
            throw new InterruptedIOException("bootstrap preparation cancelled");
        }
        var blocked = lease.start(false, expired);
        if (blocked == null) return;
        if (blocked == CarrierCache.Suppression.DEADLINE)
            throw new java.net.SocketTimeoutException("bootstrap attempt deadline expired");
        if (lease.blockedUntil() != 0) throw new DialAfterException(candidate, lease.blockedUntil());
        throw new InterruptedIOException("bootstrap preparation cancelled");
    }

    private OpenRequest request(Opening opening) {
        return new OpenRequest(opening.setup, opening.id, CarrierOpener.Stage.BOOTSTRAP, Directions.BOTH, BOOTSTRAP,
                credential, Duration.ofNanos(Math.max(0, Time.sub(opening.deadline, clock.now()))), opening.lifetime,
                Attempt.Cause.BOOTSTRAP);
    }

    record Prepared(Opening opening, CarrierOpener.Opened resources, boolean returned) {
        void discard() {
            if (!returned) return;
            var failure = resources.failure() == null ? new java.util.concurrent.CancellationException("bootstrap was not handed off")
                    : resources.failure();
            var released = resources.carriers().stream().map(io -> Bootstrap.discard(io, failure))
                    .toArray(CompletableFuture[]::new);
            CompletableFuture.allOf(released).whenComplete((ignored, error) -> opening.lease.cleanup.close());
        }
    }

    void start() {
        cancelDeadline = clock.schedule(deadline, () -> {
            synchronized (this) { inFlight.forEach(opening -> opening.deadlineEnded = true); }
            close();
        });
        ZmuxThreads.start("zmux-bootstrap-race", this::schedule);
    }

    private void schedule() {
        try {
            while (!stopped.isDone()) {
                long seen = controller.changes().version(), own = events.version();
                Opening launch = null;
                long wait;
                synchronized (this) {
                    if (remaining.isEmpty()) return;
                    long at = clock.now();
                    wait = stagger ? Time.add(lastStart, STAGGER_NANOS) : at;
                    if (wait <= at) {
                        wait = Time.NEVER;
                        dialAfter = null;
                        boolean eligible = false;
                        for (var listed : remaining) {
                            // The order is fixed for this open; each start takes the candidate's current key.
                            var candidate = controller.candidate(listed.id());
                            long after = controller.initialDialAfter().getOrDefault(candidate.id(), 0L);
                            long now = clock.now();
                            var gate = controller.planGate(candidate, false, Time.NEVER, after);
                            if (gate.reason() != null) {
                                owner.suppressDue(new SessionController.BlockedStart(candidate, gate.reason(), gate.next()));
                                if (now < after && (dialAfter == null || after < dialAfter.retryAt())) dialAfter = new DialAfterException(candidate.id(), after);
                                if (gate.next() != null) wait = Math.min(wait, gate.next());
                                continue;
                            }
                            eligible = true;
                            var admitted = owner.acquire(candidate, false, BOOTSTRAP.size(), true,
                                    () -> controller.initialDialAfter().getOrDefault(candidate.id(), 0L), Time.NEVER);
                            if (admitted.refused()) continue;
                            // Opening owns the lease until the winner is transferred or an attempt is discarded.
                            launch = new Opening(candidate, admitted.lease());
                            break;
                        }
                        if (!eligible) owner.blocked();
                        if (launch != null) {
                            String started = launch.candidate.id();
                            remaining.removeIf(listed -> listed.id().equals(started));
                            inFlight.add(launch);
                            lastStart = clock.now();
                            stagger = true;
                        }
                    }
                }
                if (launch != null) launch.launch();
                else await(controller.changes().after(seen), events.after(own), wait);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (this) { exhausted = true; }
            events.signal();
        }
    }

    private void await(CompletableFuture<Void> available, CompletableFuture<Void> changed, long at) throws InterruptedException {
        var due = new CompletableFuture<Void>();
        var cancel = clock.schedule(at, () -> due.complete(null));
        try {
            CompletableFuture.anyOf(available, changed, stopped, due).get();
        } catch (ExecutionException error) {
            throw new IllegalStateException("bootstrap race signal failed", error);
        } finally {
            cancel.run();
        }
    }

    private void publish(Opening opening, CarrierOpener.Opened resources, boolean returned) {
        var prepared = new Prepared(opening, resources, returned);
        boolean queued = false;
        synchronized (this) {
            if (!stopped.isDone() && !opening.published) {
                opening.published = true;
                ready.addLast(prepared);
                if (resources.failure() != null) stagger = false;
                queued = true;
            }
        }
        if (queued) events.signal();
        else prepared.discard();
    }

    void releaseStagger() {
        synchronized (this) { stagger = false; }
        events.signal();
    }

    Prepared take() throws IOException {
        try {
            for (;;) {
                long seen = events.version();
                synchronized (this) {
                    if (stopped.isDone()) return null;
                    var next = ready.pollFirst();
                    if (next != null) {
                        next.opening().selected = true;
                        return next;
                    }
                    if (exhausted && inFlight.isEmpty()) return null;
                }
                events.after(seen).get();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("bootstrap interrupted");
        } catch (ExecutionException error) {
            throw new IllegalStateException("bootstrap race signal failed", error);
        }
    }

    synchronized DialAfterException dialAfter() {
        if (dialAfter != null && deadline < dialAfter.retryAt()) return dialAfter;
        return remaining.stream().map(candidate -> new DialAfterException(candidate.id(),
                controller.initialDialAfter().getOrDefault(candidate.id(), 0L)))
                .filter(block -> deadline < block.retryAt())
                .min(java.util.Comparator.comparingLong(DialAfterException::retryAt)).orElse(null);
    }

    void finished(Opening opening) {
        synchronized (this) { inFlight.remove(opening); }
        events.signal();
    }

    @Override public void close() {
        List<Opening> cancel;
        List<Prepared> discard;
        synchronized (this) {
            if (!stopped.complete(null)) return;
            cancel = List.copyOf(inFlight);
            inFlight.clear();
            discard = List.copyOf(ready);
            ready.clear();
        }
        events.signal();
        cancelDeadline.run();
        cancel.forEach(opening -> {
            if (opening.selected) opening.cancelSetup();
            else opening.cancel();
        });
        if (!discard.isEmpty()) {
            ZmuxThreads.execute("zmux-bootstrap-discard", () -> discard.forEach(Prepared::discard));
        }
    }
}
