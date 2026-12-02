package io.zmux;

import io.zmux.testutil.Watchdog;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.spi.AdapterPorts.ReleasingHalf;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;

/**
 * A multipath session with its controller domains on one controllable clock, for the takeover host contract cases:
 * scripted openers that return when the script says so, a gate that holds the session owner while the script queues
 * commands behind it, and a barrier that waits until everything the script set going has settled.
 */
final class TakeoverRig implements AutoCloseable {
    /** Bound for a wait that only guards against a hang. */
    static final Duration GUARD = Watchdog.DURATION;
    /** Marker events {@link #flush} appends to the trace have generations from here up. */
    private static final long MARKER = Long.MAX_VALUE - 1_000_000;
    private static final int STABLE_PASSES = 4;

    final HostClock clock = new HostClock();
    private final Wakes wakes = new Wakes(clock);
    final ClockDomain domain = new ClockDomain(wakes);
    final Trace trace = new Trace();
    final Samples samples;
    final CarrierCache cache;
    final EventLoops loops;
    final SessionTestSupport.Fixture fixture;
    final ZmuxSession session;
    final Map<String, Domain> domains = new LinkedHashMap<>();
    private Gate gate;
    private long markers;

    TakeoverRig(Duration resumeTimeout, List<Double> samples) throws Exception {
        this.samples = new Samples(samples);
        // One generator serves both the recovery cadence and the ordinary cooldown jitter: the ordinary jitter is off so
        // that the draws counted are the recovery draws the script supplies.
        var backoff = new Backoff(Backoff.DEFAULT_MIN, Backoff.DEFAULT_MAX, 0, 0);
        cache = new CarrierCache(CarrierCache.Config.DEFAULT.withBackoff(backoff), domain, this.samples);
        loops = EventLoops.create(2);
        try {
            fixture = new SessionTestSupport.Fixture(SessionTestSupport.configBuilder(loops, 4).clockDomain(domain)
                    .noMaxIdleTimeout().liveness(Liveness.builder().noDeadTimeout().noProbeInterval().build())
                    .resumeTimeout(resumeTimeout).tracer(trace).build());
        } catch (Exception | Error failure) {
            loops.close();
            throw failure;
        }
        session = fixture.client;
    }

    /**
     * The host clock with a view of its armed deadlines, so that time can be advanced to each one in turn and the work
     * it starts settled before the next: a deadline armed by that work is then measured from the right reading.
     */
    private static final class Wakes implements ClockDomain.Source {
        private static final ThreadLocal<long[]> READ = ThreadLocal.withInitial(() -> new long[1]);
        private final HostClock host;
        private final java.util.TreeMap<Long, Integer> armed = new java.util.TreeMap<>();

        Wakes(HostClock host) { this.host = host; }

        @Override public long nanoTime() {
            long now = host.nanoTime();
            READ.get()[0] = now;
            return now;
        }

        @Override public Instant wallTime() { return host.wallTime(); }

        @Override public Runnable schedule(long delay, Runnable task) {
            long at = Math.addExact(READ.get()[0], delay);
            if (delay != 0) arm(at);
            var cancel = host.schedule(delay, () -> {
                if (delay != 0) disarm(at);
                task.run();
            });
            return () -> {
                cancel.run();
                if (delay != 0) disarm(at);
            };
        }

        private synchronized void arm(long at) { armed.merge(at, 1, Integer::sum); }

        private synchronized void disarm(long at) {
            armed.computeIfPresent(at, (key, count) -> count == 1 ? null : count - 1);
        }

        /** The earliest armed deadline before {@code target}, or null. */
        synchronized Long before(long target) {
            if (armed.isEmpty()) return null;
            long first = armed.firstKey();
            return first < target ? first : null;
        }
    }

    /** The draws of the recovery sampler, in order; a draw beyond the script is a failure. */
    static final class Samples implements RandomGenerator {
        private final List<Double> values;
        private final AtomicInteger draws = new AtomicInteger();

        Samples(List<Double> values) { this.values = List.copyOf(values); }

        int draws() { return draws.get(); }

        @Override public double nextDouble() {
            int index = draws.getAndIncrement();
            if (index >= values.size()) throw new AssertionError("recovery draw " + (index + 1) + " is not in the script");
            return values.get(index);
        }

        @Override public long nextLong() { throw new AssertionError("expected a double sample"); }
    }

    /** The committed events of the session as the tracer saw them, in commit order. */
    static final class Trace implements Tracer {
        private final List<SessionEvent> events = new ArrayList<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();

        @Override public synchronized void event(SessionId session, SessionEvent event) {
            events.add(event);
            notifyAll();
        }

        @Override public synchronized void closed(SessionId session, SessionError error) {
            closed.complete(null);
            notifyAll();
        }

        synchronized List<SessionEvent> all() {
            return events.stream().filter(event -> !(event instanceof SessionEvent.TargetChanged marker && marker.generation() >= MARKER)).toList();
        }

        <T extends SessionEvent> List<T> of(Class<T> type) {
            return all().stream().filter(type::isInstance).map(type::cast).toList();
        }

        List<SessionEvent.TargetChanged> targets() { return of(SessionEvent.TargetChanged.class); }

        /** Waits for an event, or for the end of the session, after which the tracer takes nothing more. */
        synchronized void await(java.util.function.Predicate<SessionEvent> found) throws InterruptedException {
            long end = System.nanoTime() + GUARD.toNanos();
            while (events.stream().noneMatch(found) && !closed.isDone()) {
                long left = end - System.nanoTime();
                if (left <= 0) throw new AssertionError("the trace never showed the expected event");
                TimeUnit.NANOSECONDS.timedWait(this, left);
            }
        }
    }

    /** What an opener returns once the script lets it go. */
    record Response(java.util.function.Supplier<CarrierOpener.Opened> opened) {
        static Response failure(String reason) {
            return new Response(() -> new CarrierOpener.Opened(List.of(), new IOException(reason)));
        }

        static Response carrier(LateCarrier carrier) {
            return new Response(() -> new CarrierOpener.Opened(List.of(carrier.io())));
        }
    }

    /** A returned carrier that has had no Join: closing it only completes when the script finishes the physical close. */
    static final class LateCarrier implements PipeWriter, ReleasingHalf {
        private final AtomicInteger writes = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final CompletableFuture<Void> released = new CompletableFuture<>();

        PipeIo io() {
            return PipeIo.of(new PipeReader() {
                @Override public void start(Sink sink) {}
                @Override public void close() {}
            }, this);
        }

        int writes() { return writes.get(); }
        int closes() { return closes.get(); }
        void finishClose() { released.complete(null); }

        @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion completion) {
            writes.incrementAndGet();
            completion.failed(new IOException("a carrier without a decision got a handshake"));
        }

        @Override public void close() { closes.incrementAndGet(); }
        @Override public void abort(Throwable cause) { closes.incrementAndGet(); }
        @Override public java.util.concurrent.CompletionStage<Void> released() { return released; }
    }

    /** One controller domain with scripted openers and the record of what they were asked. */
    final class Domain {
        final String name;
        final SessionController controller;
        final LinkedBlockingQueue<Response> responses = new LinkedBlockingQueue<>();
        private final List<String> started = new ArrayList<>();
        private final List<Long> attempts = new ArrayList<>();
        private final List<Long> deadlines = new ArrayList<>();
        private final AtomicInteger entered = new AtomicInteger(), returned = new AtomicInteger(), released = new AtomicInteger();
        private final CompletableFuture<Void> firstEntry = new CompletableFuture<>();
        SessionControl handle;

        Domain(String name, SessionController.Options options) {
            this.name = name;
            controller = new SessionController(options);
        }

        CarrierOpener opener(String candidate) {
            return (setup, request) -> {
                synchronized (this) {
                    started.add(candidate);
                    attempts.add(request.attempt());
                    deadlines.add(Math.addExact(domain.now(), request.timeout().toNanos()));
                }
                entered.incrementAndGet();
                firstEntry.complete(null);
                try {
                    return responses.take().opened().get();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("scripted opener interrupted");
                } finally {
                    returned.incrementAndGet();
                }
            };
        }

        void respond(Response response) {
            released.incrementAndGet();
            responses.add(response);
        }

        boolean settled() { return returned.get() == released.get(); }
        void awaitFirstEntry() throws Exception { firstEntry.get(GUARD.toNanos(), TimeUnit.NANOSECONDS); }
        int entered() { return entered.get(); }
        synchronized List<String> started() { return List.copyOf(started); }
        synchronized List<Long> attempts() { return List.copyOf(attempts); }
        synchronized List<Long> deadlines() { return List.copyOf(deadlines); }

        List<SessionEvent.AttemptEnded> ended() {
            var mine = attempts();
            return trace.of(SessionEvent.AttemptEnded.class).stream().filter(e -> mine.contains(e.attempt().id())).toList();
        }

        SessionController.Occupancy occupancy() { return controller.new Owner().occupancy(); }

        int fingerprint() { return Integer.hashCode(entered.get()) * 31 + returned.get() * 7 + released.get(); }
    }

    Domain domain(String name, SessionController.Options options) {
        var created = new Domain(name, options);
        domains.put(name, created);
        return created;
    }

    /** A command the script issues on its own thread, so that it can be queued behind the held owner. */
    static final class Call {
        private final Thread thread;
        private final CompletableFuture<Object> result = new CompletableFuture<>();

        Call(String name, Callable<Object> body) {
            thread = Thread.ofPlatform().name(name).unstarted(() -> {
                try { result.complete(body.call()); }
                catch (Throwable failure) { result.completeExceptionally(failure); }
            });
        }

        Call start() {
            thread.start();
            return this;
        }

        /**
         * Waits until the call is parked on the owner, its command queued, or (when the monitor of the handle it needs
         * is held by an earlier call) blocked behind that call.
         */
        Call queued(boolean behindMonitor) {
            long end = System.nanoTime() + GUARD.toNanos();
            while (!result.isDone()) {
                var state = thread.getState();
                if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
                        || (behindMonitor && state == Thread.State.BLOCKED)) return this;
                if (System.nanoTime() - end > 0) throw new AssertionError("the call never queued on the owner: " + state);
                Thread.onSpinWait();
            }
            return this;
        }

        Throwable outcome() throws InterruptedException {
            try {
                result.get(GUARD.toNanos(), TimeUnit.NANOSECONDS);
                return null;
            } catch (java.util.concurrent.ExecutionException failure) {
                return failure.getCause();
            } catch (java.util.concurrent.TimeoutException hung) {
                throw new AssertionError("the call never returned", hung);
            }
        }
    }

    /** Holds the session owner; commands issued meanwhile queue behind it in the order they arrive. */
    private final class Gate {
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Runnable> release = new CompletableFuture<>();

        private Gate() throws Exception {
            session.driver.post(() -> {
                entered.complete(null);
                release.join().run();
            });
            entered.get(GUARD.toNanos(), TimeUnit.NANOSECONDS);
        }
    }

    /** Holds the session owner until {@link #release}; nothing that needs the owner may be called meanwhile. */
    void hold() throws Exception {
        if (gate != null) throw new IllegalStateException("the owner is already held");
        gate = new Gate();
    }

    boolean held() { return gate != null; }

    /** Lets the owner go; {@code first} runs on it before the commands queued behind the gate. */
    void release(Runnable first) {
        var open = gate;
        gate = null;
        open.release.complete(first);
    }

    /** Ends the session on the owner, as an abort does, before the commands queued behind a gate. */
    Runnable closeOnOwner() {
        return () -> session.core.closeBounded(0, new byte[0], io.zmux.internal.core.Session.closeLimit, session.driver.now());
    }

    /** Appends a marker after every event committed so far and waits for the tracer to deliver it. */
    private void flush() throws Exception {
        if (held()) return;
        long marker = MARKER + markers++;
        try {
            session.run(op -> {
                session.core.targetChanged(marker, 0, false, null);
                return null;
            });
        } catch (SessionClosedException closed) {
            trace.closed.get(GUARD.toNanos(), TimeUnit.NANOSECONDS);
            return;
        }
        trace.await(event -> event instanceof SessionEvent.TargetChanged seen && seen.generation() == marker);
    }

    private int fingerprint() {
        int h = trace.all().size();
        for (var d : domains.values()) h = h * 31 + d.fingerprint();
        var control = session.control.get();
        if (control != null) h = h * 31 + System.identityHashCode(control.snapshot());
        return h * 31 + (session.isClosed() ? 1 : 0);
    }

    /** One round trip through every owner and the trace; false while the owner is held. */
    private void pass() throws Exception {
        if (held()) return;
        flush();
        try {
            fixture.server.run(op -> null);
        } catch (SessionClosedException closed) {
            // The peer ended too; its owner has nothing more to settle.
        }
    }

    /**
     * Waits until no further work is ready: every opener the script released has returned, and over several passes
     * through the owners of both sessions the committed events, the openers and the controller snapshot stay unchanged.
     */
    void quiesce() throws Exception {
        long end = System.nanoTime() + GUARD.toNanos();
        int stable = 0, last = fingerprint();
        while (stable < STABLE_PASSES) {
            if (System.nanoTime() - end > 0) throw new AssertionError("no quiescence: " + diagnostics());
            pass();
            Thread.ofVirtual().start(() -> {}).join();
            boolean settled = domains.values().stream().allMatch(Domain::settled);
            int now = fingerprint();
            if (settled && now == last) stable++;
            else {
                stable = 0;
                last = now;
            }
        }
    }

    /** Moves the clock to {@code target}, settling the work each earlier deadline starts before the next. */
    void advance(long target) throws Exception {
        int steps = 0;
        for (Long next; (next = wakes.before(target)) != null; ) {
            if (++steps > 10_000) throw new AssertionError("deadlines keep arming before " + target);
            quiesce();
            clock.advance(Math.max(next, domain.now()));
        }
        quiesce();
        clock.advance(target);
    }

    private String diagnostics() {
        var text = new StringBuilder();
        for (var d : domains.values()) {
            text.append(d.name).append(" released=").append(d.released.get()).append(" returned=").append(d.returned.get()).append("; ");
        }
        return text.append("events=").append(trace.all().size()).toString();
    }

    @Override public void close() throws IOException {
        Throwable failure = null;
        if (held()) release(() -> {});
        for (var d : domains.values()) {
            for (int i = 0; i < 8; i++) d.responses.add(Response.failure("fixture stopped"));
            try { d.controller.close(); }
            catch (RuntimeException error) { failure = error; }
        }
        for (var d : domains.values()) {
            try { d.controller.done().get(GUARD.toNanos(), TimeUnit.NANOSECONDS); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                failure = interrupted;
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException error) {
                if (failure == null) failure = error; else failure.addSuppressed(error);
            }
        }
        fixture.client.abort(0, "");
        fixture.server.abort(0, "");
        try {
            fixture.listener.close();
        } finally {
            loops.close();
        }
        if (failure != null) throw new IOException("the rig did not stop cleanly", failure);
    }
}
