package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.ClockDomain;
import io.zmux.Directions;
import io.zmux.OpenRequest;
import io.zmux.PipeOptions;
import io.zmux.SessionEvent;
import io.zmux.SessionId;
import io.zmux.SessionTestSupport;
import io.zmux.Tracer;

import io.zmux.testutil.Watchdog;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.spi.AdapterPorts;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static io.zmux.hosttest.HostContract.require;

/** The pieces the controller host cases share: held openers, carriers with a held tail, events and observations. */
public final class ControllerHostSupport {
    private ControllerHostSupport() {}

    public static final Duration GUARD = Watchdog.DURATION;
    public static final AttachmentSpec DUPLEX = new AttachmentSpec(Directions.BOTH, PipeOptions.defaults());
    public static final AttachmentSpec SEND = new AttachmentSpec(Directions.SEND, PipeOptions.defaults());
    public static final AttachmentSpec RECEIVE = new AttachmentSpec(Directions.RECEIVE, PipeOptions.defaults());

    public static <T> T get(CompletableFuture<T> future) throws Exception {
        return future.get(GUARD.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** The contract's name of what blocks a controller demand, or null for none. */
    public static String reason(SessionControl.Blocking blocked) {
        return blocked.reason().orElse(null);
    }

    public static List<String> names(Directions directions) {
        return switch (directions) {
            case BOTH -> List.of("send", "receive");
            case SEND -> List.of("send");
            case RECEIVE -> List.of("receive");
            case NONE -> List.of();
        };
    }

    /** A target of one group with one quota of {@code count} members from the candidates. */
    public static SessionTarget target(long revision, String group, int count, Directions directions, String... candidates) {
        return SessionTarget.builder(revision).groups(List.of(pool(group, count, directions, candidates))).build();
    }

    public static SessionTarget.Group pool(String group, int count, Directions directions, String... candidates) {
        return new SessionTarget.Group(group, List.of(SessionTarget.Quota.builder("member").count(count)
                .directions(directions).candidates(List.of(candidates)).build()), SessionTarget.Rotation.NONE, 1);
    }

    public static Candidate candidate(String id, CarrierOpener opener, AttachmentSpec... layout) {
        return Candidate.builder(id, CarrierKind.STREAMING, opener).canStart(false).layout(List.of(layout.length == 0 ? new AttachmentSpec[] {DUPLEX} : layout)).build();
    }

    public static SessionController controller(String domain, ClockDomain clock, SessionController.Limits limits,
                                        List<Candidate> candidates) {
        return new SessionController(SessionController.Options.builder(domain + "-" + java.util.UUID.randomUUID(), candidates)
                .limits(limits).clockDomain(clock).build());
    }

    public static SessionController.Limits limits(int pending, int openers, int cleanup) {
        return new SessionController.Limits(pending, openers, cleanup, SessionController.Limits.DEFAULT.attemptTimeout());
    }

    /** The domain's live number of pending owner entries, read through the controller's test probe. */
    public static int pendingOwners(SessionController controller) { return controller.pendingOwners(); }

    public static SessionController.Occupancy occupancy(SessionController controller) {
        return controller.new Owner().occupancy();
    }

    /** Waits until the controller's resource view satisfies the condition. */
    public static void awaitDomain(SessionController controller, Predicate<SessionController> condition) throws Exception {
        long deadline = Watchdog.deadline();
        for (;;) {
            var changed = controller.changes().after(controller.changes().version());
            if (condition.test(controller)) return;
            changed.get(Watchdog.remaining(deadline, "the controller's resource view", () -> occupancy(controller)), TimeUnit.NANOSECONDS);
        }
    }

    /**
     * A session pair that ends by abort: a graceful close of a pair on a clock that never moves would wait for
     * its linger deadlines.
     */
    record AbortedPair(SessionTestSupport.Fixture fixture) implements AutoCloseable {
        @Override public void close() {
            fixture.client.abort(0, "");
            fixture.server.abort(0, "");
            fixture.listener.close();
        }
    }

    /** Session events in delivery order, with the session that produced each. */
    static final class HostEvents implements Tracer {
        record Entry(SessionId session, SessionEvent event) {}
        private final List<Entry> log = new ArrayList<>();

        @Override public synchronized void event(SessionId session, SessionEvent event) {
            log.add(new Entry(session, event));
            notifyAll();
        }

        synchronized List<Entry> all() { return List.copyOf(log); }

        <T extends SessionEvent> List<T> of(SessionId session, Class<T> type) {
            return all().stream().filter(entry -> entry.session().equals(session) && type.isInstance(entry.event()))
                    .map(entry -> type.cast(entry.event())).toList();
        }

        /** Waits until the condition holds for the events delivered so far. */
        synchronized void await(Predicate<List<Entry>> condition) throws InterruptedException {
            long deadline = System.nanoTime() + GUARD.toNanos();
            while (!condition.test(log)) {
                long left = deadline - System.nanoTime();
                require(left > 0, "events did not reach the awaited state: " + log);
                TimeUnit.NANOSECONDS.timedWait(this, left);
            }
        }
    }

    /** An opener each call of which stays inside the host until the script returns it. */
    static final class HeldOpener implements CarrierOpener {
        final class Call {
            final OpenRequest request;
            final CompletableFuture<Opened> result = new CompletableFuture<>();
            final CompletableFuture<Void> cancelled = new CompletableFuture<>();

            Call(OpenRequest request) { this.request = request; }

            HeldOpener opener() { return HeldOpener.this; }
            boolean returned() { return result.isDone(); }
        }

        private final String id;
        private final java.util.function.Consumer<Call> entered;
        private final List<Call> calls = new CopyOnWriteArrayList<>();

        public HeldOpener(String id, java.util.function.Consumer<Call> entered) {
            this.id = id;
            this.entered = entered;
        }

        String id() { return id; }
        List<Call> calls() { return List.copyOf(calls); }

        /** The first call the script has not yet returned. */
        Call held() {
            return calls.stream().filter(call -> !call.returned()).findFirst().orElse(null);
        }

        @Override public Opened open(OpenRequest request) {
            var setup = request.setup();
            var call = new Call(request);
            calls.add(call);
            entered.accept(call);
            try (var unused = setup.onCancel(() -> call.cancelled.complete(null))) {
                return call.result.join();
            }
        }

        void releaseAll() {
            for (var call : calls) call.result.complete(new Opened(List.of()));
        }
    }

    /** A carrier whose protocol side is dead and whose physical release stays held until the script ends it. */
    static final class TailCarrier implements PipeWriter, AdapterPorts.ReleasingHalf {
        final CompletableFuture<Void> released = new CompletableFuture<>();
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger writes = new AtomicInteger();
        private final CompletableFuture<Void> closed = new CompletableFuture<>();

        PipeIo pipe() {
            return PipeIo.of(new PipeReader() {
                @Override public void start(Sink sink) {}
                @Override public void close() {}
            }, this);
        }

        int closes() { return closes.get(); }
        int writes() { return writes.get(); }
        CompletableFuture<Void> closed() { return closed; }
        void finishIo() { released.complete(null); }

        @Override public void write(OutboundBatch batch, Completion done) {
            writes.incrementAndGet();
            done.failed(new IOException("discarded carrier got a handshake"));
        }

        @Override public void close() {
            closes.incrementAndGet();
            closed.complete(null);
        }

        @Override public void abort(Throwable cause) { close(); }
        @Override public CompletionStage<Void> released() { return released; }
    }
}
