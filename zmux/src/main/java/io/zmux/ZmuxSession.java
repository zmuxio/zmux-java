package io.zmux;

import io.zmux.control.SessionTarget;

import io.zmux.carrier.PipeIo;
import io.zmux.internal.buffer.CarrierCharge;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.Event;
import io.zmux.internal.core.PacketSend;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.Session.DatagramAdmission;
import io.zmux.internal.core.Session.DatagramMode;
import io.zmux.internal.core.Session.DatagramOptions;
import io.zmux.internal.core.Time;
import io.zmux.helper.Permit;
import io.zmux.internal.core.SessionState;
import io.zmux.internal.core.Stream;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.loop.Operation;
import io.zmux.internal.loop.LaneTable;
import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.util.Atomics;
import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Num;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * A zmux session: streams and datagrams multiplexed over its pipes. All methods are
 * thread-safe. Blocking methods park the calling thread (virtual threads are a good fit)
 * and must not be called on a zmux event-loop thread; {@link #close()} blocks at most one
 * second, for the hand-off of CONNECTION_CLOSE, and there only starts the close.
 *
 * <p>The futures of a session's asynchronous operations complete one at a time, in the order
 * the session settled them, on one callback thread of the session (never an event loop).
 * A dependent stage that blocks there delays the session's later completions; never wait
 * there for another future of the same session, and use the {@code *Async} stage variants
 * with an executor of your own for work that blocks. {@code cancel} never waits: it returns
 * true when no attempt of the operation can run any more, false when an outcome was already
 * committed.
 */
public final class ZmuxSession implements AutoCloseable {
    final SessionRuntime driver;
    final Session core;
    private final String applicationProtocol;
    private Boolean designatedDialer; // Read and set on the session loop.
    /** The carrier selection report ({@link #reportCarrier}); guarded by itself. */
    private final java.util.ArrayList<CandidateResult> carrierTries = new java.util.ArrayList<>(0);
    private CarrierKind carrier;
    private String carrierVariant = "";

    /** The application's designation of the bootstrap dialer, or null. */
    Boolean designatedDialer() { return designatedDialer; }

    private volatile Liveness liveness;

    private static Liveness livenessOf(io.zmux.internal.core.CoreConfig.Live l) {
        Liveness.Builder b = Liveness.builder().suspectFloor(Duration.ofNanos(l.suspectFloor())).probeJitter(l.probeJitter());
        if (l.keepAlive() < 0) b.noKeepAlivePeriod(); else b.keepAlivePeriod(Duration.ofNanos(l.keepAlive()));
        if (l.deadTimeout() < 0) b.noDeadTimeout(); else if (l.deadTimeout() > 0) b.deadTimeout(Duration.ofNanos(l.deadTimeout()));
        if (l.standbyProbe() <= 0) b.noStandbyProbe(); else b.standbyProbe(Duration.ofNanos(l.standbyProbe()));
        if (l.probeInterval() == 0) b.noProbeInterval(); else if (l.probeInterval() > 0) b.probeInterval(Duration.ofNanos(l.probeInterval()));
        return b.build();
    }

    private volatile io.zmux.shaping.ShapingLimits shapingLimits;

    /**
     * The bootstrap carrier's authenticated peer when its transform supplies one, or its
     * admission value ({@link Admission.Decision#value()}; for a split bootstrap its uplink half's).
     * Empty when neither is supplied. It does not change for the session's lifetime, resumptions
     * included; {@link ZmuxPipe#admitted()} is each pipe's.
     */
    public java.util.Optional<Object> admitted() { return java.util.Optional.ofNullable(driver.admitted()); }

    Object bootstrapAdmission() { return driver.bootstrapAdmission(); }

    /** {@link #admitted()} when it is a type; empty otherwise. */
    public <T> java.util.Optional<T> admitted(Class<T> type) { return admitted().filter(type::isInstance).map(type::cast); }

    /**
     * What a live pipe holds as its options: {@code value} is what the pipe was added with and every update applied,
     * null while nothing was held (a pipe the peer joined). A handle that took the holder keeps it after the pipe's end,
     * so it still reads the last held.
     */
    static final class HeldOptions {
        /** Written only on the loop (one writer), read from any thread. */
        private volatile PipeOptions value;

        PipeOptions value() { return value; }

        void set(PipeOptions v) { value = v; }

        /** Applies u to the held options, or to the defaults with the pipe's fixed fields when nothing was held. On the loop. */
        void apply(PipeUpdate u, io.zmux.internal.core.Session.PipeFixed f) {
            PipeOptions cur = value;
            value = (cur != null ? cur : PipeOptions.defaults().fixed(f)).applied(u);
        }
    }

    /**
     * The holders of the live pipes by pipe ID: written on the loop, read from any thread, and a pipe's entry goes with the
     * pipe's end. An entry is made only for a pipe that is there ({@link #heldOf}), so nothing is re-inserted after the end.
     */
    final java.util.concurrent.ConcurrentHashMap<Long, HeldOptions> heldOptions = new java.util.concurrent.ConcurrentHashMap<>();

    /** The holder of live pipe id, made if needed; null when the pipe is gone. On the loop. */
    HeldOptions heldOf(long id) {
        return core.pipeFixed(id) == null ? null : heldOptions.computeIfAbsent(id, k -> new HeldOptions());
    }

    /** Test seam (package-private): a scripted delivery window of an outbound pipe, in the session's clock domain. */
    void recordDelivery(PipeId pipe, long startNanos, long endNanos, long bytes) throws IOException {
        run(op -> {
            core.recordDelivery(pipe.value(), startNanos, endNanos, bytes);
            return null;
        });
    }

    ZmuxSession(SessionRuntime driver, Session core, String applicationProtocol) {
        this.driver = driver;
        driver.pipeEnded(heldOptions::remove); // on the loop, like heldOf: no entry is made after this
        this.liveness = livenessOf(core.config().live());
        this.shapingLimits = core.shapingLimits();
        this.core = core;
        this.applicationProtocol = applicationProtocol;
        this.scheduler = driver.hooks().scheduler() instanceof Scheduler s ? s : Scheduler.AFFINITY;
    }

    final io.zmux.internal.control.BindingState binding = new io.zmux.internal.control.BindingState();

    /** The local attachments a replacement batch draining {@code drain} may add now: the room a capacity change admits. */
    int replacementJoinRoom(java.util.Set<MemberId> drain) throws IOException {
        var members = java.util.Set.copyOf(drain);
        return (Integer) run(op -> core.replacementJoinRoom(members));
    }

    CapacitySnapshot capacityOnOwner() { return CapacityViews.snapshot(core.capacity()); }

    boolean validQualityInput(SessionTarget.QualityInput input) {
        return input.field() != null && core.validQualityInput(input.member(), input.pipe(), input.direction(),
                input.generation(), CapacityViews.sample(input));
    }

    /** The deadline of a wait under a timeout setting: {@link #deadline}, or none while the setting is unset. */
    static long until(Duration setting) {
        return setting == null ? Long.MAX_VALUE : deadline(setting);
    }

    /**
     * The deadline (System.nanoTime) of a wait bounded by timeout from now. Zero or negative: already
     * elapsed (the wait only takes what is ready, else times out); a bound too far to represent: none.
     */
    static long deadline(Duration timeout) {
        return io.zmux.internal.core.Time.deadline(timeout);
    }

    /** Runs step on the loop and waits at most until deadline for its outcome. */
    Object call(Operation.Step step, Operation.Withdraw withdraw, long deadline) throws IOException {
        driver.checkBlocking();
        return Errors.check(new Operation<>(driver, step, withdraw, null, deadline).submit().await(deadline));
    }

    Object run(Operation.Step step) throws IOException {
        return call(step, null, Long.MAX_VALUE);
    }

    /** Maps a decided outcome to the future's value; runs on the completion context. */
    @FunctionalInterface interface Outcome<T> { T map(Object value) throws IOException; }

    /**
     * Runs step on the loop without waiting. discard releases a value produced after the
     * operation was cancelled; deadline (System.nanoTime based) bounds the wait.
     */
    <T> ZmuxFuture<T> async(Operation.Step step, Operation.Withdraw withdraw, java.util.function.Consumer<Object> discard,
                            long deadline, Outcome<T> map) {
        Operation<T> op = new Operation<>(driver, step, withdraw, discard, deadline);
        ZmuxFuture<T> f = future(op, r -> {
            if (r instanceof Throwable) throw Errors.outcome(r, 0);
            return map.map(r);
        });
        op.submit();
        return f;
    }

    /** The future of op: map turns its decided outcome (a value or a Throwable) into the result. */
    static <T> ZmuxFuture<T> future(Operation<?> op, Outcome<T> map) {
        ZmuxFuture<T> f = new ZmuxFuture<>(op::cancel);
        Runnable publish = () -> {
            if (op.isCancelled()) return;
            try {
                // The future may have been completed from outside after the outcome was decided:
                // a value nobody receives (a chunk, a stream) is released, not dropped.
                f.publishOrDiscard(map.map(op.outcome()));
            } catch (IOException | RuntimeException failure) {
                f.publishFailure(failure);
            }
        };
        if (!op.onDone(publish)) publish.run();
        return f;
    }

    // ---- streams ----

    /** Calls {@code openBi} with {@code Preamble.EMPTY}. */
    public ZmuxStream openBi() throws IOException {
        return openBi(Preamble.EMPTY);
    }

    /**
     * Opens a bidirectional stream, waiting for peer credit and a local backing reservation. Nothing is sent until the
     * first write.
     *
     * <p>The peer can accept this stream only after its first frame is sent: data, FIN, or an explicit flush
     * ({@link ZmuxSendStream#flush()} sends the opening frame even with nothing written; {@link ZmuxSendStream#pinId()}
     * pins it the same way without waiting). A stream that is opened but never written stays invisible to the peer.
     */
    public ZmuxStream openBi(Preamble preamble) throws IOException {
        return open(true, preamble, true, Long.MAX_VALUE);
    }

    /** Opens a bidirectional stream with its opening information, waiting at most timeout for credit. */
    public ZmuxStream openBi(Preamble preamble, Duration timeout) throws IOException {
        return open(true, preamble, true, deadline(timeout));
    }

    /** Calls {@code openPipeStream} with {@code Preamble.EMPTY}. */
    public PipeIo openPipeStream() throws IOException {
        return openPipeStream(Preamble.EMPTY);
    }

    /** Opens a nested carrier with the supplied opening information and application TLVs. */
    public PipeIo openPipeStream(Preamble preamble) throws IOException {
        return openPipeStreamUntil(preamble, Long.MAX_VALUE);
    }

    /** Bounds the wait for a nested stream by timeout. */
    public PipeIo openPipeStream(Preamble preamble, Duration timeout) throws IOException {
        return openPipeStreamUntil(preamble, deadline(timeout));
    }

    private PipeIo openPipeStreamUntil(Preamble preamble, long deadline) throws IOException {
        Objects.requireNonNull(preamble);
        boolean enabled = (Boolean) run(op -> core.preambleInUse());
        if (!enabled && !preamble.equals(Preamble.EMPTY)) throw new IllegalArgumentException("opening information requires the preamble extension");
        var opening = enabled ? new Preamble(preamble.rawOpenInfo(), preamble.tlvs(), true) : Preamble.EMPTY;
        return Zmux.streamPipe(open(true, opening, true, deadline));
    }

    /** Calls {@code tryOpenBi} with {@code Preamble.EMPTY}. */
    public ZmuxStream tryOpenBi() throws IOException {
        return tryOpenBi(Preamble.EMPTY);
    }

    /**
     * Opens a bidirectional stream without waiting; fails with {@link StreamLimitException} without credit and
     * with {@link MemoryBudgetException} when the memory budget cannot fund it now.
     */
    public ZmuxStream tryOpenBi(Preamble preamble) throws IOException {
        return open(true, preamble, false, Long.MAX_VALUE);
    }

    /** Calls {@code tryOpenUni} with {@code Preamble.EMPTY}. */
    public ZmuxSendStream tryOpenUni() throws IOException {
        return tryOpenUni(Preamble.EMPTY);
    }

    /**
     * Opens a unidirectional (send-only) stream without waiting; fails with {@link StreamLimitException} without
     * credit and with {@link MemoryBudgetException} when the memory budget cannot fund it now.
     */
    public ZmuxSendStream tryOpenUni(Preamble preamble) throws IOException {
        return open(false, preamble, false, Long.MAX_VALUE);
    }

    /** Calls {@code openUni} with {@code Preamble.EMPTY}. */
    public ZmuxSendStream openUni() throws IOException {
        return openUni(Preamble.EMPTY);
    }

    /** Opens a unidirectional (send-only) stream with its opening information, waiting for stream credit. */
    public ZmuxSendStream openUni(Preamble preamble) throws IOException {
        return open(false, preamble, true, Long.MAX_VALUE);
    }

    /** Opens a unidirectional stream with its opening information, waiting at most timeout for stream credit. */
    public ZmuxSendStream openUni(Preamble preamble, Duration timeout) throws IOException {
        return open(false, preamble, true, deadline(timeout));
    }

    private ZmuxStream open(boolean bidi, Preamble pre, boolean wait, long deadline) throws IOException {
        Objects.requireNonNull(pre);
        if (!wait) {
            var stream = core.streams().prepare(bidi);
            try {
                configureOpening(stream, pre);
                return new ZmuxStream(this, driver.lanes.tryOpen(stream), Preamble.EMPTY);
            } catch (CoreException error) {
                throw Errors.io(error);
            }
        }
        var lanes = (LaneTable.StreamLanes) call(openAttempt(bidi, pre),
                op -> core.streams().cancelOpenWait(bidi, op), deadline);
        return new ZmuxStream(this, lanes, Preamble.EMPTY);
    }

    private void configureOpening(Stream s, Preamble pre) throws CoreException {
        if (pre.rawOpenInfo() != null) core.streams().setOpenInfo(s, pre.rawOpenInfo());
        for (Preamble.Tlv t : pre.tlvs()) core.streams().addPreambleTlv(s, t.type(), t.raw());
        if (pre.isPipeCarrier()) core.streams().setPipeCarrier(s);
    }

    private Operation.Step openAttempt(boolean bidi, Preamble pre) {
        boolean[] waited = {false};
        return op -> {
            Stream s;
            try {
                s = core.streams().openStream(bidi, op);
            } catch (CoreException e) {
                // A transient memory shortage waits like missing credit: the budget's next release wakes it.
                if (e.reason() != CoreException.Reason.STREAM_LIMIT
                        && (e.reason() != CoreException.Reason.MEMORY_BUDGET || core.streams().openImpossible(bidi))) throw e;
                if (!waited[0]) {
                    waited[0] = true;
                    core.stats().streamCreditWait();
                }
                if (e.reason() == CoreException.Reason.MEMORY_BUDGET) core.waitOpenMemory(bidi, op);
                else core.streams().waitOpen(bidi, op);
                return Operation.PENDING;
            }
            try {
                configureOpening(s, pre);
            } catch (CoreException e) {
                core.streams().release(s);
                throw e;
            }
            return driver.lanes.of(s);
        };
    }

    /** Calls {@code openBiAsync} with {@code Preamble.EMPTY}. */
    public ZmuxFuture<ZmuxStream> openBiAsync() {
        return openBiAsync(Preamble.EMPTY);
    }

    /** Asynchronously opens a bidirectional stream; cancellation is acknowledged by the core. */
    public ZmuxFuture<ZmuxStream> openBiAsync(Preamble preamble) {
        return openAsync(true, preamble, stream -> stream);
    }
    /** Calls {@code openUniAsync} with {@code Preamble.EMPTY}. */
    public ZmuxFuture<ZmuxSendStream> openUniAsync() {
        return openUniAsync(Preamble.EMPTY);
    }

    public ZmuxFuture<ZmuxSendStream> openUniAsync(Preamble preamble) {
        return openAsync(false, preamble, stream -> stream);
    }
    private <T> ZmuxFuture<T> openAsync(boolean bidi, Preamble pre,
            Function<ZmuxStream,T> view) {
        Objects.requireNonNull(pre);
        return async(openAttempt(bidi, pre), op -> core.streams().cancelOpenWait(bidi, op),
                lanes -> driver.lanes.releaseStream(((LaneTable.StreamLanes) lanes).stream()), Long.MAX_VALUE,
                raw -> view.apply(new ZmuxStream(this, (LaneTable.StreamLanes) raw, Preamble.EMPTY)));
    }

    /**
     * Waits for the next bidirectional stream the peer opens. All accept methods
     * deliver queued streams during the peer's read drain, then report the session
     * error. Each acceptance counts as progress. Local close or abort discards
     * queued streams.
     */
    public ZmuxStream acceptBi() throws IOException {
        return accept(true, Long.MAX_VALUE);
    }

    /** Waits at most timeout for the next bidirectional stream; {@link SocketTimeoutException} after it. */
    public ZmuxStream acceptBi(Duration timeout) throws IOException {
        return accept(true, deadline(timeout));
    }

    /** Accepts a unidirectional stream as in {@link #acceptBi()}. The first call during
     * an open session grants the peer its full credit. */
    public ZmuxReceiveStream acceptUni() throws IOException {
        return accept(false, Long.MAX_VALUE);
    }

    /** Waits at most timeout for the next unidirectional stream; {@link SocketTimeoutException} after it. */
    public ZmuxReceiveStream acceptUni(Duration timeout) throws IOException {
        return accept(false, deadline(timeout));
    }

    private ZmuxStream accept(boolean bidi, long deadline) throws IOException {
        var lanes = (LaneTable.StreamLanes) call(acceptAttempt(bidi),
                op -> core.streams().cancelAcceptWait(bidi, op), deadline);
        return new ZmuxStream(this, lanes, ZmuxStream.preambleOf(lanes.stream()));
    }

    private Operation.Step acceptAttempt(boolean bidi) {
        return op -> {
            Ending local = ending.get();
            if (local == null) {
                Stream s = core.streams().acceptStream(bidi);
                if (s != null) return driver.lanes.of(s);
            }
            if (core.error() != null) throw CoreException.session(core.error());
            if (local != null) throw CoreException.session(local.error());
            core.streams().waitAccept(bidi, op);
            return Operation.PENDING;
        };
    }

    /**
     * Asynchronously accepts a bidirectional stream; {@link ZmuxFuture#orTimeout} bounds the wait
     * and withdraws it, a stream decided meanwhile staying queued for the next accept.
     */
    public ZmuxFuture<ZmuxStream> acceptBiAsync() {
        return acceptAsync(true, stream -> stream);
    }

    /** Asynchronously accepts a unidirectional stream, as {@link #acceptBiAsync()} does. */
    public ZmuxFuture<ZmuxReceiveStream> acceptUniAsync() {
        return acceptAsync(false, stream -> stream);
    }

    private <T> ZmuxFuture<T> acceptAsync(boolean bidi, Function<ZmuxStream,T> view) {
        return async(acceptAttempt(bidi), op -> core.streams().cancelAcceptWait(bidi, op),
                lanes -> {
                    Stream stream = ((LaneTable.StreamLanes) lanes).stream();
                    if (ending.get() == null) core.streams().unaccept(stream);
                    else driver.lanes.releaseStream(stream);
                }, Long.MAX_VALUE, raw -> {
            var lanes = (LaneTable.StreamLanes) raw;
            return view.apply(new ZmuxStream(this, lanes, ZmuxStream.preambleOf(lanes.stream())));
        });
    }

    private final Datagrams datagramView = new Datagrams(this);

    /** Session datagrams; operations throw {@link NotNegotiatedException} unless both sides enabled them. */
    public Datagrams datagrams() { return datagramView; }

    // ---- datagrams ----

    DatagramAdmission submitDatagram(Stream stream, long context, ByteBuffer payload, DatagramSendOptions options,
                                     DatagramMode mode, boolean wait, long deadline) throws IOException {
        if (wait) driver.checkBlocking();
        var submission = new PacketSubmission(stream, context, payload, options, mode, wait);
        try {
            var result = wait ? (DatagramAdmission) call(submission::attempt, submission::withdraw, deadline)
                    : submission.trySend();
            if (result == DatagramAdmission.QUEUED) payload.position(payload.limit());
            return result;
        } finally {
            submission.settle();
        }
    }

    /**
     * Sends one packet of a packet stream through the stream's core queue. The input is borrowed until admission
     * or cancellation. The future resolves to
     * {@link DatagramAdmission#QUEUED} for a datagram, or to the capsule's entry
     * once the entry was committed (or fails with why it was removed). Cancelling withdraws a capsule not committed yet: it is then never sent.
     */
    ZmuxFuture<Object> sendPacket(Stream stream, int maxPacket, long context, ByteBuffer payload,
                                  DatagramSendOptions options, DatagramMode mode) {
        java.util.Objects.requireNonNull(options);
        var entry = PacketSend.Entry.packet(context, payload, false);
        var permit = mode == DatagramMode.CAPSULE_ONLY ? null : reserveDatagram(entry.length(), false);
        return queuePacket(stream, entry, new PacketStep(stream, maxPacket, entry, options, mode, permit), permit);
    }

    /** Returns a staged capsule, or null for a datagram. No completion thread participates. */
    PacketSend.Entry trySendPacket(Stream stream, io.zmux.internal.loop.PacketQueue pending, int maxPacket, long context,
                                   ByteBuffer payload, DatagramSendOptions options, DatagramMode mode) throws IOException {
        long at = driver.now();
        var resolved = core.resolveDatagram(stream, Objects.requireNonNull(options), at);
        var entry = PacketSend.Entry.packet(context, payload, true);
        try (var permit = mode == DatagramMode.CAPSULE_ONLY ? null : reserveDatagram(entry.length(), false)) {
            var form = core.stagePacket(stream, entry, resolved, mode, refused(permit), driver.info().datagramLimit(), at);
            pending.submit(driver, stream, entry, maxPacket, resolved, form);
            consumeDatagramPermit(permit, form);
            return form == DatagramAdmission.CAPSULE ? entry : null;
        } catch (CoreException error) {
            driver.mailbox().offer(() -> core.recordPacketRefusal(stream, maxPacket, error, mode));
            throw Errors.io(error);
        }
    }

    /** Finishes the sending part of a packet stream once every packet queued before was committed. */
    ZmuxFuture<Object> finishPackets(Stream stream) {
        var marker = PacketSend.Entry.finish();
        return queuePacket(stream, marker, new PacketStep(stream, 0, marker, DatagramSendOptions.INHERIT,
                DatagramMode.CAPSULE_ONLY, null), null);
    }

    private ZmuxFuture<Object> queuePacket(Stream stream, PacketSend.Entry entry, PacketStep step, Permit permit) {
        Operation<Object> operation = new Operation<>(driver, step::attempt, op -> {
            entry.waiter(null);
            step.withdraw(op);
            if (entry.withdrawn()) core.withdrawPacket(stream, entry);
        }, null, Long.MAX_VALUE);
        // Withdrawing decides first: a capsule the owner committed cannot be cancelled any more.
        ZmuxFuture<Object> f = new ZmuxFuture<>(() -> {
            if (!entry.withdraw()) return false;
            operation.cancel();
            return true;
        });
        Runnable publish = () -> {
            if (permit != null) permit.close();
            if (operation.isCancelled()) return;
            Object reply = operation.outcome();
            try {
                if (reply instanceof Throwable) throw Errors.outcome(reply, 0);
                f.publishOrDiscard(reply);
            } catch (IOException | RuntimeException failure) {
                f.publishFailure(failure);
            }
        };
        if (!operation.onDone(publish)) publish.run();
        operation.submit();
        return f;
    }

    /** The owner's attempts of one packet-stream packet or finish marker. */
    private final class PacketStep {
        final Stream stream;
        final int maxPacket;
        final PacketSend.Entry entry;
        final DatagramSendOptions options;
        final DatagramMode mode;
        final Permit permit;
        final long at = driver.now();
        DatagramAdmission accepted;
        Runnable cancelTimer;

        void withdraw(Operation<?> op) {
            if (accepted == null) core.datagrams().cancelSendWait(op);
            if (cancelTimer != null) { cancelTimer.run(); cancelTimer = null; }
        }

        PacketStep(Stream stream, int maxPacket, PacketSend.Entry entry, DatagramSendOptions options, DatagramMode mode,
                   Permit permit) {
            this.stream = stream; this.maxPacket = maxPacket; this.entry = entry; this.options = options;
            this.mode = mode; this.permit = permit;
        }

        Object attempt(Operation<?> op) throws CoreException {
            if (accepted == null) {
                // Drain published stream bytes before PacketStream takes exclusive ownership.
                if (!stream.hasPacketFlow()) driver.lanes.hostOwnSend(stream);
                if (entry.finishMarker()) {
                    core.finishPackets(stream, entry);
                    accepted = DatagramAdmission.CAPSULE;
                } else {
                    var resolved = core.resolveDatagram(stream, options, at);
                    var admission = core.admitPacket(stream, entry, maxPacket, resolved, mode, refused(permit), op);
                    if (admission == DatagramAdmission.WAITING) {
                        core.waitDatagram(op);
                        if (resolved.deadline() != Time.NEVER)
                            cancelTimer = driver.capacityDeadline(resolved.deadline(), op::wake);
                        return Operation.PENDING;
                    }
                    accepted = admission;
                }
            }
            return packetOutcome(entry, accepted, op, permit);
        }
    }

    static Object packetOutcome(PacketSend.Entry entry, DatagramAdmission admission,
                                io.zmux.internal.core.Waiter waiter, Permit permit) throws CoreException {
        // Withdrawal can win while the owner is admitting the packet. Leave the operation
        // pending for cancel() to unregister it and purge any queued capsule.
        if (entry.withdrawn()) return Operation.PENDING;
        if (admission == DatagramAdmission.QUEUED) {
            consumeDatagramPermit(permit, admission);
            return admission;
        }
        if (entry.removed()) throw entry.error();
        if (entry.committed()) return entry;
        entry.waiter(waiter);
        return Operation.PENDING;
    }

    private final class PacketSubmission {
        final Stream stream;
        final long context;
        final DatagramSendOptions options;
        final DatagramMode mode;
        final boolean wait;
        final long at = driver.now();
        final ByteBuffer source;
        final Permit permit;
        DatagramOptions resolved;
        Runnable cancelTimer;

        PacketSubmission(Stream stream, long context, ByteBuffer payload, DatagramSendOptions options, DatagramMode mode,
                         boolean wait) {
            this.stream = stream;
            this.context = context;
            this.options = java.util.Objects.requireNonNull(options);
            this.mode = mode;
            this.wait = wait;
            source = payload.duplicate();
            permit = mode == DatagramMode.CAPSULE_ONLY ? null : reserveDatagram(source.remaining(), false);
        }

        DatagramAdmission trySend() throws IOException {
            try {
                resolved = core.resolveDatagram(stream, options, at);
                core.checkDatagram(stream, context, source.remaining(), resolved, refused(permit), driver.info().datagramLimit(), at);
                driver.queueDatagram(core.stageDatagram(stream, context, source, resolved));
            } catch (CoreException error) {
                if (error.reason() == CoreException.Reason.DATAGRAM_DROPPED || error.reason() == CoreException.Reason.MEMORY_BUDGET)
                    driver.mailbox().offer(() -> core.datagrams().recordRefusal(error));
                throw Errors.io(error);
            }
            consumeDatagramPermit(permit, DatagramAdmission.QUEUED);
            return DatagramAdmission.QUEUED;
        }

        Object attempt(Operation<?> op) throws CoreException {
            if (resolved == null) resolved = core.resolveDatagram(stream, options, at);
            var admission = core.submitDatagram(stream, context, source, resolved, mode,
                    refused(permit), wait, op);
            if (admission == DatagramAdmission.WAITING) {
                core.waitDatagram(op);
                if (resolved.deadline() != Time.NEVER)
                    cancelTimer = driver.capacityDeadline(resolved.deadline(), op::wake);
                return Operation.PENDING;
            }
            consumeDatagramPermit(permit, admission);
            return admission;
        }

        void withdraw(Operation<?> op) {
            core.datagrams().cancelSendWait(op);
            if (cancelTimer != null) { cancelTimer.run(); cancelTimer = null; }
        }

        void settle() {
            if (permit != null) permit.close();
        }
    }

    private Permit reserveDatagram(long bytes, boolean exact) {
        var limiter = driver.datagramSendLimiter();
        if (limiter == null || bytes == 0) return null;
        return exact ? Permit.tryAcquireExact(limiter, bytes) : Permit.tryAcquire(limiter, bytes, bytes);
    }

    private static boolean refused(Permit permit) { return permit != null && permit.isEmpty(); }

    ZmuxFuture<DatagramAdmission> sendDatagramAsync(Stream stream, long context, byte[] payload,
                                                   DatagramSendOptions options, CarrierCharge charge) {
        long at = driver.now();
        var permit = reserveDatagram(payload.length, false);
        return submitRelayDatagram(permit, op -> core.admitDatagram(stream, context, payload, payload.length,
                core.resolveDatagram(stream, options, at), DatagramMode.DATAGRAM_ONLY, refused(permit), false, charge));
    }

    ZmuxFuture<DatagramAdmission> sendDatagramGroupAsync(Stream stream, long context,
                                                        io.zmux.internal.core.StreamRecv.Chunk[] payloads, int largest,
                                                        long bytes, DatagramOptions options, long at, DatagramMode mode,
                                                        CarrierCharge[] charges, java.util.function.BooleanSupplier active) {
        var permit = reserveDatagram(bytes, true);
        return submitRelayDatagram(permit, op -> {
            if (!active.getAsBoolean()) throw CoreException.stream(io.zmux.internal.core.StreamError.of(
                    io.zmux.internal.core.StreamError.Kind.CLOSED_LOCALLY, stream.id()));
            return core.admitDatagramGroup(stream, context, payloads, largest, bytes, options, mode,
                    refused(permit), charges);
        });
    }

    private static void consumeDatagramPermit(Permit permit, DatagramAdmission admission) {
        if (permit != null && admission == DatagramAdmission.QUEUED) permit.consume(permit.size());
    }

    private ZmuxFuture<DatagramAdmission> submitRelayDatagram(Permit permit, Operation.Step step) {
        return submitDatagramAsync(op -> {
            var admission = (DatagramAdmission) step.attempt(op);
            consumeDatagramPermit(permit, admission);
            return admission;
        }, permit, null);
    }

    private ZmuxFuture<DatagramAdmission> submitDatagramAsync(Operation.Step step, Permit permit,
                    java.util.function.Consumer<DatagramAdmission> beforePublish) {
        var operation = new Operation<DatagramAdmission>(driver, step, null);
        var result = future(operation, reply -> {
            if (permit != null) permit.close();
            if (reply instanceof Throwable) throw Errors.outcome(reply, 0);
            var admission = (DatagramAdmission) reply;
            if (beforePublish != null) beforePublish.accept(admission);
            return admission;
        });
        if (permit != null) result.whenComplete((admission, failure) -> {
            if (operation.isCancelled()) permit.close();
        });
        operation.submit();
        return result;
    }


    /** Waits until deadline (System.nanoTime; Long.MAX_VALUE: none) for the next session datagram. */
    byte[] receiveSessionDatagram(long deadline) throws IOException {
        return (byte[]) call(this::receiveSessionDatagramStep, this::withdrawSessionDatagram, deadline);
    }

    ZmuxFuture<byte[]> receiveSessionDatagramAsync() {
        return async(this::receiveSessionDatagramStep, this::withdrawSessionDatagram, null, Long.MAX_VALUE, r -> (byte[]) r);
    }

    private Object receiveSessionDatagramStep(Operation<?> op) throws CoreException {
        byte[] d = core.datagrams().receive();
        if (d != null) return d;
        if (core.error() != null) throw CoreException.session(core.error());
        core.datagrams().waitReceive(op);
        return Operation.PENDING;
    }

    private void withdrawSessionDatagram(Operation<?> op) {
        core.datagrams().cancelReceiveWait(op);
        if (op.isDone()) core.datagrams().passReceiveWake();
    }

    // ---- pipes ----

    /** Calls {@code addPipe} with {@code PipeOptions.defaults()}. */
    public ZmuxPipe addPipe(PipeIo io) throws IOException {
        return addPipe(io, PipeOptions.defaults());
    }

    /**
     * Joins a prepared carrier as a pipe and waits until the peer attached it
     * ({@link ZmuxPipe#awaitAttached}), or with {@link PipeOptions.Builder#returnOnReply(boolean)}
     * until the Reply verified; the join timeout ({@link io.zmux.Timeouts.Builder#joinTimeout(Duration)}) bounds
     * the whole call, from its start. A pipe still unattached then is aborted and
     * {@link SocketTimeoutException} thrown; interruption aborts it as well
     * ({@link InterruptedIOException}); a pipe that fails or is removed first gives
     * {@link PipeGoneException} with the carrier's error as its cause, a refused join {@link JoinRefusedException}, a
     * memory budget without room for the carrier {@link MemoryBudgetException}, the session's end
     * the session's exception. A failed call leaves no pipe: its abort waits for the event loop at most one
     * second, as a close does, and a loop that does not answer by then gets the abort queued (it runs when the
     * loop does, or the session's end releases the pipe) while the call throws its failure. A send-only pipe is attached by a PIPE_ACK
     * that arrives on another pipe: without one that receives, the wait lasts until the deadline.
     * The supplied carrier belongs to the session from entry, including on failure.
     */
    public ZmuxPipe addPipe(PipeIo io, PipeOptions o) throws IOException {
        long deadline;
        try {
            deadline = prepareJoin(o);
        } catch (IOException | RuntimeException e) {
            Bootstrap.discard(io, e);
            throw e;
        }
        return joinCarrier(driver.addPipe(io, o.join()), o, deadline);
    }

    private long prepareJoin(PipeOptions options) throws IOException {
        driver.checkBlocking();
        long deadline = Time.add(driver.now(), core.joinDeadline());
        if (options.hold()) Errors.check(Operation.protocol(driver, op -> {
            core.requirePipeHold();
            return null;
        }, null, deadline).submit().await(Time.NEVER));
        return deadline;
    }

    ZmuxPipe joinCarrier(SessionRuntime.JoinAttempt attempt, PipeOptions options, long deadline) throws IOException {
        ZmuxPipe pipe;
        try {
            pipe = joined(attempt, deadline);
            configureJoined(pipe, options);
        } catch (IOException | RuntimeException failed) {
            Throwable winner = attempt.report(failed).join();
            if (winner == failed) throw failed;
            throw Errors.failure(winner);
        }
        var proof = pipe.attachedStep();
        var wait = Operation.protocol(driver, op -> {
            if (deadline != Time.NEVER && driver.now() >= deadline)
                return new SocketTimeoutException("join deadline expired");
            return proof.attempt(op);
        }, core::cancelPeerAttachedWait, deadline).submit();
        if (options.returnOnReply) {
            Runnable report = () -> settleAttachment(attempt, pipe, wait.outcome());
            if (!wait.onDoneIndependent(report)) report.run();
        } else {
            Throwable failure = settleAttachment(attempt, pipe, wait.await(Time.NEVER)).join();
            if (failure != null) throw Errors.failure(failure);
        }
        return pipe;
    }

    private CompletableFuture<Throwable> settleAttachment(SessionRuntime.JoinAttempt attempt, ZmuxPipe pipe, Object outcome) {
        Throwable error = switch (outcome) {
            case SocketTimeoutException ignored -> new JoinTimeoutException();
            case CoreException e -> Errors.io(e);
            case Throwable e -> e;
            default -> outcome == ZmuxPipe.MISSING ? pipe.gone() : null;
        };
        return attempt.report(error, error == null ? null : () -> cancelJoinedPipe(pipe.rawId()));
    }

    private void configureJoined(ZmuxPipe p, PipeOptions o) throws IOException {
        try {
            p.hold(o);
            if (o.settings.qualityBand == PipeUpdate.Change.SET) {
                var band = o.settings.qualityBandValue;
                p.update((band == null ? PipeUpdate.builder().noQualityBand() : PipeUpdate.builder().qualityBand(band)).build());
            }
        } catch (IOException | RuntimeException e) {
            cancelJoinedPipe(p.rawId());
            throw e;
        }
    }

    /** Ends a join setup its caller gave up on, waiting for the attempt to resolve; a pipe it created is cancelled. */
    private void abandonJoinSetup(CompletableFuture<Long> f, Throwable cause) {
        driver.cancelJoinSetup(f, cause);
        Long created = null;
        boolean resolved = false;
        boolean interrupted = false;
        while (!resolved) {
            try { created = f.get(); resolved = true; }
            catch (InterruptedException again) { interrupted = true; /* Cleanup must acknowledge the original attempt. */ }
            catch (ExecutionException failed) { resolved = true; }
        }
        if (created != null) cancelJoinedPipe(created);
        if (interrupted) Thread.currentThread().interrupt();
    }

    private ZmuxPipe joined(SessionRuntime.JoinAttempt attempt, long deadline) throws IOException {
        Object result = Operation.protocol(driver, op -> {
            if (!attempt.isDone()) {
                attempt.whenComplete((id, failure) -> driver.post(op::wake));
                return Operation.PENDING;
            }
            long id;
            try {
                id = attempt.join();
            } catch (java.util.concurrent.CancellationException cancelled) {
                return cancelled;
            } catch (java.util.concurrent.CompletionException failed) {
                return failed.getCause();
            }
            return switch (core.joinProgress(id)) {
                case CONFIRMED -> { driver.refreshPipes(); yield id; }
                case GONE -> attempt.receipt().gone();
                case PENDING -> {
                    if (core.error() != null) throw CoreException.session(core.error());
                    driver.waitPipe(op);
                    yield Operation.PENDING;
                }
            };
        }, driver::cancelPipeWait, deadline).submit().await(Time.NEVER);
        if (result instanceof Throwable failure) {
            if (attempt.isCompletedExceptionally()) throw Errors.failure(failure);
            Throwable cause = failure instanceof SocketTimeoutException ? new JoinTimeoutException() : failure;
            abandonJoinSetup(attempt, cause);
            throw Errors.failure(cause);
        }
        return new ZmuxPipe(this, (long) result, attempt.confirmation(), attempt.receipt());
    }

    /**
     * Aborts a joined pipe whose call failed, waiting for the loop at most as long as a close
     * does (one second): a loop stuck longer cannot hold the calling thread. The abort is queued
     * on the loop either way and runs when the loop does (or the session's end releases the
     * pipe); the caller's own failure is reported regardless. True when it ran within the bound.
     */
    boolean cancelJoinedPipe(long id) {
        var done = new CompletableFuture<Void>();
        CompletableFuture<?> wait = driver.executeCarrier(() -> {
            try { abandon(id); done.complete(null); } catch (Throwable error) { done.completeExceptionally(error); }
        }) ? done : driver.closedFuture();
        return awaitBounded(wait, io.zmux.internal.core.Session.closeLimit);
    }

    /** Waits for f at most nanos (uninterruptibly, keeping the flag); true when it completed. */
    static boolean awaitBounded(CompletableFuture<?> f, long nanos) {
        boolean interrupted = false;
        long end = System.nanoTime() + nanos;
        try {
            while (true) {
                long left = end - System.nanoTime();
                if (left <= 0) return f.isDone();
                try {
                    f.get(left, TimeUnit.NANOSECONDS);
                    return true;
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (ExecutionException e) {
                    return true;
                } catch (TimeoutException e) {
                    return false;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void abandon(long id) {
        try {
            core.removePipe(id, false);
        } catch (CoreException ignored) {
            // Already gone.
        }
    }

    /** The current handle for an attachment, including bootstrap pipe 0. Null if absent. */
    public ZmuxPipe pipe(long id) {
        var receipt = driver.receipt(id);
        return receipt == null ? null : new ZmuxPipe(this, id, driver.confirmation(id), receipt);
    }

    /** The attachments as of the loop's last round; no I/O. Works on every session. */
    public List<ZmuxPipe> pipes() {
        return driver.pipeSnapshot().stream().map(i -> new ZmuxPipe(this, i.pipe().value())).collect(Lists.toList());
    }

    /**
     * Whether a local join may start now: the attachments this endpoint joined that have neither failed nor been retired are below
     * the steady attachment limit, the join keys are in place and no join backoff runs; only once the unretired attachments it joined reach
     * the attachment limit including Join headroom, the session must also be suspended with an attachment the cap may displace for a join that fills a
     * missing direction.
     */
    boolean joinReady() throws IOException {
        return (Boolean) run(op -> core.joinReady());
    }

    private final io.zmux.adapter.SessionAdapter adapterView = io.zmux.internal.spi.AdapterPorts.session(this::joinReady);

    /**
     * The operations only a carrier adapter needs: join readiness. The end-to-end declaration belongs to the application.
     */
    public io.zmux.adapter.SessionAdapter adapter() {
        return adapterView;
    }

    // The runtime settings as last set, read back by their getters (the session applies them on its loop).
    private volatile Scheduler scheduler;
    private static void requireOutbound(Direction direction) {
        if (Objects.requireNonNull(direction) != Direction.OUTBOUND) throw new IllegalArgumentException("only outbound scheduling is supported");
    }
    private volatile QualityBand qualityBand;
    private volatile CapacityFloor capacityFloor;

    // ---- session ----

    private Duration ping(long deadline) throws IOException {
        return Duration.ofNanos((Long) call(pingStep(), op -> core.keepAlive().cancelWait(op), deadline));
    }

    private Operation.Step pingStep() {
        long[] ticket = {-1};
        return op -> {
            if (ticket[0] < 0) ticket[0] = core.ping(op);
            long r = core.pingResult(ticket[0]);
            if (r >= 0) return r;
            core.ping(op);
            return Operation.PENDING;
        };
    }

    /** Waits for the next session event. Concurrent callers each receive different events. */
    public SessionEvent nextEvent() throws IOException {
        return nextEvent(Long.MAX_VALUE);
    }

    /** Waits at most timeout for the next session event; {@link SocketTimeoutException} after it. */
    public SessionEvent nextEvent(Duration timeout) throws IOException {
        return nextEvent(deadline(timeout));
    }

    private SessionEvent nextEvent(long deadline) throws IOException {
        return (SessionEvent) call(eventStep(), driver::cancelEventWait, deadline);
    }

    /** Like {@link #nextEvent()} without blocking. */
    public ZmuxFuture<SessionEvent> nextEventAsync() {
        return async(eventStep(), driver::cancelEventWait, null, Long.MAX_VALUE, r -> (SessionEvent) r);
    }

    private Operation.Step eventStep() {
        return op -> {
            while (true) {
                Object ev = driver.pollEvent(op);
                if (ev == null) break;
                SessionEvent event = ev instanceof SessionRuntime.RetiredPipes(long retired, long failed, long closed, List<Long> last)
                        ? new SessionEvent.PipesRetired(retired, failed, closed, last.stream().map(PipeId::of).collect(Lists.toList()))
                        : ev instanceof SessionEvent application ? application : Events.publicEvent((Event) ev);
                if (event != null) { driver.cancelEventWait(op); return event; }
            }
            if (core.state() == SessionState.CLOSED) {
                driver.cancelEventWait(op);
                throw CoreException.session(core.error());
            }
            return Operation.PENDING;
        };
    }

    /** The first local close or abort supplies the error for accepts during the flush. */
    private record Ending(io.zmux.internal.core.SessionError error, CompletableFuture<Void> done) {
        Ending(long code, byte[] reason, CompletableFuture<Void> done) {
            this(io.zmux.internal.core.SessionError.application(code,
                    new String(reason, java.nio.charset.StandardCharsets.UTF_8), false), done);
        }
    }
    private final java.util.concurrent.atomic.AtomicReference<Ending> ending = new java.util.concurrent.atomic.AtomicReference<>();
    /** An abort was called: a close still flushing stops. */
    private volatile boolean aborted;

    /** The largest reason a close or an abort sends, in bytes of UTF-8. */
    static final int MAX_REASON_BYTES = io.zmux.internal.wire.Utf8.MAX_REASON;

    /**
     * Closes gracefully without error: {@link #close(long, String)} with code 0 and an empty
     * reason. try-with-resources calls it on every exit, since {@code AutoCloseable.close} cannot
     * tell whether the block threw; an application that wants an abort on an exception calls
     * {@link #abort} in its {@code catch}.
     */
    @Override
    public void close() {
        closeWith(0, EMPTY_REASON);
    }

    /**
     * Closes gracefully with an application error code and reason, which the peer sees as
     * {@link SessionError.ApplicationClosed}: the data, finishes and resets the streams have
     * written and not yet sent are sent first, as far as flow control and the carriers allow, so that it reaches the peer
     * ahead of the code; then CONNECTION_CLOSE is handed to the carrier of every usable outbound
     * pipe (written to it; for a socket, taken into its send buffer). Open streams are not waited
     * for: they fail locally with the session's error. Returns once CONNECTION_CLOSE has been
     * handed over, at once when no pipe can carry it. The one-second close budget includes
     * flushing, waiting for acknowledgement of earlier records across lanes or pipes and handing
     * over CONNECTION_CLOSE. Output left at the deadline is discarded. Each
     * pipe's write side is then shut down and its inbound side read until the peer ends it or the
     * linger timeout passes, in the background. The process may exit once it returned;
     * {@link #closed()} completes at the session's whole end.
     *
     * <p>close and {@link #abort} are idempotent: the first call of either decides the code, the
     * reason and what is sent; a later call of either sends nothing more and returns no later than
     * the first, except that an abort while a close is still flushing discards what remains
     * unsent and returns at once. On an ended session it returns at once. Interruption does not
     * cut the wait short (the flag is kept). On the session's event-loop or callback thread it
     * returns at once and the same close (flush included, within the same bound) runs in the
     * background.
     *
     * @param code an application error code, from 0 to 2<sup>62</sup> - 1
     * @param reason the reason; beyond 1024 bytes of UTF-8 it is cut at a character boundary
     * @throws IllegalArgumentException when code is outside its range
     */
    public void close(long code, String reason) {
        closeWith(checkCode(code), reasonBytes(reason));
    }

    private static final byte[] EMPTY_REASON = new byte[0];

    static long checkCode(long code) {
        if (code < 0 || code > io.zmux.internal.wire.VarInt.MAX) throw new IllegalArgumentException("application error code outside 0 to 2^62 - 1");
        return code;
    }

    static byte[] reasonBytes(String reason) {
        return io.zmux.internal.wire.Utf8.truncate(Objects.requireNonNull(reason, "reason"), MAX_REASON_BYTES);
    }

    private void closeWith(long code, byte[] reason) {
        CompletableFuture<Void> mine = new CompletableFuture<>();
        Ending first = Atomics.setIfNull(ending, new Ending(code, reason, mine));
        if (first != null) {
            if (driver.mayBlock()) awaitUninterruptibly(first.done(), io.zmux.internal.core.Session.closeLimit + io.zmux.internal.core.Session.closeCeiling());
            return;
        }
        driver.post(core.streams()::wakeAcceptWaiters);
        if (!driver.mayBlock()) {
            // Never blocks the loop or the callbacks: the flush and the hand-off wait elsewhere.
            ZmuxThreads.start("zmux-close", () -> {
                try { closeGracefully(code, reason); } finally { mine.complete(null); }
            });
            return;
        }
        try {
            closeGracefully(code, reason);
        } finally {
            mine.complete(null);
        }
    }

    private void closeGracefully(long code, byte[] reason) {
        long limit = io.zmux.internal.core.Session.closeLimit;
        // Bound the blocking close call even if the protocol clock or the owner stops progressing.
        long deadline = System.nanoTime() + limit;
        // The flush: until nothing written is unsent, an abort, or the bound less a tenth kept for
        // the hand-off, so that CONNECTION_CLOSE still goes out after data the peer's credit held back.
        long flushEnd = deadline - limit / 10;
        long pause = TimeUnit.MICROSECONDS.toNanos(200);
        while (!aborted && System.nanoTime() - flushEnd < 0) {
            // Not await: it waits for a queued operation's first attempt, which a stalled loop never makes.
            var op = new Operation<>(driver, o -> core.flushable(), null).submit();
            if (!op.awaitUninterruptibly(flushEnd) && op.cancel()) break;
            if (!Boolean.TRUE.equals(op.outcome())) break;
            java.util.concurrent.locks.LockSupport.parkNanos(Num.clamp(flushEnd - System.nanoTime(), 0, pause));
            pause = Math.min(pause * 2, TimeUnit.MILLISECONDS.toNanos(10));
        }
        // Ends the close at once: on a loop that has not run the hand-off yet it closes as well.
        Runnable endNow = () -> {
            core.closeBounded(code, reason, 0, driver.now());
            core.endClose();
        };
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            driver.post(endNow);
            return;
        }
        // The hand-off; the half-close and the linger then run on the loop.
        var op = new Operation<>(driver, o -> {
            core.closeBounded(code, reason, left, driver.now());
            return core.waitCloseHandedOff(o) ? true : Operation.PENDING;
        }, core::cancelCloseHandOffWait);
        op.submit();
        // The core bounds the coverage wait and hand-off. This covers a lagging loop.
        if (!op.awaitUninterruptibly(System.nanoTime() + io.zmux.internal.core.Session.closeCeiling())) {
            // The loop's own bound ends the close as well; this covers a loop that lags behind it.
            driver.post(endNow);
            op.awaitUninterruptibly(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50));
            op.cancel();
        }
    }

    /**
     * Ends the session at once with an application error: CONNECTION_CLOSE with code and reason
     * is written on each usable outbound pipe whose carrier takes it without waiting, data not yet
     * sent is discarded, and open streams fail locally with the session's error. Returns without
     * waiting for any carrier; the carriers are shut down in the background as after a close. Code
     * 0 is allowed; an abort differs from {@link #close(long, String)} with the same code only in
     * what is drained. Idempotent with close: an abort after either sends nothing more and changes
     * neither the code nor the reason, except that one while a close is still flushing ends the
     * flush at once (the close's code and reason still go out).
     *
     * @param code an application error code, from 0 to 2<sup>62</sup> - 1
     * @param reason the reason; beyond 1024 bytes of UTF-8 it is cut at a character boundary
     * @throws IllegalArgumentException when code is outside its range
     */
    public void abort(long code, String reason) {
        checkCode(code);
        byte[] r = reasonBytes(reason);
        aborted = true;
        if (!ending.compareAndSet(null, new Ending(code, r, CompletableFuture.completedFuture(null)))) {
            // A close still flushing: it stops and closes; the first close's code stands.
            return;
        }
        startClose(code, r, io.zmux.internal.core.Session.closeLimit);
    }

    private static void awaitUninterruptibly(CompletableFuture<?> f, long nanos) {
        boolean interrupted = false;
        long end = System.nanoTime() + nanos;
        try {
            while (true) {
                long left = end - System.nanoTime();
                if (left <= 0) return;
                try {
                    f.get(left, TimeUnit.NANOSECONDS);
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (TimeoutException | ExecutionException e) {
                    return;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /**
     * Aborts unless the establishing input was applied before deadline (session time), judged on the owner after the
     * input it already read.
     */
    void abortUnlessEstablishedBefore(long deadline) {
        driver.post(() -> {
            var at = core.establishedAt();
            if (at.isEmpty() || at.getAsLong() - deadline >= 0) abort(0, "");
        });
    }

    /** Starts a close without waiting; the loop bounds the hand-off. */
    private void startClose(long code, byte[] reason, long limit) {
        driver.post(() -> core.closeBounded(code, reason, limit, driver.now()));
    }

    /**
     * Closes gracefully with code and reason: GOAWAY when in use, then CONNECTION_CLOSE with them
     * once no stream remains. Returns when the session is closed. A stream remains until both its
     * parts have ended: the application has read its end (FIN or reset) and the peer has
     * acknowledged the sending part's end ({@link ZmuxStream#finish()} or a reset); its handle
     * need not be closed. Interruption closes the session as {@link #close(long, String)} does and
     * throws {@link InterruptedIOException}. An incomplete stream drain or unconfirmed carrier handoff
     * throws {@link DrainIncompleteException}. A clean peer close succeeds when local reliable
     * output and FINs have reached the carrier. A peer error or session failure throws
     * {@link SessionClosedException}, with any drain failure suppressed.
     *
     * @param code an application error code, from 0 to 2<sup>62</sup> - 1
     * @param reason the reason; beyond 1024 bytes of UTF-8 it is cut at a character boundary
     */
    public void shutdown(long code, String reason) throws IOException {
        shutdownWithin(code, reason, Long.MAX_VALUE);
    }

    /**
     * {@link #shutdown(long, String)} bounded by timeout: once it expires the session closes at
     * once, through {@link #close(long, String)}'s hand-off with the same code and reason, and the
     * call throws {@link java.net.SocketTimeoutException}. An unconfirmed handoff throws
     * {@link DrainIncompleteException}.
     */
    public void shutdown(long code, String reason, Duration timeout) throws IOException {
        shutdownWithin(code, reason, deadline(Objects.requireNonNull(timeout, "timeout")));
    }

    private void shutdownWithin(long code, String reason, long deadline) throws IOException {
        driver.checkBlocking();
        var completion = shutdownAsync(code, reason);
        try {
            if (deadline == Long.MAX_VALUE) completion.get();
            else completion.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            completion.cancel(false);
            throw new java.net.SocketTimeoutException("session shutdown timed out");
        } catch (InterruptedException e) {
            completion.cancel(false);
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted");
        } catch (ExecutionException e) {
            throw Errors.failure(e.getCause());
        }
    }

    /** Validates code and reason and starts the graceful close; returns the reason's bytes. */
    private byte[] startShutdown(long code, String reason) {
        checkCode(code);
        byte[] r = reasonBytes(reason);
        driver.post(() -> core.shutdown(code, r));
        return r;
    }

    /**
     * {@link #shutdown(long, String)} without blocking: completes once the session is closed.
     * Completing the future from outside (cancel, {@link ZmuxFuture#orTimeout},
     * {@link ZmuxFuture#completeOnTimeout}) is the shutdown's bound: the session then closes at
     * once as {@link #close(long, String)} does, in the background.
     */
    public ZmuxFuture<Void> shutdownAsync(long code, String reason) {
        byte[] r = startShutdown(code, reason);
        return ZmuxFuture.of(driver.closedFuture().thenApply(e -> verifyDrain(driver)),
                // Not on the thread that completed the future (the JDK's delay thread for orTimeout): close may wait for a flush.
                () -> ZmuxThreads.start("zmux-shutdown", () -> closeWith(code, r)));
    }

    static Void verifyDrain(io.zmux.internal.loop.SessionRuntime runtime) {
        var core = runtime.core();
        var terminal = core.shutdownError();
        boolean incomplete = core.drainOutcome() != DrainOutcome.HANDED_OFF;
        boolean failed = terminal != null && switch (terminal.kind()) {
            case APPLICATION -> terminal.remote() && terminal.code() != 0;
            case TRANSPORT -> terminal.code() != 0;
            default -> true;
        };
        if (failed) {
            var failure = new SessionClosedException(Errors.session(terminal));
            if (incomplete) failure.addSuppressed(new DrainIncompleteException());
            throw new java.util.concurrent.CompletionException(failure);
        }
        if (incomplete) {
            throw new java.util.concurrent.CompletionException(terminal == null
                    ? new DrainIncompleteException() : new DrainIncompleteException(Errors.session(terminal)));
        }
        return null;
    }

    /**
     * Completes with the session's error at its whole end, on the session's completion context:
     * once every pipe's inbound side has ended (the peer read CONNECTION_CLOSE and ended its side
     * of the carrier) or the linger timeout has expired, whichever comes first, and the closed
     * carriers were released (their reader and writer ended). Completing before the linger timeout
     * thus confirms that the peer read the close. To wait for "delivered or given up after d", bound
     * the wait itself: {@code closed().get(d, unit)}, or {@code closed().orTimeout(d, unit)} on a
     * stage; such a timeout changes nothing in the session, whose linger goes on and ends the
     * carriers. After the peer's close, the whole end also waits, within the same linger bound,
     * until the application has read what arrived before the close on the streams it opened or
     * accepted.
     */
    public ZmuxFuture<SessionError> closed() {
        return ZmuxFuture.of(driver.closedFuture().thenApply(Errors::session), null);
    }

    /** Waits for the session's whole end, as {@link #closed()} tells it, and returns why. */
    public SessionError awaitClosed() throws IOException {
        driver.checkBlocking();
        try {
            return Errors.session(driver.closedFuture().get());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted");
        } catch (ExecutionException e) {
            throw Errors.failure(e.getCause());
        }
    }

    /** {@link #awaitClosed()} bounded by timeout: {@link SocketTimeoutException} after it, the session unchanged. */
    public SessionError awaitClosed(Duration timeout) throws IOException {
        driver.checkBlocking();
        long nanos = Math.max(1, io.zmux.internal.core.Time.nanos(Objects.requireNonNull(timeout, "timeout")));
        try {
            return Errors.session(driver.closedFuture().get(nanos, TimeUnit.NANOSECONDS));
        } catch (TimeoutException e) {
            throw new SocketTimeoutException("session not closed within " + timeout);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted");
        } catch (ExecutionException e) {
            throw Errors.failure(e.getCause());
        }
    }

    /** Whether the session is closed or closing. */
    public boolean isClosed() {
        return driver.closedFuture().isDone() || error().isPresent();
    }

    /**
     * Why the session ends, present once it is closing: before any operation fails for it, and before
     * its whole end ({@link #closed()}).
     */
    public Optional<SessionError> error() {
        io.zmux.internal.core.SessionError e = driver.error();
        return e == null ? Optional.empty() : Optional.of(Errors.session(e));
    }

    /** The session's identity in this process, the one {@link Tracer} callbacks carry. */
    public SessionId id() { return driver.id(); }

    /** Low-cost counters, independent of the full statistics snapshot. */
    public SessionMeter meter() { return driver.meter(); }

    /** The negotiation results as of the session loop's last round: a snapshot, no I/O. */
    public ConnectionInfo info() {
        var i = driver.info();
        long[] g = i.goAway();
        return new ConnectionInfo(i.established(), i.initiator(), ConnectionInfo.QMUX_VERSION, applicationProtocol,
                i.idleTimeout() == 0 ? Optional.empty() : Optional.of(Duration.ofNanos(i.idleTimeout())),
                Optional.ofNullable(driver.bootstrapTls()), i.peerIsZmux(), i.localDatagrams(), i.peerDatagrams(),
                i.localResetStreamAt(), i.peerResetStreamAt(), i.multipath(), i.pipeAck(), i.resume(),
                i.joinSecurityUnavailable(), i.joinPending(), i.suspended(),
                g == null ? Optional.empty() : Optional.of(new ConnectionInfo.GoAway(g[0], g[1], g[2])),
                DatagramPath.session(i),
                i.preamble(), i.priority(), i.datagramFlows(), i.lanesToPeer(), io.zmux.internal.join.Mode.record(i.weakestMode()));
    }

    /**
     * The session's counters as of its loop's last round: a snapshot, no I/O. Bytes a
     * write just put in its stream's lane are counted once the loop took them.
     */
    public SessionStats stats() {
        return SessionStats.of(core.drainOutcome(), driver.stats(), carrierKind(), carrierTries(), driver.now());
    }

    /** The number of the latest carrier tries the statistics keep. */
    static final int CARRIER_TRIES_KEPT = 64;

    /** The carrier kind a carrier choice chose last; null: none. */
    CarrierKind carrierKind() { synchronized (carrierTries) { return carrier; } }

    /** The variant a carrier choice chose last; "" before a choice or without a label. */
    String carrierVariant() { synchronized (carrierTries) { return carrierVariant; } }

    private java.util.List<CandidateResult> carrierTries() { synchronized (carrierTries) { return java.util.List.copyOf(carrierTries); } }

    /** The key of a candidate's event in the event queue (the event key table): its carrier kind and variant. */
    private record CandidateKey(CarrierKind kind, String variant) {}

    /** Records tries of candidates and, when chosen is not null, the choice of kind: in the statistics and as events. */
    void reportCarrier(java.util.List<CandidateResult> results, CarrierKind chosen, String variant) {
        synchronized (carrierTries) {
            carrierTries.addAll(results);
            if (carrierTries.size() > CARRIER_TRIES_KEPT) carrierTries.subList(0, carrierTries.size() - CARRIER_TRIES_KEPT).clear();
            if (chosen != null) { carrier = chosen; carrierVariant = variant; }
        }
        driver.post(() -> {
            for (CandidateResult r : results) driver.addApplicationEvent(new CandidateKey(r.kind(), r.variant()), new SessionEvent.CarrierCandidate(r));
            if (chosen != null) driver.addApplicationEvent(SessionEvent.CarrierChosen.class, new SessionEvent.CarrierChosen(chosen, variant));
        });
    }

    /**
     * Ends the session without CONNECTION_CLOSE when the peer has not been heard from: its
     * carriers close at once. False when the peer was heard from (the session goes on).
     */
    boolean abandonHandshake() throws IOException {
        try {
            return (Boolean) run(op -> core.abandon());
        } catch (SessionClosedException e) {
            return true;
        }
    }

    /** Waits for the current peer's parameters, for example after {@link Zmux#startEarly}. */
    public void awaitEstablished() throws IOException { awaitEstablished(Long.MAX_VALUE); }

    /** Waits for establishment up to the supplied bound. */
    public void awaitEstablished(Duration timeout) throws IOException {
        awaitEstablished(deadline(timeout));
    }

    /**
     * Waits until the peer's parameters arrived; throws when the session ended, also when it ended
     * at or after their arrival (a failure processing them, such as an exporter read, ends it in the
     * same step, and an operation submitted after the end fails the same way).
     */
    void awaitEstablished(long deadline) throws IOException {
        call(op -> {
            if (core.error() != null) throw CoreException.session(core.error());
            if (core.established()) return true;
            core.waitEstablished(op);
            return Operation.PENDING;
        }, null, deadline);
    }

    private final Membership membershipView = new Membership();

    /** Returns this session's stable membership view. */
    public Membership membership() { return membershipView; }

    /** Live membership operations on the enclosing session. */
    public final class Membership {
        private Membership() {}

        /** Reserves capacity against an observed policy for a manual change. */
        public CapacityChange beginChange(ChangeRequest request) throws IOException {
            return io.zmux.internal.control.TransactionState.begin(ZmuxSession.this, request);
        }

        /** The live member containing this attachment, if any. */
        public java.util.Optional<MemberId> memberOf(PipeId pipe) {
            return core.memberOf(Objects.requireNonNull(pipe));
        }

        /** Reads coverage, members and occupancy in one session owner turn. */
        public CapacitySnapshot capacity() throws IOException {
            return (CapacitySnapshot) run(op -> capacityOnOwner());
        }

        /** Waits for a later capacity snapshot without cancelling the underlying session or attempts. */
        public ZmuxFuture<CapacitySnapshot> capacityChanged(long observed) {
            return async(op -> core.waitCapacity(observed, op) ? capacityOnOwner() : Operation.PENDING,
                    core::cancelCapacityWait, null, Long.MAX_VALUE, value -> (CapacitySnapshot) value);
        }

        /**
         * Identifies the bootstrap dialer for a carrier of role {@link Role#AUTO}; a known designation
         * cannot be reversed. For applications that learn the dialer outside zmux.
         *
         * @throws IllegalStateException when the other designation is already known
         */
        public void designateDialer(boolean local) throws IOException {
            boolean accepted = (Boolean) run(op -> {
                var role = core.transportRole();
                if (role != io.zmux.internal.core.CoreConfig.Role.AUTO) {
                    return local == (role == io.zmux.internal.core.CoreConfig.Role.INITIATOR);
                }
                if (designatedDialer == null) designatedDialer = local;
                return designatedDialer == local;
            });
            if (!accepted) throw new IllegalStateException("bootstrap dialer is already known");
        }

        /** Re-checks every pipe after a suspected path change. */
        public void revalidatePipes() throws IOException {
            run(op -> {
                core.revalidatePipes(0, true);
                return true;
            });
        }

        /** Returns the policy installed on the session owner. */
        public SessionPolicy sessionPolicy() {
            return driver.sessionPolicy();
        }

        /**
         * Installs a newer policy. Changes to the authorizer apply to subsequent Joins.
         * A policy requesting revocation also advances the authorization generation and drains
         * earlier peer-joined attachments.
         */
        public void setSessionPolicy(SessionPolicy policy) throws IOException {
            var ownerPolicy = Objects.requireNonNull(policy, "sessionPolicy").core();
            var rejection = (IllegalArgumentException) run(op -> {
                try {
                    driver.setSessionPolicy(ownerPolicy, policy);
                    return null;
                } catch (IllegalArgumentException invalid) {
                    return invalid;
                }
            });
            if (rejection != null) throw rejection;
        }
    }

    private final Observation observationView = new Observation();

    /** Returns this session's stable observation view. */
    public Observation observation() { return observationView; }

    /** Live observation operations on the enclosing session. */
    public final class Observation {
        private Observation() {}

        /** The outbound capacity floor; empty when cleared or never set. */
        public java.util.Optional<CapacityFloor> capacityFloor() { return java.util.Optional.ofNullable(capacityFloor); }

        /** Clears the capacity floor: no more capacity events. */
        public void clearCapacityFloor() throws IOException {
            run(op -> { core.setCapacityFloor(0, CapacityFloor.DEFAULT_RECOVERY_RATIO); capacityFloor = null; return true; });
        }

        /** Clears the default quality event band: pipes without their own band report nothing. */
        public void clearQualityBand() throws IOException {
            run(op -> { core.clearQualityBand(-1); qualityBand = null; return true; });
        }

        /** Sends a QX_PING request (or joins the outstanding one) and returns the round-trip time. */
        public Duration ping() throws IOException {
            return ZmuxSession.this.ping(Long.MAX_VALUE);
        }

        /** Like {@link #ping()}, waiting at most timeout; {@link SocketTimeoutException} after it. */
        public Duration ping(Duration timeout) throws IOException {
            return ZmuxSession.this.ping(deadline(timeout));
        }

        /** Like {@link #ping()} without blocking. */
        public ZmuxFuture<Duration> pingAsync() {
            return async(pingStep(), op -> core.keepAlive().cancelWait(op), null, Long.MAX_VALUE, r -> Duration.ofNanos((Long) r));
        }

        /** Snapshots as of the loop's last round, including pipe 0. */
        public List<PipeStats> pipeStats() {
            return driver.pipeStatsSnapshot();
        }

        /** The default quality event band of outbound pipes; empty when cleared or never set. */
        public java.util.Optional<QualityBand> qualityBand() { return java.util.Optional.ofNullable(qualityBand); }

        /**
         * Sets the outbound capacity floor, with hysteresis; it reports at once when the capacity is below it. The
         * floor's values were checked when it was built; the IOException is the session's: it failed or closed.
         */
        public void setCapacityFloor(CapacityFloor floor) throws IOException {
            Objects.requireNonNull(floor);
            run(op -> { core.setCapacityFloor((double) floor.rate(), floor.recoveryRatio()); capacityFloor = floor; return true; });
        }

        /** Sets the default quality event band of outbound pipes; a pipe's own band ({@link PipeUpdate}) wins. */
        public void setQualityBand(QualityBand band) throws IOException {
            Objects.requireNonNull(band);
            run(op -> { core.setQualityBand(-1, band.rttNanos(), band.rawRateRatio(), band.minIntervalNanos()); qualityBand = band; return true; });
        }

        /** Feedback in the send direction from the reported pipe and channel. */
        public java.util.Optional<DatagramPathFeedback> datagramFeedback(PipeId pipe, DatagramPathFeedback.Channel channel) throws IOException {
            java.util.Objects.requireNonNull(pipe);
            java.util.Objects.requireNonNull(channel);
            var sample = (io.zmux.internal.core.Datagrams.FeedbackSnapshot) run(op ->
                    core.datagrams().feedback(pipe.value(), channel == DatagramPathFeedback.Channel.NATIVE));
            if (sample == null) return Optional.empty();
            boolean timed = sample.rttSamples() != 0;
            return Optional.of(new DatagramPathFeedback(pipe, channel, sample.acknowledged(), sample.pending(), sample.expired(),
                    sample.unknown(), sample.rttSamples(),
                    timed ? Optional.of(Duration.ofNanos(sample.roundTripNanos())) : Optional.empty(),
                    timed ? Optional.of(Duration.ofNanos(sample.sampleAgeNanos())) : Optional.empty()));
        }
    }

    private final Security securityView = new Security();

    /** Returns this session's stable security view. */
    public Security security() { return securityView; }

    /** Live security operations on the enclosing session. */
    public final class Security {
        private Security() {}

        /**
         * Starts a session epoch exchange at once when the session is
         * Stable, or right after the one in progress; {@link SessionEvent.EpochCommitted} and
         * {@link SessionEvent.EpochDeleted} report it. Ordinary rotation also follows the policy
         * ({@link io.zmux.EpochPolicy.Builder#period(Duration)}, {@link io.zmux.EpochPolicy.Builder#joins(long)},
         * {@link io.zmux.EpochPolicy.Builder#afterFirstPipe(boolean)}, {@link io.zmux.EpochPolicy.Builder#afterResume}).
         *
         * @throws NotNegotiatedException without multipath
         * @throws JoinPendingException before the session has its join keys
         */
        public void advanceEpoch() throws IOException {
            run(op -> { core.advanceEpoch(); return null; });
        }

        /**
         * States that the host has proven pipe 0 end to end: local, sends nothing. Until
         * then a session without a secure first pipe has no join keys: local joins fail with
         * {@link JoinPendingException} and the peer's are held. With a secure first pipe, a no-op.
         */
        public void declareEndToEnd() throws IOException {
            run(op -> { driver.declareEndToEnd(); return null; });
        }

        /** The epoch new local joins use. */
        public long epoch() throws IOException {
            return (Long) run(op -> core.epoch());
        }

        /**
         * Keying material (RFC 5705, RFC 8446) of the innermost end-to-end handshake of
         * the bootstrap carrier, its {@link io.zmux.carrier.PipeIo.Capabilities#exporter() exporter};
         * for a split bootstrap over two connections the uplink's value followed by the downlink's,
         * 2 × length bytes. Both ends obtain the same value.
         *
         * @throws IllegalArgumentException for a negative length or a label of zmux's own ({@code EXPORTER-zmux-})
         * @throws NoExporterException when the carrier has none
         * @throws IOException while its handshake is incomplete
         */
        public byte[] exportKeyingMaterial(String label, byte[] context, int length) throws IOException {
            java.util.Objects.requireNonNull(label, "label");
            if (label.startsWith("EXPORTER-zmux-")) throw new IllegalArgumentException("exporter label " + label + " is reserved");
            if (length < 0) throw new IllegalArgumentException("negative exporter length");
            if (!driver.bootExporterPresent()) throw new NoExporterException();
            byte[] v = driver.exportKeyingMaterial(label, context, length);
            if (v == null) throw new NotEstablishedException();
            return v;
        }

        /**
         * A 32-byte value that identifies this session, the same at both ends, to include in an
         * authentication transcript; public, no secret. Empty before
         * establishment and when multipath is not in use.
         */
        public Optional<byte[]> sessionBinding() throws IOException {
            return Optional.ofNullable((byte[]) run(op -> core.sessionBinding()));
        }

        /**
         * Supplies the {@link PipeAuth.Builder#deferredPsk(boolean) deferred PSK}, at least 16 bytes, once: the join keys
         * are derived from it (with the exporter when both are selected) and the peer's held joins go
         * on. Before establishment it is kept for the negotiation, and dropped and cleared when that
         * does not select it. The caller keeps psk.
         *
         * @throws IllegalArgumentException without a deferred PSK or for a shorter PSK
         * @throws JoinSecretSetException when it was supplied already
         * @throws NotNegotiatedException after an establishment that did not select the PSK
         */
        public void setJoinSecret(byte[] psk) throws IOException {
            if (psk == null || psk.length < 16) throw new IllegalArgumentException("PSK shorter than 16 bytes");
            if (!core.config().deferredPsk()) throw new IllegalArgumentException("setJoinSecret without a deferred PSK");
            byte[] copy = psk.clone();
            try {
                run(op -> {
                    driver.setJoinSecret(copy);
                    return true;
                });
            } finally {
                java.util.Arrays.fill(copy, (byte) 0);
            }
        }

        /**
         * Returns the encoded limits of an established plain QMux peer, for storage with
         * that carrier's resumption context. An empty result means no plain QMux limits
         * are available.
         */
        public Optional<byte[]> rememberedParameters() throws IOException {
            return Optional.ofNullable((byte[]) run(op -> {
                var peer = core.peerParams();
                return peer == null || peer.isZmux() ? null : peer.rememberedForEarlyData().toBytes();
            }));
        }
    }

    private final Shaping shapingView = new Shaping();

    /** Returns this session's stable shaping view. */
    public Shaping shaping() { return shapingView; }

    /** Live shaping operations on the enclosing session. */
    public final class Shaping {
        private Shaping() {}

        /**
         * Installs a factory and its session budget, enabling shaping when it was disabled; a null supplier gives
         * Lightweight. The budget supplier runs on the caller.
         */
        public void setShaper(io.zmux.shaping.ShaperFactory factory,
                              java.util.function.Supplier<io.zmux.shaping.ShapingBudget> budget) throws IOException {
            var bounds = ZmuxConfig.askBudget(budget);
            run(op -> {
                driver.installShaper(factory, bounds);
                return true;
            });
        }

        /** The direction budget in force: the one installed, else Lightweight; null while shaping is disabled ({@link #disable}). */
        public io.zmux.shaping.ShapingBudget budget() throws IOException {
            return (io.zmux.shaping.ShapingBudget) run(op -> core.shapingBudget());
        }

        /**
         * Disables shaping on the session's send direction. Every account freezes, the local ones included, and keeps its
         * balance and readings; records, native datagrams, Join messages and peer quality reports go as they would
         * unshaped. {@link #setShaper} enables it again, and the accounts continue by name without a second initial.
         */
        public void disable() throws IOException {
            run(op -> {
                driver.disableShaping();
                return true;
            });
        }

        /** The shaping limits the session holds: the last set ({@link #setLimits}), else the configured. Local state: it never fails or waits. */
        public io.zmux.shaping.ShapingLimits limits() { return shapingLimits; }

        /** The session's shaping readings. */
        public io.zmux.shaping.ShapingMeters meters() throws IOException {
            return (io.zmux.shaping.ShapingMeters) run(op -> core.shapingMeters());
        }

        /**
         * Replaces the session's shaping limits, tightened or loosened; they are never sent. What was
         * spent stays spent.
         */
        public void setLimits(io.zmux.shaping.ShapingLimits l) throws IOException {
            java.util.Objects.requireNonNull(l, "l");
            run(op -> { core.setShapingLimits(l); shapingLimits = l; return true; });
        }

        /** The shaping counters as of the loop's last round; no I/O. */
        public io.zmux.shaping.ShapingStats stats() {
            var s = driver.shapingStats();
            return s == null ? io.zmux.shaping.ShapingStats.ZERO : s;
        }
    }

    private final Tuning tuningView = new Tuning();

    /** Returns this session's stable tuning view. */
    public Tuning tuning() { return tuningView; }

    /** Live tuning operations on the enclosing session. */
    public final class Tuning {
        /** The current immutable set of independent paths. */
        public java.util.Set<DatagramCopyPolicy.IndependentPair> datagramIndependence() {
            return core.datagramIndependence();
        }

        private Tuning() {}

        /** The liveness settings the session holds: the last set ({@link #setLiveness}), else the configured. Local state: it never fails or waits. */
        public Liveness liveness() { return liveness; }

        /**
         * Raises how many bidirectional and unidirectional streams the peer may have open, and sends
         * the credit as MAX_STREAMS. A value at or below the current limit leaves that type as it
         * is, so 0 raises nothing. While unidirectional credit is staged, uni raises the target the
         * first accept moves it to. After GOAWAY no credit is sent.
         *
         * @throws IllegalArgumentException outside 0 to {@link Zmux#MAX_STREAM_CREDIT}, or a raise
         *         the memory budget cannot reserve; neither limit changes
         */
        public void raiseIncomingStreams(long bidi, long uni) throws IOException {
            if (bidi < 0 || uni < 0 || bidi > Zmux.MAX_STREAM_CREDIT || uni > Zmux.MAX_STREAM_CREDIT)
                throw new IllegalArgumentException("raiseIncomingStreams outside [0, Zmux.MAX_STREAM_CREDIT]");
            if (!(boolean) run(op -> core.raiseIncomingStreams(bidi, uni)))
                throw new IllegalArgumentException("raiseIncomingStreams beyond the memory budget");
        }

        /**
         * Replaces the session's liveness settings as a whole, under the rules of the configuration:
         * a setting not written is its default, not the value the session started with. The timers rearm at once; a
         * pipe already suspect keeps the floor and dead timeout it turned suspect under; a pipe's own
         * settings keep winning. Nothing is sent.
         */
        public void setLiveness(Liveness l) throws IOException {
            java.util.Objects.requireNonNull(l, "l");
            var v = new io.zmux.internal.core.CoreConfig.Live(
                    l.keepAlivePeriod().map(ZmuxConfig::nanos).orElse(io.zmux.internal.core.CoreConfig.OFF),
                    ZmuxConfig.nanos(l.suspectFloor()),
                    l.deadTimeoutNanos(),
                    l.standbyProbe().map(ZmuxConfig::nanos).orElse(0L),
                    l.probeIntervalNanos(),
                    l.probeJitter());
            run(op -> { core.setLiveness(v); liveness = l; return true; });
        }

        /** The session's scheduling policy: the configured one, or the last {@link #setScheduler}. */
        public Scheduler scheduler(Direction direction) { requireOutbound(direction); return scheduler; }

        /** Publishes explicit evidence that pairs of outbound datagram paths are independent. */
        public void setDatagramIndependence(java.util.Set<DatagramCopyPolicy.IndependentPair> pairs) throws IOException {
            var snapshot = java.util.Set.copyOf(pairs);
            run(op -> { core.datagramIndependence(snapshot); return null; });
        }

        /** Changes the session's scheduling policy. */
        public void setScheduler(Direction direction, Scheduler s) {
            requireOutbound(direction);
            Objects.requireNonNull(s);
            scheduler = s;
            driver.post(() -> {
                // A later caller can publish a new policy before this turn reaches the loop.
                var current = scheduler;
                driver.pickers.install(null, Scheduling.policy(current), Scheduling.picker(current));
            });
        }
    }
}
