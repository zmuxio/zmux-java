package io.zmux;

import io.zmux.internal.core.Session.DatagramMode;
import io.zmux.internal.spi.Dial;
import io.zmux.internal.spi.Spi;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * The result of an asynchronous zmux operation.
 *
 * <p><b>Cancellation.</b> {@link #cancel} never waits. It returns true when the operation
 * will not complete any more; from then on the operation does not touch a buffer it
 * borrowed, so the caller may reuse it. It returns false once the operation's outcome was
 * decided, even if the future is not completed yet. Completing the future yourself
 * ({@link #complete}, {@link #completeExceptionally}, {@link #orTimeout}…) first cancels the
 * operation in the same way, so the buffer rule holds for every completion.
 *
 * <p><b>Where completions run.</b> A future the operation completes later completes on the
 * session's completion context: one thread at a time, in the order the session decided the
 * outcomes, never an event loop. A dependent stage that blocks there delays the session's
 * later completions; do not wait there for another future of the same session, and use the
 * {@code *Async} stage variants with your own executor for work that blocks. Blocking zmux calls are allowed
 * there, except that a call that would wait for its stream direction's turn behind an asynchronous operation of that
 * direction still in progress throws {@link CompletionThreadBlockedException} (an {@link IllegalStateException}), as that operation needs this thread to go
 * on: a blocking read, {@code readChunk}, write or {@code finish}, and a transfer of the
 * stream ({@link Zmux#streamPipe}, {@link io.zmux.helper.Splice#splice}), which waits for both directions. A blocking
 * {@link io.zmux.helper.PacketStream#receivePacket()} that has to wait there throws it too, as packets arrive through this thread. {@code awaitReadable} never waits for the
 * direction's turn.
 * A future that could complete at once is returned completed, and its dependents run on the calling thread.
 *
 * <p>Dependent stages are plain {@link CompletableFuture}s.
 *
 * <p>Cancel the original returned future to withdraw an operation. Cancelling a dependent
 * stage leaves its source running. A timed {@code get} bounds the caller's wait.
 * Use {@code orTimeout} on the operation future to withdraw the operation when the bound
 * expires.
 */
public final class ZmuxFuture<T> extends CompletableFuture<T> {
    private final BooleanSupplier operation;

    static {
        io.zmux.internal.control.Sessions.install(new SessionAccessImpl());
        Spi.install(new Spi.Access() {
            @Override public Endpoint endpoint(ZmuxStream s) {
                return new Endpoint(s.session, s.session.driver, s.st, s.in, s.out);
            }

            @Override public void claimIo(ZmuxStream s) {
                s.claimIo();
            }

            @Override public void unclaimIo(ZmuxStream s) {
                s.unclaimIo();
            }

            @Override public CompletableFuture<Void> release(ZmuxStream s) {
                return s.releaseCompletion();
            }

            @Override public java.io.IOException outcome(Object result, long bytes) {
                return Errors.outcome(result, bytes);
            }

            @Override public java.io.IOException io(io.zmux.internal.core.CoreException failure) {
                return Errors.io(failure);
            }

            @Override public SessionError session(io.zmux.internal.core.SessionError error) {
                return Errors.session(error);
            }

            @Override public DatagramDroppedException.Reason drop(io.zmux.internal.core.CoreException.DatagramDrop reason) {
                return DatagramDroppedException.Reason.from(reason);
            }

            @Override public ZmuxFuture<io.zmux.internal.core.Session.DatagramAdmission> sendDatagramAsync(ZmuxStream s, long context, byte[] payload,
                                                   DatagramSendOptions options, io.zmux.internal.buffer.CarrierCharge charge) {
                return s.session.sendDatagramAsync(s.st, context, payload, options, charge);
            }

            @Override public ZmuxFuture<io.zmux.internal.core.Session.DatagramAdmission> sendDatagramGroupAsync(ZmuxStream s, long context,
                                                        io.zmux.internal.core.StreamRecv.Chunk[] payloads, int largest,
                                                        long bytes, io.zmux.internal.core.Session.DatagramOptions options, long at, io.zmux.internal.core.Session.DatagramMode mode,
                                                        io.zmux.internal.buffer.CarrierCharge[] charges, java.util.function.BooleanSupplier active) {
                return s.session.sendDatagramGroupAsync(s.st, context, payloads, largest, bytes, options, at, mode, charges, active);
            }

            @Override public void discard(Object value) { ZmuxFuture.discard(value); }

            @Override public <V> ZmuxFuture<V> future(CompletionStage<V> stage, Runnable cancel) {
                return of(stage, cancel);
            }

            @Override public io.zmux.internal.core.PacketSend.Entry trySendPacket(ZmuxStream stream,
                    io.zmux.internal.loop.PacketQueue pending, int maxPacket, long context, ByteBuffer payload,
                    DatagramSendOptions options, DatagramMode mode) throws java.io.IOException {
                return stream.session.trySendPacket(stream.st, pending, maxPacket, context, payload, options, mode);
            }

            @Override public ZmuxFuture<Object> sendPacket(ZmuxStream stream, int maxPacket, long context,
                    ByteBuffer payload, DatagramSendOptions options, DatagramMode mode) {
                return stream.session.sendPacket(stream.st, maxPacket, context, payload, options, mode);
            }

            @Override public ZmuxFuture<Object> finishPackets(ZmuxStream stream) {
                return stream.session.finishPackets(stream.st);
            }

            @Override public io.zmux.internal.core.PacketSend.Counters packetCounters(ZmuxStream stream) {
                return io.zmux.internal.core.PacketSend.counters(stream.st);
            }

            @Override public long sendDeadline(ZmuxStream stream) {
                return ZmuxSession.until(stream.writeTimeout().orElse(null));
            }

            @Override public void checkBlocking(ZmuxStream stream) { stream.session.driver.checkBlocking(); }

            @Override public ZmuxFuture<java.util.List<StreamDatagram>> takeQueuedDatagrams(ZmuxStream stream) {
                return stream.takeQueuedDatagrams();
            }

            @Override public boolean onCompletionContext(ZmuxStream stream) { return stream.session.driver.onCompletionContext(); }

            @Override public void executeCompletion(ZmuxStream stream, Runnable task) {
                stream.session.driver.publishCompletion(task);
            }

            @Override public <V> ZmuxFuture<V> promise(BooleanSupplier withdraw) { return new ZmuxFuture<>(withdraw); }

            @Override public <V> boolean publish(ZmuxFuture<V> promise, V value) { return promise.publish(value); }

            @Override public void publishFailure(ZmuxFuture<?> promise, Throwable failure) { promise.publishFailure(failure); }
        });
    }

    /**
     * A future completed as stage is; cancelling it runs cancel (null: nothing). A value that
     * arrives after the future was cancelled or completed from outside is discarded.
     */
    static <T> ZmuxFuture<T> of(java.util.concurrent.CompletionStage<T> stage, Runnable cancel) {
        var decided = new AtomicBoolean();
        ZmuxFuture<T> f = new ZmuxFuture<>(() -> {
            if (!decided.compareAndSet(false, true)) return false;
            if (cancel != null) cancel.run();
            return true;
        });
        stage.whenComplete((v, e) -> {
            // The cancel hook may itself finish the stage before the future publishes cancellation.
            if (!decided.compareAndSet(false, true)) {
                if (e == null) discard(v);
                return;
            }
            if (e == null) f.publishOrDiscard(v);
            else {
                var cause = io.zmux.internal.spi.Spi.completionCause(e);
                f.publishFailure(cause instanceof java.io.IOException io ? Errors.network(io) : cause);
            }
        });
        return f;
    }

    ZmuxFuture(BooleanSupplier cancelOperation) {
        this.operation = cancelOperation;
    }

    static <T> ZmuxFuture<T> completed(T value) {
        ZmuxFuture<T> f = new ZmuxFuture<>(() -> false);
        f.publish(value);
        return f;
    }

    static <T> ZmuxFuture<T> failed(Throwable error) {
        ZmuxFuture<T> f = new ZmuxFuture<>(() -> false);
        f.publishFailure(error);
        return f;
    }

    /** A blocking body run by {@link #onThread}. */
    @FunctionalInterface
    interface Blocking<T> {
        T call() throws Exception;
    }

    /**
     * Runs body on a new virtual thread named name and completes with its result or failure;
     * cancelling the future interrupts that thread. A value the body returns after the future was
     * cancelled or completed from outside is discarded.
     */
    static <T> ZmuxFuture<T> onThread(String name, Blocking<T> body) {
        CompletableFuture<T> result = new CompletableFuture<>();
        var future = of(result, () -> result.cancel(false));
        Dial.start(name, result, () -> {
            T value = body.call();
            if (!result.complete(value)) discard(value);
        });
        return future;
    }

    /**
     * Publishes value; when the future was decided already, so that nobody receives value,
     * releases what it holds: a session is aborted, a pipe input's halves are closed, any other
     * closeable is closed.
     */
    void publishOrDiscard(T value) {
        if (!publish(value)) discard(value);
    }

    static void discard(Object value) {
        switch (value) {
            case ZmuxSession s -> s.abort(0, "operation cancelled");
            case io.zmux.carrier.PipeIo io -> {
                try {
                    if (io.reader() != null) io.reader().close();
                } finally {
                    if (io.writer() != null) io.writer().abort(new java.io.IOException("operation cancelled"));
                }
            }
            case AutoCloseable c -> {
                try {
                    c.close();
                } catch (Exception e) {
                    // Nobody holds the value any more: there is no one to report a failed close to.
                }
            }
            case null, default -> { }
        }
    }

    /** Completes with value; false when the future was completed before. */
    boolean publish(T value) {
        return super.complete(value);
    }

    void publishFailure(Throwable error) {
        super.completeExceptionally(error);
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        if (isDone()) return isCancelled();
        var error = new CancellationException("operation cancelled");
        if (!withdraw()) return false;
        return super.completeExceptionally(error) || isCancelled();
    }

    // Cancellation depends on winning withdrawal. External completion only attempts it.
    private boolean withdraw() {
        return operation.getAsBoolean();
    }

    @Override
    public boolean complete(T value) {
        if (isDone()) return false;
        withdraw();
        return super.complete(value);
    }

    @Override
    public boolean completeExceptionally(Throwable error) {
        if (isDone()) return false;
        withdraw();
        return super.completeExceptionally(error);
    }

    @Override
    public void obtrudeValue(T value) {
        withdraw();
        super.obtrudeValue(value);
    }

    @Override
    public void obtrudeException(Throwable error) {
        withdraw();
        super.obtrudeException(error);
    }

    @Override
    public <U> CompletableFuture<U> newIncompleteFuture() {
        return new CompletableFuture<>();
    }
}
