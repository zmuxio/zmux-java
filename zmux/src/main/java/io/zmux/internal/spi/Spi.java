package io.zmux.internal.spi;

import io.zmux.DatagramSendOptions;
import io.zmux.StreamDatagram;
import io.zmux.ZmuxFuture;
import io.zmux.ZmuxStream;
import io.zmux.internal.core.PacketSend;
import io.zmux.internal.core.Session.DatagramAdmission;
import io.zmux.internal.core.Session.DatagramMode;
import java.nio.ByteBuffer;
import io.zmux.helper.Permit;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

/**
 * The entry points the carrier modules (zmux-http, zmux-quic) need beyond the public API,
 * exported to them only. io.zmux installs the implementation when its classes initialise.
 */
public final class Spi {
    /** What io.zmux implements. */
    public interface Access extends io.zmux.internal.relay.RelayAccess {
        void discard(Object value);
        <T> ZmuxFuture<T> future(CompletionStage<T> stage, Runnable cancel);
        PacketSend.Entry trySendPacket(ZmuxStream stream, io.zmux.internal.loop.PacketQueue pending, int maxPacket, long context,
                                       ByteBuffer payload, DatagramSendOptions options, DatagramMode mode) throws java.io.IOException;
        ZmuxFuture<Object> sendPacket(ZmuxStream stream, int maxPacket, long context, ByteBuffer payload,
                                      DatagramSendOptions options, DatagramMode mode);
        ZmuxFuture<Object> finishPackets(ZmuxStream stream);
        PacketSend.Counters packetCounters(ZmuxStream stream);
        /** The stream's write deadline (System.nanoTime based, Long.MAX_VALUE: none). */
        long sendDeadline(ZmuxStream stream);
        /** Throws when the calling thread must not block on the stream's session. */
        void checkBlocking(ZmuxStream stream);
        /** Takes every datagram of the stream that already arrived, without waiting for one. */
        ZmuxFuture<List<StreamDatagram>> takeQueuedDatagrams(ZmuxStream stream);
        /** Whether the calling thread runs the completions of the stream's session now. */
        boolean onCompletionContext(ZmuxStream stream);
        /** Runs task on the completion context of the stream's session, after what was queued there before. */
        void executeCompletion(ZmuxStream stream, Runnable task);
        /** A future settled by {@link #publish} or {@link #publishFailure}; withdraw tells a cancel whether its outcome was still open, and closes it. */
        <T> ZmuxFuture<T> promise(BooleanSupplier withdraw);
        /** Completes a promise; false when it was completed from outside before, and nobody receives value. */
        <T> boolean publish(ZmuxFuture<T> promise, T value);
        void publishFailure(ZmuxFuture<?> promise, Throwable failure);
    }

    private static volatile Access access;

    private Spi() {}

    /** Installs io.zmux's implementation; once. */
    public static void install(Access a) {
        if (access == null) access = a;
    }

    public static Access access() {
        Access a = access;
        if (a == null) {
            try {
                Class.forName("io.zmux.ZmuxFuture", true, Spi.class.getClassLoader());
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException(e);
            }
            a = access;
        }
        return a;
    }

    /**
     * Gives a pending grant up: cancelled while it waits, its permit closed once granted, so the bytes go back either way.
     * The one place the abandon of a {@link Permit#acquire} future is written.
     */
    public static void abandon(CompletableFuture<Permit> grant) {
        if (!grant.cancel(true) && grant.isDone() && !grant.isCompletedExceptionally()) grant.join().close();
    }

    /** A synchronous dial owns its result even if publication just beat interruption. */
    public static <T> T awaitDial(ZmuxFuture<T> future)
            throws java.io.InterruptedIOException, java.util.concurrent.ExecutionException {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            try {
                if (!future.cancel(true)) future.thenAccept(access()::discard);
            } finally {
                Thread.currentThread().interrupt();
            }
            throw new java.io.InterruptedIOException("interrupted");
        }
    }

    /** A future that completes as stage does; cancelling it runs cancel (null: nothing). */
    public static <T> ZmuxFuture<T> future(CompletionStage<T> stage, Runnable cancel) { return access().future(stage, cancel); }

    /**
     * Sends one packet of a packet stream through the stream's core queue; the payload is copied,
     * not consumed. Resolves to {@link DatagramAdmission#QUEUED} for a datagram or to the capsule's
     * {@link PacketSend.Entry}; only once it was committed.
     */
    public static ZmuxFuture<Object> sendPacket(ZmuxStream stream, int maxPacket, long context, ByteBuffer payload,
                                                DatagramSendOptions options, DatagramMode mode) {
        return access().sendPacket(stream, maxPacket, context, payload, options, mode);
    }

    /** Finishes a packet stream's sending part after the packets queued before. */
    public static ZmuxFuture<Object> finishPackets(ZmuxStream stream) { return access().finishPackets(stream); }

    /** The packet stream's send-side counters, owned by the core. */
    public static PacketSend.Counters packetCounters(ZmuxStream stream) { return access().packetCounters(stream); }

    public static long sendDeadline(ZmuxStream stream) { return access().sendDeadline(stream); }

    public static void checkBlocking(ZmuxStream stream) { access().checkBlocking(stream); }

    /** Unwraps one completion boundary, preserving a wrapper without a cause. */
    public static Throwable completionCause(Throwable error) {
        return error instanceof CompletionException wrapped && wrapped.getCause() != null ? wrapped.getCause() : error;
    }
}
