package io.zmux;

import io.zmux.carrier.PipeIo;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/**
 * A listener's inbound transform ({@link ListenerConfig.Builder#inboundTransform(InboundTransform)}): it takes
 * each carrier the listener takes, after the admission and before any session processing, and
 * returns the pipe input the listener continues with, a layer over it or the carrier itself.
 *
 * <p>It is called once for every carrier, whatever entry fed it (the listener's sockets, {@link
 * io.zmux.adapter.ListenerAdapter#handle}, the HTTP, WebSocket, exchange and QUIC carriers), a paired split carrier included
 * ({@link JoinHint#pairing()} is set and the transform receives both halves together),
 * on the listener's event loop: it must not block, and returns a stage that completes later
 * when the layer takes time (a handshake run on a virtual thread, say). The carrier keeps its
 * slots of {@link ListenerConfig#maxPendingPerSource()} and {@link ListenerConfig#maxPending()} meanwhile, and the session's handshake
 * timeout bounds it: a stage not complete by the deadline is cancelled ({@code
 * toCompletableFuture().cancel(false)}) and the carrier closed, as when the listener closes.
 * The first-record timeout runs from its completion.
 *
 * <p>The carrier given is a pipe input of the carrier's framing, with every byte the
 * admission read and did not skip in front of its input; it is the listener's to close when
 * the transform fails, and the transform's (or the returned layer's) otherwise. The result must
 * have the same halves (directions) and framing; the listener sets the carrier's kind, label
 * and fate group on it, and keeps its other properties ({@link PipeIo#withWriteOverhead}, the
 * exporter of the layer's own handshake). A transform that throws, a stage that fails, a null
 * result or one of another kind closes the carrier and counts in {@link
 * ListenerStats#setupFailures()}. Once a transform was called the carrier counts as taken
 * ({@link io.zmux.adapter.Handled#taken()}): an HTTP entry no longer hands a refused carrier to the
 * host, as the layer may have read and written on it.
 *
 * <p>A layer must map every write on the pipe input it returns to exactly one write on the
 * carrier, never merging writes: on a message carrier one message each. {@link
 * io.zmux.carrier.PipeChannel} presents a pipe input as a blocking channel that keeps this.
 */
@FunctionalInterface
public interface InboundTransform {
    /**
     * Transforms a carrier.
     *
     * @param carrier the carrier, as described above
     * @param context the carrier's hint and admission value, and the deadline
     */
    CompletionStage<PipeIo> transform(PipeIo carrier, Context context);

    /**
     * What a transform knows of its carrier.
     *
     * @param hint the carrier's hint: its addresses and request, and, for a paired split
     *     carrier, its pairing
     * @param admitted the value of the admission that accepted the carrier ({@link
     *     Admission.Decision#value()}); empty without one
     * @param deadline when the transform is due
     * @param presenter the first bytes of the session the carrier would start, for a layer whose
     *     handshake carries them
     */
    record Context(JoinHint hint, Optional<Object> admitted, Admission.Deadline deadline, Presenter presenter) {
        public Context {
            Objects.requireNonNull(hint, "hint");
            Objects.requireNonNull(admitted, "admitted");
            Objects.requireNonNull(deadline, "deadline");
            Objects.requireNonNull(presenter, "presenter");
        }

    }

    /**
     * The start of the zmux byte stream of the session a carrier would start, for a layer whose
     * handshake can carry it before it completes (secure-carrier message 2 item 3): the listener's
     * parameters go out at the earliest point the carrier allows (SPEC.md Section 6.1 rule 4).
     */
    @FunctionalInterface
    interface Presenter {
        /** Presents nothing: the listener writes its parameters once the layer completes. */
        Presenter NONE = (mode, pskIdentity, room) -> Optional.empty();

        /**
         * At most room bytes that begin the session's byte stream once the layer completes with a
         * first pipe of mode, which the layer sends inside its handshake and the session then never
         * writes; empty when none go now (the listener writes them at completion, as without a
         * presenter). They depend on no byte of the carrier, only on what the listener's session
         * configuration already knows of it. Called at most once, from the layer's own thread, not a
         * listener loop: it waits for the listener. Bytes once given are the layer's to send. They
         * include the record Size on byte streams. A message-framed carrier or a Sealed first pipe
         * presents the first record's Frames field.
         *
         * @param pskIdentity the PSK identity (Handle) the layer's handshake has read, null without one;
         *     the session configuration sees it ({@link Admission.CarrierInfo#sealPskIdentity()})
         */
        Optional<byte[]> firstBytes(RecordMode mode, byte[] pskIdentity, int room);

        /**
         * The CONNECTION_CLOSE that ends the session whose first bytes {@link #firstBytes} gave, when the layer
         * refuses the carrier after sending them: encoded by that session as the close of a session that never
         * started, with its shaping plan, in the framing the first bytes had (a Sealed first pipe: the record's
         * Frames field, for the layer to protect). Empty when no first bytes were given or nothing goes out.
         * Called at most once, from the layer's own thread; the session is gone afterwards.
         *
         * @param application an application close (a refusal error's code and reason) rather than CONNECTION_REFUSED
         * @param code the application error code, or the transport error code
         * @param reason the reason phrase, truncated to the protocol's limit
         */
        default Optional<byte[]> refusal(boolean application, long code, String reason) { return Optional.empty(); }

        /**
         * The layer is about to run the last step of its handshake that can fail (secure-carrier {@code Gate.Commit}):
         * from here the listener's handshake deadline no longer ends the carrier, so that a carrier whose host state
         * was committed is never refused afterwards. False when the listener already ended the carrier; the layer
         * then refuses it without committing. Called at most once, from the layer's own thread.
         */
        default boolean committing() { return true; }
    }
}
