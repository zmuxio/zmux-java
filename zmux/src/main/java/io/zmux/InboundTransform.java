package io.zmux;

import io.zmux.internal.spi.SetupControl;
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
 * slots of {@link ListenerLimits#maxPendingPerSource()} and {@link ListenerLimits#maxPending()} meanwhile. A transform
 * shares the interval of the first record ({@link ListenerLimits#firstRecordTimeout()}); the handshake of
 * {@link io.zmux.seal.Seal#server} runs to the listener's {@link ListenerLimits#handshakeTimeout()} instead, and the
 * first record is due again from its end. A stage not complete by the deadline is cancelled ({@code
 * toCompletableFuture().cancel(false)}), as when the listener closes, and the carrier closed, which counts in {@link
 * ListenerStats#timedOut()}. From the commit of a secure handshake on, the stage is not cancelled, as its result says
 * whether the host took the client: {@link Admission.Deadline#cancelled()} then tells a layer that the listener closed.
 *
 * <p>The carrier given is a pipe input of the carrier's framing, with every byte the
 * admission read and did not skip in front of its input; it is the listener's to close when
 * the transform fails, and the transform's (or the returned layer's) otherwise. The result must
 * have the same halves (directions) and framing; the listener sets the carrier's kind, label
 * and fate group on it, and keeps its other properties ({@link PipeIo.Capabilities.Builder#writeOverhead}, the
 * exporter of the layer's own handshake). A transform that throws, a stage that fails, a null
 * result or one of another kind closes the carrier and counts in {@link
 * ListenerStats#setupFailures()}, or in {@link ListenerStats#timedOut()} once its deadline passed; a
 * {@link CarrierRejectedException} counts in {@link ListenerStats#rejected()}. Once a transform was called the carrier counts as taken
 * ({@link io.zmux.adapter.Handled#taken()}): an HTTP entry no longer hands a refused carrier to the
 * host, as the layer may have read and written on it.
 *
 * <p>A layer must map every write on the pipe input it returns to exactly one write on the
 * carrier, never merging writes: on a message carrier one message each. {@link
 * io.zmux.carrier.PipeChannel} presents a pipe input as a blocking channel that keeps this.
 *
 * <p>Transformation runs after admission and before session processing, with the
 * unskipped prefix replayed. Keep the halves and framing, and map each transformed write
 * to one underlying write. Declare the extra per-write bytes in the carrier's capabilities.
 * The listener retains its source slot until the bounded stage hands off or is withdrawn.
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

    /** What a transform knows of its carrier. */
    final class Context {
        private final JoinHint hint;
        private final Object admitted;
        private final Admission.Deadline deadline;
        private final SetupControl control;

        static { SetupControl.access(new SetupControl.Access() {
            @Override public Context context(JoinHint hint, Object admitted, Admission.Deadline deadline, SetupControl control) {
                return new Context(hint, admitted, deadline, control);
            }
            @Override public SetupControl control(Context context) { return context.control; }
        }); }

        /**
         * @param hint the carrier's hint: its addresses and request, and, for a paired split carrier, its pairing
         * @param admitted the value of the admission that accepted the carrier ({@link Admission.Decision#value()});
         *     null without one
         * @param deadline when the transform is due
         */
        public Context(JoinHint hint, Object admitted, Admission.Deadline deadline) {
            this(hint, admitted, deadline, SetupControl.NONE);
        }

        private Context(JoinHint hint, Object admitted, Admission.Deadline deadline, SetupControl control) {
            this.hint = Objects.requireNonNull(hint, "hint");
            this.admitted = admitted;
            this.deadline = Objects.requireNonNull(deadline, "deadline");
            this.control = control;
        }

        /** The carrier's hint. */
        public JoinHint hint() { return hint; }
        /** The value of the admission that accepted the carrier. */
        public Optional<Object> admitted() { return Optional.ofNullable(admitted); }
        /** When the transform is due; it moves when a handshake the listener knows of begins. */
        public Admission.Deadline deadline() { return deadline; }
    }
}
