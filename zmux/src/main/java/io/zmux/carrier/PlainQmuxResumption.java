package io.zmux.carrier;

import java.util.concurrent.CompletionStage;

/**
 * An optional capability of the writer of a resuming client bootstrap pipe. The writer
 * supplies the transport parameters saved with the current carrier's resumption context.
 * It must offer this capability only for a context bound to a known plain QMux peer and
 * authorized by the carrier for replayable early data.
 *
 * <p>Before the verdict is applied, a successful write completion releases the write
 * buffers and reports provisional bytes. On rejection, no provisional bytes reach the
 * peer. The writer must continue to complete outstanding writes so zmux can quiesce
 * the early flight. The pipe's reader starts only after the verdict and any restart.
 */
public interface PlainQmuxResumption extends PipeWriter {
    /** The encoded QMux transport parameter block saved for this resumption. */
    byte[] rememberedParameters();

    /** The outcome of this pipe's early flight. A failed stage means the carrier handshake failed. */
    CompletionStage<Boolean> accepted();

    /**
     * After rejection and completion of all provisional writes, prepares these pipe halves
     * for the fresh bootstrap. An adapter that opens a new underlying stream must switch
     * both halves before completing this stage. The reader has never been started.
     */
    CompletionStage<Void> restart();
}
