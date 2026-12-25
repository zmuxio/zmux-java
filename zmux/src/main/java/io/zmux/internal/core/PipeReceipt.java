package io.zmux.internal.core;

import io.zmux.PipeId;

/**
 * What the handles of an attachment keep after its retirement: its first RTT, the error that ended it and whether this
 * endpoint aborted it. The owner writes it; any thread reads it.
 */
public final class PipeReceipt {
    private final PipeId id;
    private final FirstRtt firstRtt;
    private volatile Throwable failure;
    private volatile LocalEnd local = LocalEnd.NONE;

    /** How this endpoint ended the attachment. */
    private enum LocalEnd { NONE, REMOVED, ABORTED }

    PipeReceipt(long id, FirstRtt firstRtt) {
        this.id = PipeId.of(id);
        this.firstRtt = firstRtt;
    }

    public FirstRtt firstRtt() { return firstRtt; }

    /**
     * Records the error that ended the attachment. The first one stays, and what the carrier reports once this endpoint
     * ended the attachment is only the echo of that. At its join's bound this endpoint aborts it.
     */
    public void fail(Throwable cause) {
        if (local != LocalEnd.NONE || failure != null || cause == null) return;
        failure = cause;
        if (cause instanceof io.zmux.JoinTimeoutException) abort();
    }

    /** This endpoint aborts the attachment: by the application, at the join's bound, or to make room. */
    void abort() { local = LocalEnd.ABORTED; }

    /** This endpoint ends the attachment without an abort: a removal before its join is done. */
    void remove() { local = LocalEnd.REMOVED; }

    /** The error that ended the attachment, null without one. */
    Throwable failure() { return failure; }

    /** What a caller gets for the ended attachment. */
    public io.zmux.PipeGoneException gone() {
        return local == LocalEnd.ABORTED ? new io.zmux.PipeAbortedException(id, failure) : new io.zmux.PipeGoneException(id, failure);
    }
}
