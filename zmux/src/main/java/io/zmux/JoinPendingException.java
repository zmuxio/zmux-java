package io.zmux;

/**
 * A local join of a session that has no join keys yet. A session whose first pipe is not on the
 * secure carrier gets them only once the host declared pipe 0 end to end ({@link
 * ZmuxSession.Security#declareEndToEnd()} or {@link PipeAuth.Builder#endToEnd(boolean)}) and once a {@link
 * PipeAuth.Builder#deferredPsk(boolean) deferred PSK} was supplied ({@link ZmuxSession.Security#setJoinSecret}); the message
 * names what is still missing. Until then the peer's joins are held.
 */
public final class JoinPendingException extends ZmuxException {
    private final boolean endToEndMissing, pskMissing;

    JoinPendingException(boolean endToEndMissing, boolean pskMissing) {
        super(message(endToEndMissing, pskMissing));
        this.endToEndMissing = endToEndMissing;
        this.pskMissing = pskMissing;
    }

    private static String message(boolean endToEnd, boolean psk) {
        String what = endToEnd && psk ? "the end-to-end declaration (declareEndToEnd or PipeAuth.Builder.endToEnd(true)) and the deferred PSK (setJoinSecret)"
                : endToEnd ? "the end-to-end declaration (declareEndToEnd or PipeAuth.Builder.endToEnd(true))"
                : psk ? "the deferred PSK (setJoinSecret)" : "the join keys";
        return "join pending: " + what + " missing";
    }

    /** Whether the end-to-end declaration is missing. */
    public boolean isEndToEndMissing() { return endToEndMissing; }

    /** Whether the deferred PSK is missing. */
    public boolean isPskMissing() { return pskMissing; }
}
