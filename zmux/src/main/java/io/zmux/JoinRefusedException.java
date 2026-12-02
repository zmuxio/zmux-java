package io.zmux;

/**
 * The peer's verified Reply refused the join, for lack of room: the carrier was closed and the
 * join refusal backoff started, so the next join waits. It is no failure of the session. On the acceptor it also
 * reports a local {@link BeforeActive} failure, which is its cause.
 */
public final class JoinRefusedException extends PipeException {
    private final long pipeId;

    public JoinRefusedException(PipeId pipeId) {
        super("join refused by the peer");
        this.pipeId = pipeId.value();
    }

    /** The local activation hook failed for an attached pipe; {@code cause} is the host's error. */
    public JoinRefusedException(PipeId pipeId, Throwable cause) {
        super("join retired by the activation hook");
        this.pipeId = pipeId.value();
        initCause(cause);
    }

    public PipeId pipeId() { return PipeId.of(pipeId); }
}
