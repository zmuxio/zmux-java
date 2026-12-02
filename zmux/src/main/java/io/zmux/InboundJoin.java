package io.zmux;

import java.util.Objects;
import java.util.Optional;

/**
 * The terminal result of one inbound Join that passed host authorization: exactly one per authorized attempt,
 * success or failure, including a failure between authorization and attachment. A success is reported only after
 * the pipe was released by {@link BeforeActive}. A Join rejected before or by authorization reports nothing.
 *
 * @param admitted the carrier's admission value, the object {@link AuthorizeJoin.Request#admitted} carried
 * @param failure  empty on success
 */
public record InboundJoin(PipeId pipe, Optional<Object> admitted, Optional<Throwable> failure) {
    public InboundJoin {
        Objects.requireNonNull(pipe);
        Objects.requireNonNull(admitted);
        Objects.requireNonNull(failure);
    }
}
