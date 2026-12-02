package io.zmux;

import java.util.Objects;
import java.util.Optional;

/**
 * A pipe that just attached, before any engine I/O was released on its carrier ({@link BeforeActive}).
 *
 * @param bootstrap    whether this is the session's first pipe
 * @param admitted     the carrier's admission value, the object {@link ZmuxPipe#admitted()} returns
 * @param cancellation fires when the session ends or the hook's bound passes
 */
public record ActivePoint(SessionId session, PipeId pipe, boolean bootstrap, Optional<Object> admitted,
                          Cancellation cancellation) {
    public ActivePoint {
        Objects.requireNonNull(session);
        Objects.requireNonNull(pipe);
        Objects.requireNonNull(admitted);
        Objects.requireNonNull(cancellation);
    }
}
