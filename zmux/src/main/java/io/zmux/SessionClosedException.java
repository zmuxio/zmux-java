package io.zmux;

/**
 * The session ended; {@link #error()} says why. For {@link SessionError.ResumeTimeout} and
 * {@link SessionError.PipesLost} the cause is the error of the last pipe lost, when known (for
 * example a join the peer refused while the session tried to resume); for
 * {@link SessionError.HandshakeFailed} it is the error of the carrier's handshake.
 */
public sealed class SessionClosedException extends ZmuxException permits ConnectionRefusedException {
    private final transient SessionError error;

    public SessionClosedException(SessionError error) {
        super(error.message(), switch (error) {
            case SessionError.HandshakeFailed h -> h.carrierError();
            case SessionError.ResumeTimeout t -> t.lastPipeError();
            case SessionError.PipesLost l -> l.lastPipeError();
            default -> null;
        });
        this.error = error;
    }

    public SessionError error() { return error; }
}
