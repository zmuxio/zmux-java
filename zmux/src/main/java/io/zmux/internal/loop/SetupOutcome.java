package io.zmux.internal.loop;

import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.wire.TransportError;
import io.zmux.seal.RefusalException;

/**
 * The one decision that ends an inbound carrier's setup.
 *
 * @param close what the peer is told behind the parameters, for {@link Kind#REFUSED} and {@link Kind#CLOSED}
 * @param count the listener's count of it, null for {@link Kind#PUBLISHED} and {@link Kind#HANDED_OFF}
 * @param cause what the host is told of a new session that ends here
 */
record SetupOutcome(Kind kind, Close close, ListenerHub.Outcome count, Throwable cause) {
    enum Kind {
        /** The new session waits to be accepted. */
        PUBLISHED,
        /** A join or a lane took the carrier; whoever received it counts the result. */
        HANDED_OFF,
        /** The carrier closes without another byte. */
        SILENT,
        /** The parameters the new session is owed, written now when they did not go out yet, then the close. */
        REFUSED,
        /** The close behind parameters that went out; without any the carrier closes silently. */
        CLOSED
    }

    /** A CONNECTION_CLOSE. */
    record Close(boolean application, long code, String reason) {
        static final Close NO_ERROR = transport(TransportError.NO_ERROR), INTERNAL_ERROR = transport(TransportError.INTERNAL_ERROR),
                PROTOCOL_VIOLATION = transport(TransportError.PROTOCOL_VIOLATION), REFUSED = transport(TransportError.CONNECTION_REFUSED);

        private static Close transport(long code) { return new Close(false, code, ""); }
    }

    static final SetupOutcome PUBLISHED = new SetupOutcome(Kind.PUBLISHED, null, null, null);
    static final SetupOutcome HANDED_OFF = new SetupOutcome(Kind.HANDED_OFF, null, null, null);

    static SetupOutcome silent(ListenerHub.Outcome count, Throwable cause) { return new SetupOutcome(Kind.SILENT, null, count, cause); }

    static SetupOutcome closed(Close close, ListenerHub.Outcome count, Throwable cause) {
        return new SetupOutcome(Kind.CLOSED, close, count, cause);
    }

    /** The listener does not take the session now, for a reason of its own. */
    static SetupOutcome refused(Throwable cause) { return new SetupOutcome(Kind.REFUSED, Close.REFUSED, ListenerHub.Outcome.REFUSED, cause); }

    /** The same for a reason that the peer is told. */
    static SetupOutcome refused(String reason) {
        return new SetupOutcome(Kind.REFUSED, new Close(false, TransportError.CONNECTION_REFUSED, reason), ListenerHub.Outcome.REFUSED,
                new java.io.IOException(reason.isEmpty() ? "session refused" : reason));
    }

    /** The first record of a carrier breaks the protocol. */
    static SetupOutcome violation(Throwable cause) {
        return new SetupOutcome(Kind.REFUSED, Close.PROTOCOL_VIOLATION, ListenerHub.Outcome.REJECTED, cause);
    }

    /** The setup was cancelled, or the listener closed. */
    static SetupOutcome cancelled() { return closed(Close.NO_ERROR, ListenerHub.Outcome.REFUSED, new io.zmux.ListenerClosedException()); }

    /** A deadline passed: a handshake's ends the carrier silently, the first record's behind its parameters. */
    static SetupOutcome lapsed(SetupClock.Bound bound) {
        boolean handshake = bound != SetupClock.Bound.FIRST_RECORD;
        var cause = new java.net.SocketTimeoutException(handshake ? "carrier handshake timeout" : "no first record within the first-record timeout");
        return handshake ? silent(ListenerHub.Outcome.TIMED_OUT, cause) : closed(Close.NO_ERROR, ListenerHub.Outcome.TIMED_OUT, cause);
    }

    /**
     * A new session that could not start: the host's refusal and a session without memory are told, an unchecked
     * exception is a failure of this side and any other one a refusal.
     */
    static SetupOutcome failed(Throwable error) {
        if (error instanceof SharedMemory.Unavailable) return refused(error);
        // The host's answer does not depend on whether an offer was funded.
        if (error instanceof RefusalException r)
            return new SetupOutcome(Kind.REFUSED, new Close(true, r.code(), r.reason()), ListenerHub.Outcome.REJECTED, r);
        Close close = switch (error) {
            case RuntimeException ignored -> Close.INTERNAL_ERROR;
            case Error ignored -> Close.INTERNAL_ERROR;
            default -> Close.REFUSED;
        };
        return closed(close, ListenerHub.Outcome.REJECTED, error);
    }
}
