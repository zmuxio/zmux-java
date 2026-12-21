package io.zmux;

import java.io.IOException;

/**
 * Every zmux failure an operation reports, by scope: the session ended
 * ({@link SessionClosedException}), one stream failed ({@link StreamException}), one pipe
 * failed ({@link PipeException}), the listener was closed ({@link ListenerClosedException}),
 * or a feature or state was missing. Timeouts are
 * {@link java.net.SocketTimeoutException} (with the bytes transferred) and interruptions
 * {@link java.io.InterruptedIOException}; calling a blocking method on an event loop throws
 * {@link IllegalStateException}, and on a completion context one that would wait for that context
 * throws {@link CompletionThreadBlockedException} (see {@link ZmuxFuture}).
 */
public abstract sealed class ZmuxException extends IOException
        permits DrainIncompleteException, SessionClosedException, StreamException, PipeException, NotNegotiatedException,
        DatagramTooLargeException, NotEstablishedException, CapacityChangeException,
        JoinPendingException, JoinSecretSetException, NoExporterException, NoEligibleCandidateException, ListenerClosedException,
        CarrierChoiceException, CarrierRejectedException, CarrierFailedException, CarrierClientClosedException, CallbackFailedException, HttpRedirectException, HttpStatusException,
        io.zmux.seal.NoReplyException, io.zmux.seal.CredentialsFailedException, io.zmux.seal.VerifyRejectedException, io.zmux.seal.VerifyUnavailableException,
        io.zmux.seal.SecureCarrierException {

    ZmuxException(String message) {
        super(message);
    }

    /** For the permitted subclasses outside this package. */
    protected ZmuxException(String message, Throwable cause) {
        super(message, cause);
    }

    /** Whether the operation may succeed on a retry, possibly on another session (rejected, going away). */
    public boolean isRetryable() {
        return false;
    }
}
