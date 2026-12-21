package io.zmux;

import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.StreamError;
import io.zmux.internal.wire.TransportError;
import java.io.IOException;
import java.io.InterruptedIOException;

/** Maps core outcomes to the public exceptions. */
final class Errors {
    private Errors() {}

    static SessionError session(io.zmux.internal.core.SessionError e) {
        return switch (e.kind()) {
            case APPLICATION -> new SessionError.ApplicationClosed(e.code(), e.reason(), e.remote());
            case TRANSPORT -> e.code() == TransportError.RESUME_FAILED ? new SessionError.ResumeFailed(e.reason(), e.remote())
                    : new SessionError.TransportClosed(e.code(), TransportError.name(e.code()), e.frameType(), e.reason(), e.details(), e.remote());
            case IDLE -> new SessionError.IdleTimeout(e.remote());
            case HANDSHAKE_TIMEOUT -> new SessionError.HandshakeTimeout();
            case HANDSHAKE_FAILED -> new SessionError.HandshakeFailed();
            case RESUME_TIMEOUT -> new SessionError.ResumeTimeout(e.cause());
            case PIPES_LOST -> new SessionError.PipesLost(e.cause());
        };
    }

    private static SessionClosedException closed(SessionError error) {
        return error instanceof SessionError.TransportClosed t && t.isConnectionRefused()
                ? new ConnectionRefusedException(t) : new SessionClosedException(error);
    }

    static IOException io(CoreException e) {
        return switch (e.reason()) {
            case SESSION -> closed(session(e.sessionError()));
            case STREAM -> stream(e.streamError());
            case STREAM_LIMIT -> new StreamLimitException();
            case MEMORY_BUDGET -> new MemoryBudgetException();
            case CHUNK_BUDGET -> new ChunkBudgetException();
            case NOT_NEGOTIATED -> new NotNegotiatedException("feature");
            case PIPE_ACK_NOT_NEGOTIATED -> new NotNegotiatedException("PIPE_ACK");
            case PIPE_DIRECTION -> new PipeDirectionException(PipeId.of(e.pipe()));
            case PIPE_NOT_HELD -> new PipeNotHeldException(PipeId.of(e.pipe()));
            case NOT_ESTABLISHED -> new NotEstablishedException();
            case TOO_LATE -> throw new IllegalStateException("the setting must precede the stream's first frame");
            case INVALID -> throw new IllegalStateException("not valid in this state");
            case DATAGRAM_DROPPED -> new DatagramDroppedException(DatagramDroppedException.Reason.from(e.datagramDrop()));
            case INVALID_DATAGRAM_OPTIONS -> throw new IllegalArgumentException("invalid datagram options");
            case DATAGRAM_TOO_LARGE -> new DatagramTooLargeException(e.max());
            case PIPE_REFUSED -> new PipeRefusedException();
            case PIPE_ABORTED -> new PipeAbortedException(PipeId.of(e.pipe()));
            case JOIN_PENDING -> new JoinPendingException((e.max() & CoreException.MISSING_END_TO_END) != 0, (e.max() & CoreException.MISSING_PSK) != 0);
            case JOIN_SECRET_SET -> new JoinSecretSetException();
            case JOIN_REFUSED -> new JoinRefusedException(PipeId.of(e.pipe()));
            case PREAMBLE_TOO_LARGE -> throw new PreambleTooLargeException(e.max());
        };
    }

    static IOException network(IOException failure) {
        if (failure instanceof java.net.SocketException || failure instanceof java.net.UnknownHostException
                || failure instanceof javax.net.ssl.SSLException || failure instanceof java.nio.channels.ClosedChannelException) {
            return new CarrierFailedException("carrier I/O failed", failure);
        }
        return failure;
    }

    /** Maps the cause of a failed internal future. */
    static IOException failure(Throwable c) {
        return switch (c) {
            case CoreException ce -> io(ce);
            case IOException io -> network(io);
            case Error error -> throw error;
            // A configuration error is the caller's to see as it is (a host callback's failure is a failed operation).
            case IllegalArgumentException invalid -> throw invalid;
            case io.zmux.internal.platform.Alpn.Unsupported unsupported -> throw unsupported;
            default -> new CallbackFailedException("operation failed", c);
        };
    }

    static IOException stream(StreamError e) {
        return switch (e.kind()) {
            case RESET -> new StreamResetException(e.streamId(), e.code(), e.reliableSize());
            case STOPPED -> new StreamStoppedException(e.streamId(), e.code());
            case CLOSED_LOCALLY -> new StreamClosedException(e.streamId(), "stream closed locally");
            case REJECTED -> new StreamRejectedException(e.streamId());
            case GOING_AWAY -> new GoingAwayException(e.streamId());
            case PREAMBLE_TOO_LARGE -> throw new PreambleTooLargeException((int) e.code());
        };
    }

    /** Turns an operation's outcome into its exception; bytes is what a partial transfer moved. */
    static IOException outcome(Object r, long bytes) {
        return switch (r) {
            case CoreException ce -> io(ce);
            case InterruptedIOException ie -> {
                InterruptedIOException c = ie instanceof java.net.SocketTimeoutException
                        ? new java.net.SocketTimeoutException(ie.getMessage()) : new InterruptedIOException(ie.getMessage());
                c.bytesTransferred = (int) Math.min(bytes, Integer.MAX_VALUE);
                yield c;
            }
            case IOException io -> io;
            case RuntimeException re -> throw re;
            case Throwable t -> new CallbackFailedException("operation failed", t);
            default -> throw new IllegalStateException("not an outcome: " + r);
        };
    }

    /** Throws when r is an outcome (a Throwable); returns r otherwise. */
    static Object check(Object r) throws IOException {
        if (r instanceof Throwable) throw outcome(r, 0);
        return r;
    }

    /** The {@link CarrierClientClosedException} behind a failed dial, null when none is: a dial loop then stops. */
    static CarrierClientClosedException clientClosed(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) if (t instanceof CarrierClientClosedException c) return c;
        return null;
    }
}
