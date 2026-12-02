package io.zmux;

import java.io.IOException;

/**
 * The acceptor's synchronization point between a Join's attachment and the pipe's first active record. It runs once
 * per inbound pipe after the Confirm was accepted, off the session loop. While it runs the session performs no read
 * or write on that carrier, a CONNECTION_CLOSE included, and every earlier engine write on it has returned; the host
 * can write its own bytes below the carrier it handed to zmux. Returning releases the pipe; an exception retires it
 * with a {@link JoinRefusedException} whose cause is the exception, and no active record is written.
 *
 * <p>The hook must honour {@link ActivePoint#cancellation()} and return promptly; it must not wait for this session's own
 * sending. Its duration counts against the peer's liveness budget. The attachment already settled the Join, so the
 * Join deadline no longer applies; the cancellation fires only when the session ends or
 * {@link ZmuxConfig.Builder#beforeActiveTimeout} passes, and a listener stop does not cancel it. The session's
 * close and wait do not wait for a held pipe, whose carrier is closed after the hook returns.
 */
@FunctionalInterface
public interface BeforeActive {
    void beforeActive(ActivePoint point) throws IOException;
}
