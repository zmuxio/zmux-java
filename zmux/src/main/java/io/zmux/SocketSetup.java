package io.zmux;

import java.io.IOException;
import java.net.Socket;

/**
 * Prepares a TCP socket before a dial connects it ({@link DialOptions#withSocketSetup}): protect it from a VPN,
 * bind it to a network or a local address, or set socket options.
 */
@FunctionalInterface
public interface SocketSetup {
    /**
     * Runs on the dial thread once for every address attempted, on a new unconnected socket. The dial owns the
     * socket: leave it open and unconnected. The time spent here counts against the dial budget.
     *
     * <p>An {@link IOException} fails this address like a failed connect, and the next one is tried. Anything else
     * thrown closes the socket and fails the dial.
     *
     * <p>Name lookup happens before this call. To resolve on a specific network, pass the dial a resolved address.
     */
    void prepare(Socket socket) throws IOException;
}
