package io.zmux;

import io.zmux.internal.core.Session.DatagramMode;
import io.zmux.internal.core.Time;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;

/**
 * The session datagrams of a {@link ZmuxSession}.
 *
 * <p>Immediate sends may replace an eligible older datagram. Waiting sends wait for
 * space without eviction. Both can report local drops through
 * {@link DatagramDroppedException}. Use {@link DatagramSendOptions} for hop-local
 * overrides and {@link DatagramPath#nativeAvailable()} when checking whether an empty
 * datagram can use the native channel. An accepted send can still be lost in transit.
 */
public final class Datagrams {
    private final ZmuxSession session;

    Datagrams(ZmuxSession session) { this.session = session; }

    /** Calls {@code trySendDatagram} with {@code DatagramSendOptions.INHERIT}. */
    public void trySendDatagram(ByteBuffer payload) throws IOException {
        trySendDatagram(payload, DatagramSendOptions.INHERIT);
    }

    /**
     * Queues a datagram with hop-local options. Throws {@link DatagramDroppedException} when
     * local admission drops the datagram.
     */
    public void trySendDatagram(ByteBuffer payload, DatagramSendOptions options) throws IOException {
        session.submitDatagram(null, 0, payload, options, DatagramMode.DATAGRAM_ONLY, false, Time.NEVER);
    }

    /** Calls {@code sendDatagramWait} with {@code DatagramSendOptions.INHERIT}. */
    public void sendDatagramWait(ByteBuffer payload) throws IOException {
        sendDatagramWait(payload, DatagramSendOptions.INHERIT);
    }

    /** Queues a datagram, waiting for send-queue space. */
    public void sendDatagramWait(ByteBuffer payload, DatagramSendOptions options) throws IOException {
        session.submitDatagram(null, 0, payload, options, DatagramMode.DATAGRAM_ONLY, true, Time.NEVER);
    }

    /** Queues a datagram, waiting at most timeout for send-queue space. */
    public void sendDatagramWait(ByteBuffer payload, DatagramSendOptions options, Duration timeout) throws IOException {
        session.submitDatagram(null, 0, payload, options, DatagramMode.DATAGRAM_ONLY, true,
                ZmuxSession.deadline(timeout));
    }

    /** Waits for the next datagram. */
    public byte[] receiveDatagram() throws IOException {
        return session.receiveSessionDatagram(Long.MAX_VALUE);
    }

    /** Waits at most timeout for the next datagram; {@link java.net.SocketTimeoutException} after it. */
    public byte[] receiveDatagram(Duration timeout) throws IOException {
        return session.receiveSessionDatagram(ZmuxSession.deadline(timeout));
    }

    /**
     * {@link #receiveDatagram()} without blocking. A successful {@link ZmuxFuture#cancel} takes no datagram; once one
     * was taken, cancel returns false and the future completes with it. Only completing the future from outside
     * ({@code orTimeout} included) at that moment loses the datagram.
     */
    public ZmuxFuture<byte[]> receiveDatagramAsync() {
        return session.receiveSessionDatagramAsync();
    }

    /** The largest payload as of the loop's last round; 0 until negotiated. */
    public int maxDatagramPayload() {
        var info = session.driver.info();
        return Math.max(0, info.datagramLimit() - (info.datagramFlows() ? 1 : 0));
    }

    /** Limits and native availability from the same session observation. */
    public DatagramPath datagramPath() {
        return DatagramPath.session(session.driver.info());
    }

}
