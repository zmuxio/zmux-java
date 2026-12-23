package io.zmux;

import io.zmux.internal.spi.Dial;
import io.zmux.internal.util.Num;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.StandardSocketOptions;
import java.nio.channels.SocketChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One setup budget across lookup, connect attempts and TLS. */
final class SocketTarget {
    private final InetSocketAddress requested;
    private final long start = System.nanoTime();
    private final long budget;

    SocketTarget(InetSocketAddress requested, long budget) {
        this.requested = java.util.Objects.requireNonNull(requested);
        this.budget = budget;
    }

    long remaining(String phase) throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException(phase + " interrupted for " + requested);
        if (budget == Long.MAX_VALUE) return budget;
        long left = budget - (System.nanoTime() - start);
        if (left <= 0) throw timeout(phase);
        return left;
    }

    private SocketTimeoutException timeout(String phase) {
        return new SocketTimeoutException(phase + " timed out for " + requested);
    }

    private SocketTimeoutException timeout(String phase, Throwable cause) {
        var error = timeout(phase);
        error.initCause(cause);
        return error;
    }

    InetSocketAddress[] resolve() throws IOException {
        if (!requested.isUnresolved()) return Dial.addresses(requested);
        var answer = new CompletableFuture<InetSocketAddress[]>();
        Dial.start("zmux-lookup", answer, () -> answer.complete(Dial.addresses(requested)));
        try {
            return answer.get(remaining("lookup"), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw timeout("lookup", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            var interrupted = new InterruptedIOException("lookup interrupted for " + requested);
            interrupted.initCause(e);
            throw interrupted;
        } catch (ExecutionException e) {
            throw new CarrierFailedException("lookup failed for " + requested, e.getCause());
        } finally {
            answer.cancel(true);
        }
    }

    SocketChannel connect(SocketSetup setup) throws IOException {
        IOException last = null;
        for (var address : resolve()) {
            remaining("connect");
            SocketChannel channel = null;
            boolean prepared = false;
            try {
                channel = SocketChannel.open();
                channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
                setup.prepare(channel.socket());
                // Java releases differ in what a second connect throws.
                if (channel.isConnected()) throw new SocketException("the socket setup connected the socket");
                prepared = true;
                long left = remaining("connect");
                int millis = left == Long.MAX_VALUE ? 0 : Num.clamp(Math.ceilDiv(left, 1_000_000L), 1, Integer.MAX_VALUE);
                channel.socket().connect(address, millis);
                remaining("connect");
                return channel;
            } catch (Throwable failure) {
                if (channel != null) {
                    try { channel.close(); } catch (IOException close) { failure.addSuppressed(close); }
                }
                // A timeout thrown by the setup is its own, not the end of the dial budget.
                if (prepared && failure instanceof SocketTimeoutException) throw timeout("connect", failure);
                if (!(failure instanceof IOException io)) throw failure;
                last = io;
            }
        }
        remaining("connect");
        throw new CarrierFailedException("connect failed for " + requested, last);
    }
}
