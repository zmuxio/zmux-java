package io.zmux.internal.spi;

import io.zmux.internal.platform.ZmuxThreads;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.function.Consumer;
import java.util.concurrent.CompletableFuture;

/** Runs the blocking part of a dial. The result may also be completed later by the transport. */
public final class Dial {
    private Dial() {}

    /** Connects or hands off to the asynchronous transport. */
    @FunctionalInterface
    public interface Start {
        void run() throws Exception;
    }

    /** Only failure before a credential or request is submitted may advance to the next address. */
    @FunctionalInterface
    public interface Connect {
        void attempt(InetSocketAddress address, Consumer<Throwable> failed);
    }

    @FunctionalInterface
    interface Resolver {
        InetAddress[] lookup(String host) throws UnknownHostException;
    }

    /** Blocking resolution for socket workers, preserving platform ordering and scope IDs. */
    public static InetSocketAddress[] addresses(InetSocketAddress address) throws UnknownHostException {
        return addresses(address, InetAddress::getAllByName);
    }

    private static InetSocketAddress[] addresses(InetSocketAddress address, Resolver resolver) throws UnknownHostException {
        if (!address.isUnresolved()) return new InetSocketAddress[] {address};
        try {
            var ips = resolver.lookup(address.getHostString());
            if (ips.length == 0) throw new UnknownHostException("empty address list");
            var targets = new InetSocketAddress[ips.length];
            for (int i = 0; i < ips.length; i++) targets[i] = new InetSocketAddress(ips[i], address.getPort());
            return targets;
        } catch (UnknownHostException cause) {
            var failure = new UnknownHostException("lookup failed for " + address);
            failure.initCause(cause);
            throw failure;
        }
    }

    public static void resolve(InetSocketAddress address, CompletableFuture<?> result, Connect connect) {
        resolve(address, result, connect, InetAddress::getAllByName);
    }

    static void resolve(InetSocketAddress address, CompletableFuture<?> result, Connect connect, Resolver resolver) {
        start("zmux-resolve", result, () ->
                new Attempts(address, addresses(address, resolver), result, connect).tryAddress(0));
    }

    private record Attempts(InetSocketAddress requested, InetSocketAddress[] targets,
                            CompletableFuture<?> result, Connect connect) {
        void tryAddress(int index) {
            if (result.isDone()) return;
            try {
                connect.attempt(targets[index], failure -> {
                    if (index + 1 < targets.length) tryAddress(index + 1);
                    else {
                        failure.addSuppressed(new java.net.ConnectException("connect failed for " + requested));
                        result.completeExceptionally(failure);
                    }
                });
            } catch (RuntimeException failure) {
                result.completeExceptionally(failure);
            }
        }
    }

    public static void start(String name, CompletableFuture<?> result, Start start) {
        Thread worker = ZmuxThreads.unstarted(name, () -> {
            if (result.isDone()) return;
            try {
                start.run();
            } catch (Throwable failure) {
                result.completeExceptionally(failure);
            }
        });
        result.whenComplete((value, failure) -> {
            if (failure != null && Thread.currentThread() != worker) worker.interrupt();
        });
        worker.start();
    }
}
