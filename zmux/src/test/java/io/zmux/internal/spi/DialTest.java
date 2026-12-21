package io.zmux.internal.spi;

import static org.junit.jupiter.api.Assertions.*;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class DialTest {
    @RepeatedTest(200) void cancellationWhileDnsIsBlockedPreventsLateConnect() throws Exception {
        var entered = new CompletableFuture<Thread>();
        var release = new CompletableFuture<InetAddress>();
        var connected = new CompletableFuture<InetSocketAddress>();
        var result = new CompletableFuture<Void>();
        var caller = Thread.currentThread();
        Dial.resolve(InetSocketAddress.createUnresolved("test.invalid", 443), result, (address, failed) -> connected.complete(address), host -> {
            entered.complete(Thread.currentThread());
            if (Thread.currentThread() == caller) throw new AssertionError("inline DNS");
            return new InetAddress[] {release.join()};
        });
        Thread resolver = entered.get();
        assertNotSame(caller, resolver);
        assertTrue(result.cancel(false));
        release.complete(InetAddress.getLoopbackAddress());
        resolver.join();
        assertFalse(connected.isDone());
    }

    @RepeatedTest(200) void connectFailureTriesTheOtherFamilyAndCancellationStopsRetry() throws Exception {
        var host = InetSocketAddress.createUnresolved("test.invalid", 443);
        var first = InetAddress.ofLiteral("::1");
        var second = InetAddress.ofLiteral("127.0.0.1");
        var result = new CompletableFuture<InetSocketAddress>();
        Dial.resolve(host, result, (address, failed) -> {
            if (address.getAddress().equals(first)) failed.accept(new java.net.ConnectException());
            else result.complete(address);
        }, ignored -> new InetAddress[] {first, second});
        assertEquals(new InetSocketAddress(second, host.getPort()), result.get());
        var cancelled = new CompletableFuture<Void>();
        var retry = new CompletableFuture<java.util.function.Consumer<Throwable>>();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        Dial.resolve(host, cancelled, (address, failed) -> {
            attempts.incrementAndGet();
            retry.complete(failed);
        }, ignored -> new InetAddress[] {first, second});
        var next = retry.get();
        cancelled.cancel(false);
        next.accept(new java.net.ConnectException());
        assertEquals(1, attempts.get());
    }
}
