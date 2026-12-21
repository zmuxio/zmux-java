package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.PipeIo;
import java.io.InterruptedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class DialTlsCancelTest {
    @Test void asyncDialCanStartOnTheLoopAndCancelDuringHandshake() throws Exception {
        try (var loops = EventLoops.create(1); var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).timeouts(Timeouts.builder().noHandshakeTimeout().build()).build();
            var tls = TlsOptions.client(TestTls.client(), "localhost");
            var returned = new CompletableFuture<ZmuxFuture<PipeIo>>();
            assertTrue(cfg.nextLoop().tryExecute(() -> returned.complete(
                    Zmux.dialTlsAsync((InetSocketAddress) server.getLocalSocketAddress(), tls, DialOptions.from(cfg)))));
            var dial = returned.get();
            if (dial.isCompletedExceptionally()) dial.get();
            try (Socket peer = server.accept()) {
                assertTrue(peer.getInputStream().read() >= 0);
                assertTrue(dial.cancel(false));
                assertTrue(dial.isCancelled());
                awaitClose(peer);
            }
        }
    }

    @RepeatedTest(200) void interruptedWaitCancelsTheStalledHandshake() throws Exception {
        try (var loops = EventLoops.create(1); var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).timeouts(Timeouts.builder().noHandshakeTimeout().build()).build();
            var tls = TlsOptions.client(TestTls.client(), "localhost");
            var interrupted = new CompletableFuture<Boolean>();
            Thread caller = Thread.startVirtualThread(() -> {
                try {
                    Zmux.dialTls((InetSocketAddress) server.getLocalSocketAddress(), tls, DialOptions.from(cfg));
                    interrupted.complete(false);
                } catch (InterruptedIOException expected) {
                    interrupted.complete(Thread.currentThread().isInterrupted());
                } catch (Throwable failure) {
                    interrupted.completeExceptionally(failure);
                }
            });
            try (Socket peer = server.accept()) {
                assertTrue(peer.getInputStream().read() >= 0);
                caller.interrupt();
                assertTrue(interrupted.get());
                awaitClose(peer);
            } finally {
                caller.interrupt();
                caller.join();
            }
        }
    }

    private static void awaitClose(Socket peer) throws Exception {
        peer.setSoTimeout(3000);
        try {
            peer.getInputStream().transferTo(java.io.OutputStream.nullOutputStream());
        } catch (java.net.SocketException reset) {
            // A reset also releases the peer.
        }
    }
}
