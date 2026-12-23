package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import io.zmux.carrier.PipeIo;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class DialSetupTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();

    @Test void runsOnTheDialThreadBeforeConnect() throws Exception {
        try (var server = server()) {
            var seen = new AtomicReference<Socket>();
            var thread = new AtomicReference<Thread>();
            var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
                assertFalse(socket.isConnected());
                assertFalse(socket.isBound());
                assertTrue(socket.getTcpNoDelay());
                socket.bind(new InetSocketAddress(LOOPBACK, 0));
                seen.set(socket);
                thread.set(Thread.currentThread());
            });
            PipeIo pipe = Zmux.dial(address(server), options);
            try (var peer = server.accept()) {
                assertEquals(seen.get().getLocalPort(), peer.getPort());
                assertNotSame(Thread.currentThread(), thread.get());
            } finally {
                ZmuxFuture.discard(pipe);
            }
        }
    }

    @Test void runsBeforeConnectForTls() throws Exception {
        try (var server = server()) {
            var seen = new AtomicReference<Socket>();
            var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
                assertFalse(socket.isConnected());
                socket.bind(new InetSocketAddress(LOOPBACK, 0));
                seen.set(socket);
            });
            var dial = Zmux.dialTlsAsync(address(server), tls(), options);
            try (var peer = server.accept()) {
                assertEquals(seen.get().getLocalPort(), peer.getPort());
            } finally {
                dial.cancel(false);
            }
        }
    }

    @Test void runsForEveryAddressAndTheLastFailureIsTheCause() throws Exception {
        var sockets = new CopyOnWriteArrayList<Socket>();
        var failures = new CopyOnWriteArrayList<IOException>();
        var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
            sockets.add(socket);
            var failure = new IOException("refused by setup");
            failures.add(failure);
            throw failure;
        });
        var address = InetSocketAddress.createUnresolved("localhost", 9);
        var thrown = assertThrows(CarrierFailedException.class, () -> Zmux.dial(address, options));
        assertEquals(InetAddress.getAllByName("localhost").length, sockets.size());
        assertSame(failures.getLast(), thrown.getCause());
        assertTrue(sockets.stream().allMatch(Socket::isClosed));
    }

    @Test void aFailedAddressMovesOnToTheNext() throws Exception {
        assumeTrue(InetAddress.getAllByName("localhost").length > 1, "localhost has one address");
        var addresses = InetAddress.getAllByName("localhost");
        try (var server = new ServerSocket(0, 1, addresses[1])) {
            server.setSoTimeout(5000);
            var sockets = new ArrayList<Socket>();
            var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
                sockets.add(socket);
                if (sockets.size() == 1) throw new IOException("not this one");
            });
            PipeIo pipe = Zmux.dial(InetSocketAddress.createUnresolved("localhost", server.getLocalPort()), options);
            try (var unused = server.accept()) {
                assertEquals(2, sockets.size());
                assertTrue(sockets.getFirst().isClosed());
            } finally {
                ZmuxFuture.discard(pipe);
            }
        }
    }

    @Test void aSetupTimeoutIsAnAddressFailureNotTheDialTimeout() throws Exception {
        try (var server = server()) {
            var own = new SocketTimeoutException("setup's own");
            var options = DialOptions.DEFAULT.withSocketSetup(socket -> { throw own; });
            for (var dial : List.of(Zmux.dialAsync(address(server), options), Zmux.dialTlsAsync(address(server), tls(), options))) {
                var failure = assertThrows(ExecutionException.class, dial::get).getCause();
                assertInstanceOf(CarrierFailedException.class, failure);
                assertSame(own, failure.getCause());
            }
        }
    }

    @Test void uncheckedFailuresFailTheDialAndCloseTheSocket() throws Exception {
        try (var server = server()) {
            for (Throwable thrown : List.of(new IllegalStateException("setup"), new AssertionError("setup"))) {
                var seen = new AtomicReference<Socket>();
                var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
                    seen.set(socket);
                    if (thrown instanceof Error error) throw error;
                    throw (RuntimeException) thrown;
                });
                assertSame(thrown, assertThrows(Throwable.class, () -> Zmux.dial(address(server), options)));
                assertTrue(seen.get().isClosed());
                seen.set(null);
                assertSame(thrown, assertThrows(Throwable.class, () -> Zmux.dialTls(address(server), tls(), options)));
                assertTrue(seen.get().isClosed());
            }
        }
    }

    @Test void aSocketClosedOrConnectedBySetupFailsTheDial() throws Exception {
        try (var server = new ServerSocket(0, 4, LOOPBACK)) {
            var address = address(server);
            for (SocketSetup misuse : List.<SocketSetup>of(Socket::close, socket -> socket.connect(address, 5000))) {
                var seen = new AtomicReference<Socket>();
                var options = DialOptions.DEFAULT.withSocketSetup(socket -> {
                    seen.set(socket);
                    misuse.prepare(socket);
                });
                assertThrows(CarrierFailedException.class, () -> Zmux.dial(address, options));
                assertTrue(seen.get().isClosed());
            }
        }
    }

    @Test void credentialAndSetupKeepEachOther() {
        var credential = failingCredential();
        SocketSetup setup = socket -> {};
        var first = DialOptions.DEFAULT.withCredential(credential).withSocketSetup(setup);
        var second = DialOptions.DEFAULT.withSocketSetup(setup).withCredential(credential);
        for (var options : List.of(first, second)) {
            assertSame(credential, options.credential());
            assertSame(setup, options.socketSetup());
        }
        assertNotNull(DialOptions.DEFAULT.socketSetup());
    }

    @Test void openersUseTheOptionsWithTheRequestCredential() throws Exception {
        try (var server = new ServerSocket(0, 4, LOOPBACK)) {
            var calls = new CopyOnWriteArrayList<Socket>();
            var options = DialOptions.DEFAULT.withSocketSetup(calls::add)
                    .withCredential(failingCredential());
            var opened = DialOptions.tcp(address(server), options).open(OpenRequest.bidi());
            opened.carriers().forEach(ZmuxFuture::discard);
            assertEquals(1, calls.size());
            var refused = DialOptions.DEFAULT.withSocketSetup(socket -> { throw new IOException("refused"); });
            var opener = DialOptions.tls(address(server), tls(), refused);
            assertThrows(CarrierFailedException.class, () -> opener.open(OpenRequest.bidi()));
        }
    }

    private static CarrierCredential failingCredential() {
        return new CarrierCredential() {
            @Override public byte[] prefix(Admission.CarrierInfo info) { throw new AssertionError("not presented"); }
            @Override public HeaderField header(Admission.CarrierInfo info) { throw new AssertionError("not presented"); }
        };
    }

    private static ServerSocket server() throws IOException {
        var server = new ServerSocket(0, 4, LOOPBACK);
        server.setSoTimeout(5000);
        return server;
    }

    private static InetSocketAddress address(ServerSocket server) {
        return (InetSocketAddress) server.getLocalSocketAddress();
    }

    private static TlsOptions tls() throws Exception {
        return TlsOptions.client(TestTls.client(), "localhost");
    }
}
