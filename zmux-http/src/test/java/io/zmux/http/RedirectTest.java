package io.zmux.http;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.CarrierChoiceException;
import io.zmux.HttpRedirectException;
import io.zmux.PipeOptions;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.internal.spi.CarrierProvider;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Redirects of the HTTP and WebSocket carriers: same host, scheme upgrade, bounded, uplink replayed. */
@Timeout(60)
class RedirectTest {
    /**
     * A front on its own port: a request whose target starts with /old is answered with status
     * and the Location location gives for the target, and the connection closed; any other
     * connection is passed through to upstream as it is.
     * A connection passes through on platform threads: one reads the client socket while another
     * writes it, and a virtual thread blocked in such a write on Windows may never be woken (the
     * JDK registers the socket with a read and a write poller, and the write readiness can be lost).
     */
    static final class Front implements AutoCloseable {
        final java.net.ServerSocket server;
        final URI base;
        final ConcurrentLinkedQueue<String> seen = new ConcurrentLinkedQueue<>();
        /** The bytes after the head that a redirect waits for. */
        volatile int answerAfter;
        private final java.util.Set<java.net.Socket> open = java.util.concurrent.ConcurrentHashMap.newKeySet();
        /** The pass-through threads, by name, for a stall dump. */
        private final java.util.Map<String, Thread> passing = new java.util.concurrent.ConcurrentHashMap<>();
        /** The bytes passed through: from the client up, and from upstream down. */
        final java.util.concurrent.atomic.AtomicLong upBytes = new java.util.concurrent.atomic.AtomicLong();
        final java.util.concurrent.atomic.AtomicLong downBytes = new java.util.concurrent.atomic.AtomicLong();
        private final java.util.concurrent.atomic.AtomicInteger conns = new java.util.concurrent.atomic.AtomicInteger();

        Front(URI upstream, int status, Function<String, String> location) throws Exception {
            server = new java.net.ServerSocket(0, 64, java.net.InetAddress.getLoopbackAddress());
            base = URI.create("http://localhost:" + server.getLocalPort() + "/old");
            Thread.ofVirtual().start(() -> {
                while (true) {
                    java.net.Socket s;
                    try { s = server.accept(); } catch (java.io.IOException e) { return; }
                    open.add(s);
                    Thread.ofPlatform().daemon().start(() -> serve(s, upstream, status, location));
                }
            });
        }

        private void serve(java.net.Socket s, URI upstream, int status, Function<String, String> location) {
            try (s) {
                var in = s.getInputStream();
                var head = new java.io.ByteArrayOutputStream();
                while (!head.toString(java.nio.charset.StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n")) {
                    int b = in.read();
                    if (b < 0) return;
                    head.write(b);
                }
                String line = head.toString(java.nio.charset.StandardCharsets.ISO_8859_1).lines().findFirst().orElse("");
                String[] parts = line.split(" ");
                if (parts.length > 1 && parts[1].startsWith("/old")) {
                    if (in.readNBytes(answerAfter).length < answerAfter) return;
                    seen.add(parts[0] + " " + parts[1]);
                    String resp = "HTTP/1.1 " + status + " Moved\r\nLocation: " + location.apply(parts[1])
                            + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    s.getOutputStream().write(resp.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
                    s.getOutputStream().flush();
                    // Close gracefully: a close with unread input resets the connection, and on Windows the
                    // reset can discard the response before the client reads it.
                    s.shutdownOutput();
                    s.setSoTimeout(5_000);
                    byte[] drain = new byte[4096];
                    while (in.read(drain) >= 0) { /* Discard until the client closes. */ }
                    return;
                }
                try (var up = new java.net.Socket(upstream.getHost(), upstream.getPort())) {
                    open.add(up);
                    up.getOutputStream().write(head.toByteArray());
                    int id = conns.incrementAndGet();
                    var t = Thread.ofPlatform().daemon().name("front-down-" + id).unstarted(() -> { try { copy(up.getInputStream(), s.getOutputStream(), downBytes); } catch (java.io.IOException ignored) { } finally { try { s.close(); } catch (java.io.IOException ignored) { } } });
                    passing.put(t.getName(), t);
                    Thread.currentThread().setName("front-up-" + id);
                    passing.put(Thread.currentThread().getName(), Thread.currentThread());
                    t.start();
                    try { copy(in, up.getOutputStream(), upBytes); } catch (java.io.IOException ignored) { }
                    try { up.shutdownOutput(); } catch (java.io.IOException ignored) { }
                    t.join(10_000);
                }
            } catch (java.io.IOException | InterruptedException ignored) {
                // Gone.
            }
        }

        /** Like transferTo, counting what it passed in n as it goes. */
        private static void copy(java.io.InputStream in, java.io.OutputStream out, java.util.concurrent.atomic.AtomicLong n) throws java.io.IOException {
            byte[] b = new byte[16384];
            for (int r; (r = in.read(b, 0, b.length)) >= 0; ) {
                out.write(b, 0, r);
                n.addAndGet(r);
            }
        }

        /** The front's counters and its pass-through threads' stacks, for a stall dump. */
        String describe() {
            var b = new StringBuilder("front ").append(base).append(" seen=").append(seen).append(" connections=").append(conns.get())
                    .append(" upBytes=").append(upBytes.get()).append(" downBytes=").append(downBytes.get()).append('\n');
            for (var t : passing.values()) b.append(Stall.stack(t));
            return b.toString();
        }

        @Override public void close() throws IOException {
            server.close();
            for (var s : open) s.close();
        }
    }

    @Test void checkFollowsTheSameHostAndRefusesTheRest() throws Exception {
        URI from = URI.create("http://h.example:8080/a?x=1");
        assertEquals(URI.create("http://h.example:8080/b"), Redirects.check(from, "POST", 307, "/b"));
        assertEquals(URI.create("https://h.example/a?x=1"), Redirects.check(from, "POST", 301, "https://h.example/a?x=1"), "a pure scheme upgrade");
        assertEquals(URI.create("wss://h.example:9443/z"),
                Redirects.check(URI.create("ws://h.example/z"), "GET", 302, "https://h.example:9443/z"), "keeps the WebSocket family");
        assertEquals(URI.create("http://h.example:8080/c"), Redirects.check(from, "GET", 302, "/c#frag"), "no fragment");
        for (String[] bad : new String[][] {
                {"POST", "302", "/b"}, {"GET", "307", "http://other.example:8080/a"}, {"GET", "307", "http://h.example:9090/a"},
                {"GET", "307", "http://u:p@h.example:8080/a"}, {"GET", "307", ""}, {"GET", "307", "ftp://h.example/a"}}) {
            assertThrows(HttpRedirectException.class, () -> Redirects.check(from, bad[0], Integer.parseInt(bad[1]), bad[2]), String.join(" ", bad));
        }
        assertThrows(HttpRedirectException.class,
                () -> Redirects.check(URI.create("https://h.example/a"), "GET", 307, "http://h.example/a"), "no downgrade");
        assertTrue(Redirects.schemeUpgradeOf(from, URI.create("https://h.example/a?x=1")));
    }

    @Test void streamingFollowsAndReplaysTheUplink() throws Exception {
        try (var f = Fixture.plain(b -> b.streaming()); var c = f.client(b -> b.http1());
             var front = new Front(f.base, 307, u -> "/z")) {
            // The session's first record goes up before the front answers: it is replayed at the new URL.
            try (var s = Zmux.start(c.dial(front.base, HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL)), Role.CLIENT, f.config)) {
                f.echo(s);
            }
            assertEquals(List.of("POST /old"), List.copyOf(front.seen));
        }
    }

    /**
     * A write made while a redirect is under way, after the old request was given up and before
     * the new one is made, goes up on the new request after the bytes written before it. The
     * client's second connection gets a loop of its own, held until that write was made.
     */
    @Test void aWriteDuringTheRedirectIsReplayedInOrder() throws Exception {
        var loops = new io.netty.channel.MultiThreadIoEventLoopGroup(2, (java.util.concurrent.Executor) null,
                executors -> {
                    var n = new java.util.concurrent.atomic.AtomicInteger();
                    return () -> executors[Math.min(n.getAndIncrement(), 1)];
                }, io.netty.channel.nio.NioIoHandler.newFactory());
        var up = new java.net.ServerSocket(0, 8, java.net.InetAddress.getLoopbackAddress());
        var body = new java.io.ByteArrayOutputStream();
        String want = "before during";
        var received = new java.util.concurrent.CompletableFuture<String>();
        Thread.ofVirtual().start(() -> {
            try (var s = up.accept(); var in = new java.io.DataInputStream(s.getInputStream())) {
                for (String line = readLine(in); !line.isEmpty(); line = readLine(in)) { /* the head */ }
                while (true) {
                    int n = Integer.parseInt(readLine(in).trim(), 16);
                    if (n == 0) return;
                    byte[] b = in.readNBytes(n);
                    readLine(in);
                    body.write(b);
                    if (body.size() >= want.length()) received.complete(body.toString(java.nio.charset.StandardCharsets.ISO_8859_1));
                }
            } catch (java.io.IOException | RuntimeException error) {
                received.completeExceptionally(error);
            }
        });
        var hold = new java.util.concurrent.CountDownLatch(1);
        try (up; var c = HttpCarrierClient.builder().group(loops).http1().build();
             var front = new Front(URI.create("http://localhost:" + up.getLocalPort()), 307, u -> "/z")) {
            front.answerAfter = "7\r\nbefore \r\n".length(); // the first write, as one chunk
            var all = loops.iterator();
            all.next(); // the first connection's loop
            var second = all.next();
            second.execute(() -> { try { hold.await(); } catch (InterruptedException ignored) { } });
            var pipe = c.dial(front.base, HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.SEND_ONLY));
            var provider = assertInstanceOf(CarrierProvider.class, pipe.writer());
            Object original = provider.carrierIdentity();
            assertNotNull(original);
            var changes = new java.util.concurrent.atomic.AtomicInteger();
            var redirect = new java.util.concurrent.CompletableFuture<Void>();
            var unwatch = provider.watchCarrier(() -> {
                changes.incrementAndGet();
                if (provider.carrierIdentity() == null) redirect.complete(null);
            });
            write(pipe, "before ");
            redirect.get(20, java.util.concurrent.TimeUnit.SECONDS);
            assertNull(provider.carrierIdentity());
            assertEquals(1, changes.get());
            var during = new java.util.concurrent.CompletableFuture<Void>();
            pipe.writer().write(io.zmux.carrier.OutboundBatch.of(java.nio.ByteBuffer.wrap("during".getBytes(UTF_8))), completion(during));
            hold.countDown();
            during.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(provider.carrierIdentity());
            assertNotSame(original, provider.carrierIdentity());
            assertEquals(2, changes.get());
            unwatch.run();
            assertEquals(want, received.get(20, java.util.concurrent.TimeUnit.SECONDS));
            pipe.writer().close();
        } finally {
            hold.countDown();
            loops.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    private static String readLine(java.io.DataInputStream in) throws java.io.IOException {
        var b = new StringBuilder();
        for (int c; (c = in.read()) != '\n'; ) {
            if (c < 0) throw new java.io.EOFException();
            if (c != '\r') b.append((char) c);
        }
        return b.toString();
    }

    private static io.zmux.carrier.PipeWriter.Completion completion(java.util.concurrent.CompletableFuture<Void> f) {
        return new io.zmux.carrier.PipeWriter.Completion() {
            @Override public void completed() { f.complete(null); }
            @Override public void failed(Throwable cause) { f.completeExceptionally(cause); }
        };
    }

    private static void write(io.zmux.carrier.PipeIo pipe, String s) throws Exception {
        var f = new java.util.concurrent.CompletableFuture<Void>();
        pipe.writer().write(io.zmux.carrier.OutboundBatch.of(java.nio.ByteBuffer.wrap(s.getBytes(UTF_8))), completion(f));
        f.get(10, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Test void webSocketFollowsAScheme302() throws Exception {
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket(), false, null); var c = f.client(b -> b);
             var front = new Front(f.base, 302, u -> "/z")) {
            try (var s = Zmux.start(c.dial(WebSocketTest.ws(front.base), HttpDialOptions.webSocket(Map.of(), List.of())), Role.CLIENT, f.config)) {
                f.echo(s);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void redirectFailureReachesReaderOnce(boolean startFirst, boolean otherHost) throws Exception {
        var answer = new java.util.concurrent.CompletableFuture<String>();
        var failure = new IOException("credential unavailable");
        var credential = new io.zmux.CarrierCredential() {
            private boolean first = true;
            @Override public HeaderField header(io.zmux.Admission.CarrierInfo info) throws IOException {
                if (!first) throw failure;
                first = false;
                return new HeaderField("X-Test", "first");
            }
            @Override public byte[] prefix(io.zmux.Admission.CarrierInfo info) { throw new AssertionError(); }
        };
        var loops = new io.netty.channel.MultiThreadIoEventLoopGroup(1, io.netty.channel.nio.NioIoHandler.newFactory());
        try (var client = HttpCarrierClient.builder().group(loops).http1().build();
             var front = new Front(null, 307, u -> answer.join())) {
            var reader = client.dial(front.base, HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.RECEIVE_ONLY).withCredential(credential)).reader();
            var half = assertInstanceOf(Requests.CarrierHalf.class, reader);
            var channel = half.carrierRequest();
            var changes = new java.util.concurrent.CountDownLatch(otherHost ? 1 : 2);
            var unwatch = half.watchCarrier(changes::countDown);
            var sink = new LoopShutdownTest.ErrorSink();
            try {
                if (startFirst) reader.start(sink);
                answer.complete(otherHost ? "http://other.example/z" : "/next");
                changes.await();
                if (!startFirst) reader.start(sink);
                channel.closeFuture().sync();
                channel.eventLoop().submit(() -> {}).sync();
                assertEquals(1, sink.errors.size());
                if (otherHost) assertEquals("another host", assertInstanceOf(HttpRedirectException.class, sink.errors.getFirst()).reason());
                else assertSame(failure, sink.errors.getFirst());
            } finally {
                unwatch.run();
                reader.close();
            }
        } finally {
            answer.complete("/next");
            loops.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
        }
    }

    /** Answers every connection with a redirect to another host without reading the request. */
    private static final class EarlyAnswer implements AutoCloseable {
        private record Connection(java.util.concurrent.CountDownLatch asked, java.util.concurrent.CountDownLatch answered) {}

        final java.net.ServerSocket server = new java.net.ServerSocket(0, 64, java.net.InetAddress.getLoopbackAddress());
        final URI base = URI.create("http://localhost:" + server.getLocalPort() + "/old");
        private final java.util.concurrent.ConcurrentHashMap<Integer, Connection> connections = new java.util.concurrent.ConcurrentHashMap<>();

        EarlyAnswer() throws IOException {
            Thread.ofVirtual().start(() -> {
                while (true) {
                    java.net.Socket s;
                    try { s = server.accept(); } catch (IOException closed) { return; }
                    Thread.ofPlatform().daemon().start(() -> answer(s));
                }
            });
        }

        private Connection connection(int port) {
            return connections.computeIfAbsent(port, p -> new Connection(new java.util.concurrent.CountDownLatch(1), new java.util.concurrent.CountDownLatch(1)));
        }

        private void answer(java.net.Socket s) {
            try (s) {
                var connection = connection(s.getPort());
                if (!connection.asked.await(20, java.util.concurrent.TimeUnit.SECONDS)) return;
                s.getOutputStream().write("HTTP/1.1 302 Found\r\nLocation: http://other.example/z\r\nContent-Length: 0\r\n\r\n".getBytes(UTF_8));
                s.getOutputStream().flush();
                connection.answered.countDown();
                while (s.getInputStream().read() >= 0) { /* Until the client closes. */ }
            } catch (IOException | InterruptedException gone) {
                // The client closed.
            }
        }

        /** Has the answer sent, then closes the client's sending side, so that its next write fails before it reads. */
        void breakOutput(io.netty.channel.Channel ch) throws Exception {
            var connection = connection(((java.net.InetSocketAddress) ch.localAddress()).getPort());
            connection.asked.countDown();
            assertTrue(connection.answered.await(20, java.util.concurrent.TimeUnit.SECONDS));
            shutdownOutput(ch);
        }

        @Override public void close() throws IOException { server.close(); }
    }

    private static void shutdownOutput(io.netty.channel.Channel ch) throws IOException {
        ((java.nio.channels.SocketChannel) ((io.netty.channel.nio.AbstractNioChannel.NioUnsafe) ch.unsafe()).ch()).shutdownOutput();
    }

    @FunctionalInterface
    private interface Break { void output(io.netty.channel.Channel ch) throws Exception; }

    /** A group whose channels break their output, once, before the first flush while breaking is set. */
    private static io.netty.channel.EventLoopGroup breakingLoops(java.util.concurrent.atomic.AtomicBoolean breaking, Break how) {
        return new io.netty.channel.MultiThreadIoEventLoopGroup(1, io.netty.channel.nio.NioIoHandler.newFactory()) {
            @Override public io.netty.channel.ChannelFuture register(io.netty.channel.Channel ch) {
                ch.pipeline().addFirst(new io.netty.channel.ChannelOutboundHandlerAdapter() {
                    private boolean broken;
                    @Override public void flush(io.netty.channel.ChannelHandlerContext ctx) throws Exception {
                        if (breaking.get() && !broken) {
                            broken = true;
                            how.output(ch);
                        }
                        ctx.flush();
                    }
                });
                return super.register(ch);
            }
        };
    }

    /** A front may refuse a request before it has read it: its answer counts although a write failed first. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"streaming head", "streaming body", "exchange", "websocket"})
    void aRedirectReachesTheCallerWhenTheWriteFailsFirst(String carrier) throws Exception {
        var breaking = new java.util.concurrent.atomic.AtomicBoolean(!carrier.equals("streaming body"));
        try (var early = new EarlyAnswer(); var f = Fixture.plain(b -> b)) {
            var loops = breakingLoops(breaking, early::breakOutput);
            try (var client = HttpCarrierClient.builder().group(loops).http1().build()) {
                HttpRedirectException refused = switch (carrier) {
                    case "exchange" -> refusal(f, client, ExchangeTest.cfg().build(), early.base);
                    case "websocket" -> assertThrows(HttpRedirectException.class,
                            () -> client.dial(WebSocketTest.ws(early.base), HttpDialOptions.webSocket(Map.of(), List.of())));
                    default -> {
                        var pipe = client.dial(early.base, HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
                        var sink = new LoopShutdownTest.ErrorSink();
                        pipe.reader().start(sink);
                        breaking.set(true);
                        var error = assertThrows(java.util.concurrent.ExecutionException.class, () -> write(pipe, "body"));
                        pipe.reader().close();
                        pipe.writer().abort(null);
                        assertSame(error.getCause(), sink.errors.getFirst());
                        yield assertInstanceOf(HttpRedirectException.class, error.getCause());
                    }
                };
                assertEquals(302, refused.status());
                assertEquals("http://other.example/z", refused.location());
            } finally {
                loops.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
            }
        }
    }

    /** The connection is reset after the response while zmux takes nothing: reading is paused, and the failed write still ends the carrier. */
    @Test void aResetWhileReadingIsPausedEndsTheCarrier() throws Exception {
        try (var server = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
             var client = HttpCarrierClient.builder().http1().build()) {
            var reset = new java.util.concurrent.CompletableFuture<Void>();
            var done = new java.util.concurrent.CompletableFuture<Void>();
            Thread.ofPlatform().daemon().start(() -> {
                try (var s = server.accept()) {
                    for (int line = 0, b; line < 2 && (b = s.getInputStream().read()) >= 0; ) { // to the empty line after the head
                        if (b == '\n') line++;
                        else if (b != '\r') line = 0;
                    }
                    var out = s.getOutputStream();
                    out.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".getBytes(UTF_8));
                    byte[] chunk = ("10000\r\n" + "x".repeat(1 << 16) + "\r\n").getBytes(UTF_8);
                    for (int sent = 0; sent < BodyCarrier.RECEIVE_MEMORY / 2; sent += 1 << 16) out.write(chunk);
                    reset.join();
                    s.setSoLinger(true, 0);
                } catch (IOException | RuntimeException failed) {
                    done.completeExceptionally(failed);
                }
                done.complete(null);
            });
            var pipe = client.dial(URI.create("http://localhost:" + server.getLocalPort() + "/z"),
                    HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
            var ended = new java.util.concurrent.CompletableFuture<Throwable>();
            pipe.reader().start(new io.zmux.carrier.PipeReader.Sink() {
                @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { chunk.close(); } // never consumed
                @Override public void onEnd() { ended.complete(null); }
                @Override public void onError(Throwable cause) { ended.complete(cause); }
            });
            var ch = ((Requests.CarrierHalf) pipe.reader()).carrierRequest();
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(20).toNanos();
            while (ch.config().isAutoRead()) {
                assertTrue(System.nanoTime() < deadline, "reading never paused");
                Thread.sleep(1);
            }
            reset.complete(null);
            done.get(20, java.util.concurrent.TimeUnit.SECONDS);
            // The kernel may take a write before it has seen the reset.
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> { while (true) write(pipe, "body"); });
            assertInstanceOf(IOException.class, failure.getCause());
            assertInstanceOf(IOException.class, ended.get(20, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(ch.closeFuture().await(20, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    /** A peer that neither answers nor closes after a failed write is not awaited beyond the client's timeout. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aFailedWriteAwaitsNoResponseForever(boolean head) throws Exception {
        var breaking = new java.util.concurrent.atomic.AtomicBoolean(head);
        var loops = breakingLoops(breaking, RedirectTest::shutdownOutput);
        try (var silent = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
             var client = HttpCarrierClient.builder().group(loops).http1().timeout(java.time.Duration.ofSeconds(1)).build()) {
            var pipe = client.dial(URI.create("http://localhost:" + silent.getLocalPort() + "/z"),
                    HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
            breaking.set(true);
            assertInstanceOf(IOException.class, assertThrows(java.util.concurrent.ExecutionException.class, () -> write(pipe, "body")).getCause());
        } finally {
            loops.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
        }
    }

    @Test void anotherHostAndEndlessRedirectsAreRefused() throws Exception {
        try (var f = new Fixture(b -> b, b -> b, b -> b.webSocket().streaming(), false, null); var c = f.client(b -> b.http1());
             var away = new Front(f.base, 302, u -> "http://other.example/z");
             var loop = new Front(f.base, 307, u -> u + "x")) {
            var e = assertThrows(HttpRedirectException.class, () -> c.dial(WebSocketTest.ws(away.base), HttpDialOptions.webSocket(Map.of(), List.of())));
            assertEquals("another host", e.reason());
            e = assertThrows(HttpRedirectException.class, () -> c.dial(WebSocketTest.ws(loop.base), HttpDialOptions.webSocket(Map.of(), List.of())));
            assertEquals("too many redirects", e.reason());
            assertEquals(Redirects.DEFAULT_MAX + 1, loop.seen.size());
            // A streaming carrier opens at once and fails with the refusal: the dial reports it as refused.
            var mode = c.streamingCandidate("streaming", away.base, Map.of());
            var me = assertThrows(CarrierChoiceException.class, () -> ModeHttpTest.open(f.config, List.of(mode)));
            assertEquals(io.zmux.CandidateOutcome.REFUSED, me.results().getFirst().outcome(), me.toString());
        }
    }

    @Test void theAdapterKeepsTheValidatedFinalUrl() throws Exception {
        try (var f = Fixture.plain(b -> b.streaming()); var c = f.client(b -> b.http1());
             var front = new Front(f.base, 308, u -> "/z")) {
            f.diagnostics = front::describe;
            var cand = c.streamingCandidate("streaming", front.base, Map.of());
            try (var s = ModeHttpTest.open(f.config, List.of(cand))) {
                f.echo(s);
            }
            String fin = front.base.resolve("/z").toString();
            assertEquals(fin, cand.target().orElseThrow().url());
            int before = front.seen.size();
            assertTrue(before > 0);
            try (var s = ModeHttpTest.open(f.config, List.of(cand))) {
                f.echo(s);
            }
            assertEquals(fin, cand.target().orElseThrow().url());
            assertEquals(before, front.seen.size());
        }
    }

    @Test void everyExchangeRequestFollowsA307WithItsBody() throws Exception {
        var c = ExchangeTest.cfg().build();
        try (var f = Fixture.plain(b -> b.exchange(c)); var hc = f.client(b -> b);
             var front = new Front(f.base, 307, u -> u.replaceFirst("^/old", "/z"))) {
            try (var s = Zmux.start(hc.dial(front.base.toString(), c), Role.CLIENT, f.config)) {
                ExchangeTest.echo(f, s, 64 << 10);
            }
            // Followed per request: the next one starts at the configured URL again.
            assertTrue(front.seen.size() > 1, front.seen.toString());
            assertTrue(front.seen.stream().allMatch(r -> r.startsWith("POST /old")), front.seen.toString());
        }
    }

    @Test void aRefusedExchangeRedirectFailsTheCarrier() throws Exception {
        var c = ExchangeTest.cfg().build();
        try (var f = Fixture.plain(b -> b.exchange(c)); var hc = f.client(b -> b);
             var moved = new Front(f.base, 301, u -> u.replaceFirst("^/old", "/z"));
             var away = new Front(f.base, 308, u -> "http://other.example/z");
             var loop = new Front(f.base, 307, u -> u.replaceFirst("^/old", "/oldx"))) {
            assertEquals("would change POST to GET", refusal(f, hc, c, moved.base).reason());
            assertEquals("another host", refusal(f, hc, c, away.base).reason());
            assertEquals("too many redirects", refusal(f, hc, c, loop.base).reason());
        }
    }

    private static HttpRedirectException refusal(Fixture f, HttpCarrierClient hc, ExchangeConfig c, URI target) {
        var e = assertThrows(java.io.IOException.class, () -> {
            try (var s = Zmux.start(hc.dial(target.toString(), c), Role.CLIENT, f.config)) {
                s.awaitClosed();
            }
        });
        for (Throwable t = e; t != null; t = t.getCause()) if (t instanceof HttpRedirectException r) return r;
        throw new AssertionError("no redirect refusal", e);
    }
}
