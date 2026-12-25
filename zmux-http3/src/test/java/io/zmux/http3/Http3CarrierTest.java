package io.zmux.http3;

import static io.zmux.http3.H3TestSupport.reading;
import static io.zmux.http3.H3TestSupport.take;
import static io.zmux.http3.H3TestSupport.write;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http3.Http3FrameToHttpObjectCodec;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.util.ReferenceCountUtil;
import io.zmux.Admission;
import io.zmux.CarrierKind;
import io.zmux.CarrierSample;
import io.zmux.CarrierSource;
import io.zmux.EventLoops;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.PipeAuth;
import io.zmux.PipeOptions;
import io.zmux.QuicCounters;
import io.zmux.RecordMode;
import io.zmux.Role;
import io.zmux.Takeover;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import io.zmux.ZmuxSession;
import io.zmux.adapter.Handled;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.http.ExchangeConfig;
import io.zmux.http.HttpCarrierClient;
import io.zmux.http.HttpEndpoint;
import io.zmux.http.internal.HttpTransport;
import io.zmux.internal.loop.AdapterTestSupport;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.spi.CarrierProvider;
import io.zmux.quic.QuicOptions;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 40, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class Http3CarrierTest {
    static final QuicOptions QUIC = QuicOptions.defaults();
    static final InetSocketAddress LOOPBACK = new InetSocketAddress("127.0.0.1", 0);
    static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration PEEK_TIMEOUT = Duration.ofMinutes(1);

    private static CarrierSample carrierSample(ZmuxSession session, CompletableFuture<Void> published) throws Exception {
        var sample = session.observation().pipeStats().getFirst().carrierSample();
        // The first read starts native collection when no sample has been published yet.
        if (sample.isPresent()) return sample.orElseThrow();
        published.get(30, TimeUnit.SECONDS);
        return session.observation().pipeStats().getFirst().carrierSample().orElseThrow();
    }

    private static PipeIo observeSample(PipeIo pipe, CompletableFuture<Void> published) {
        PipeWriter writer = pipe.writer();
        return pipe.withHalves(pipe.reader(), writer instanceof AdapterPorts.ReleasingHalf release
                ? new ReleasingWriter(writer, published, release) : new ObservedWriter(writer, published));
    }

    private static class ObservedWriter implements PipeWriter, CarrierProvider {
        private final PipeWriter writer;
        private final CarrierProvider provider;
        private final CompletableFuture<Void> published;

        ObservedWriter(PipeWriter writer, CompletableFuture<Void> published) {
            this.writer = writer;
            this.provider = (CarrierProvider) writer;
            this.published = published;
        }

        @Override public Object carrierIdentity() { return provider.carrierIdentity(); }
        @Override public Runnable watchCarrier(Runnable changed) { return provider.watchCarrier(changed); }
        @Override public Query carrierQuery(Object identity) {
            var query = provider.carrierQuery(identity);
            if (query == null || query.collect() == null) return query;
            return new Query(query.source(), completed -> query.collect().accept((at, sample) -> {
                completed.accept(at, sample);
                published.complete(null);
            }));
        }

        @Override public void write(OutboundBatch batch, Completion done) { writer.write(batch, done); }
        @Override public OptionalLong unsent() { return writer.unsent(); }
        @Override public void close() { writer.close(); }
        @Override public void abort(Throwable cause) { writer.abort(cause); }
    }

    private static final class ReleasingWriter extends ObservedWriter implements AdapterPorts.ReleasingHalf {
        private final AdapterPorts.ReleasingHalf release;

        ReleasingWriter(PipeWriter writer, CompletableFuture<Void> published, AdapterPorts.ReleasingHalf release) {
            super(writer, published);
            this.release = release;
        }

        @Override public CompletionStage<Void> released() { return release.released(); }
    }

    @Test void streamingAndExchangeReachTheSameListener() throws Exception {
        var exchange = ExchangeConfig.builder(new byte[32]).holdTime(Duration.ofMillis(100)).build();
        var clientSample = new CompletableFuture<Void>();
        var serverSample = new CompletableFuture<Void>();
        try (var fixture = new QuicFixture(b -> b.inboundTransform((pipe, context) -> CompletableFuture.completedFuture(
                pipe.carrier() == CarrierKind.HTTP3 ? observeSample(pipe, serverSample) : pipe)),
                b -> b.streaming().exchange(exchange), null)) {
            assertEquals(CarrierKind.HTTP3, fixture.client.streamingCandidate("streaming", fixture.uri, Map.of()).kind());
            try (var client = Zmux.start(observeSample(fixture.stream(), clientSample), Role.CLIENT, fixture.config);
                 var accepted = fixture.listener.accept(WAIT)) {
                assertNotNull(accepted);
                H3TestSupport.exchange(client, accepted, 100_000);
                H3TestSupport.exchange(accepted, client, 100_001);
                for (var sample : List.of(carrierSample(client, clientSample), carrierSample(accepted, serverSample))) {
                    assertEquals(CarrierSource.NETTY_QUIC, sample.source());
                    var counters = assertInstanceOf(QuicCounters.class, sample.counts().orElseThrow());
                    assertTrue(counters.packetsSent() > 0);
                }
            }
            try (var client = Zmux.start(fixture.client.dial(fixture.uri.toString(), exchange), Role.CLIENT, fixture.config);
                 var accepted = fixture.listener.accept(WAIT)) {
                assertNotNull(accepted);
                H3TestSupport.exchange(client, accepted, 32_001);
                H3TestSupport.exchange(accepted, client, 32_002);
            }
        }
    }

    @Test void exporterAuthenticatesABoundJoinOverTheSharedConnection() throws Exception {
        try (var fixture = new QuicFixture(b -> b
                .multipath(io.zmux.MultipathConfig.builder().pipeAuth(PipeAuth.builder().exporter(true).endToEnd(true).build()).steadyAttachments(4).build())
                .security(io.zmux.SecurityConfig.builder().allowRecordMode((carrier, mode, peer) -> true).build()), b -> b, HttpEndpoint.Builder::streaming, null)) {
            var io = fixture.stream();
            assertTrue(io.isCarrierSecure());
            assertNotNull(io.capabilities().exporter());
            try (var client = Zmux.start(io, Role.CLIENT, fixture.config);
                 var accepted = fixture.listener.accept(WAIT)) {
                assertNotNull(accepted);
                var joined = fixture.stream();
                var member = client.addPipe(joined, PipeOptions.builder().recordMode(RecordMode.BOUND).build());
                assertEquals(RecordMode.BOUND, member.stats().orElseThrow().recordMode());
                H3TestSupport.exchange(client, accepted, 32_003);
            }
        }
    }

    @Test void splitPairsInBothOrdersAndAnOrphanCloseLeavesConnectionUsable() throws Exception {
        var arrivals = new LinkedBlockingQueue<Arrival>();
        try (var fixture = new QuicFixture(b -> b, HttpEndpoint.Builder::streaming, observeSplit(arrivals));
             var secondConnection = QuicFixture.newClient()) {
            io.zmux.CarrierId uploadId = null;
            for (boolean uploadFirst : new boolean[]{false, true}) {
                var token = uploadFirst ? "AAAAAAAAAAAAAAAAAAAAAQ" : "AAAAAAAAAAAAAAAAAAAAAA";
                var headers = Map.of(JoinHint.PAIR_HEADER, List.of(token));
                PipeIo up;
                PipeIo down;
                if (uploadFirst) {
                    up = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(headers, PipeOptions.Direction.SEND_ONLY));
                    var upload = next(arrivals);
                    assertEquals(HttpMethod.POST, upload.method());
                    down = secondConnection.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(headers, PipeOptions.Direction.RECEIVE_ONLY));
                    var download = next(arrivals);
                    assertEquals(HttpMethod.GET, download.method());
                    assertFalse(upload.channel().parent().equals(download.channel().parent()));
                } else {
                    down = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(headers, PipeOptions.Direction.RECEIVE_ONLY));
                    var download = next(arrivals);
                    assertEquals(HttpMethod.GET, download.method());
                    up = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(headers, PipeOptions.Direction.SEND_ONLY));
                    var upload = next(arrivals);
                    assertEquals(HttpMethod.POST, upload.method());
                    assertEquals(download.channel().parent(), upload.channel().parent());
                }
                var published = new CompletableFuture<Void>();
                var pipe = observeSample(PipeIo.split(up, down), published);
                try (var client = Zmux.start(pipe, Role.CLIENT, fixture.config);
                     var accepted = fixture.listener.accept(WAIT)) {
                    assertNotNull(accepted);
                    H3TestSupport.exchange(client, accepted, 8193);
                    var sample = carrierSample(client, published);
                    assertEquals(CarrierSource.NETTY_QUIC, sample.source());
                    if (uploadId == null) uploadId = sample.carrierId();
                    else assertEquals(uploadId, sample.carrierId(), "receiving connection does not change the sender identity");
                    var replay = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(headers, PipeOptions.Direction.RECEIVE_ONLY));
                    assertEquals(HttpMethod.GET, next(arrivals).method());
                    var rejected = reading(replay.reader()).poll(5, TimeUnit.SECONDS);
                    assertNotNull(rejected);
                    assertTrue(rejected.startsWith("error"), rejected);
                    replay.reader().close();
                    H3TestSupport.exchange(accepted, client, 8194);
                }
            }
            var orphan = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(Map.of(JoinHint.PAIR_HEADER, List.of("AAAAAAAAAAAAAAAAAAAAAg")), PipeOptions.Direction.SEND_ONLY));
            var unmatched = next(arrivals);
            assertEquals(HttpMethod.POST, unmatched.method());
            unmatched.channel().close().get(5, TimeUnit.SECONDS);
            orphan.writer().close();
            try (var client = Zmux.start(fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.split(Map.of())), Role.CLIENT, fixture.config);
                 var accepted = fixture.listener.accept(WAIT)) {
                assertNotNull(accepted);
                H3TestSupport.exchange(client, accepted, 8195);
            }
        }
    }

    @Test void splitJoinAttachesBothDirectionsAsOneMember() throws Exception {
        try (var fixture = new QuicFixture(b -> b
                .multipath(io.zmux.MultipathConfig.builder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build()),
                b -> b, HttpEndpoint.Builder::streaming, null);
             var client = Zmux.start(fixture.stream(), Role.CLIENT, fixture.config);
             var accepted = fixture.listener.accept(WAIT)) {
            assertNotNull(accepted);
            var joined = client.addPipe(fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.split(Map.of())), PipeOptions.defaults());
            var stats = joined.stats().orElseThrow();
            assertNotNull(stats.inbound());
            assertNotNull(stats.outbound());
            H3TestSupport.exchange(client, accepted, 8196);
        }
    }

    @Test void authenticatedExchangeCanBeTakenOver() throws Exception {
        var taken = new LinkedBlockingQueue<Takeover>();
        var exchange = ExchangeConfig.builder(new byte[32]).holdTime(Duration.ofMillis(100)).build();
        try (var fixture = new QuicFixture(admitTakeover(taken, () -> {}), b -> b.exchange(exchange), null)) {
            var client = fixture.client.dial(fixture.uri.toString(), exchange);
            var response = reading(client.reader());
            write(client.writer(), "exchange up");
            var takeover = taken.poll(5, TimeUnit.SECONDS);
            assertNotNull(takeover);
            var request = reading(takeover.pipe().reader());
            assertEquals("exchange up", take(request, 11));
            write(takeover.pipe().writer(), "exchange down");
            assertEquals("exchange down", take(response, 13));
            client.writer().close();
            client.reader().close();
            takeover.pipe().writer().close();
            takeover.pipe().reader().close();
        }
    }

    @Test void takeoverWaitsForNativeHeadAndPreservesBothHalves() throws Exception {
        var held = new CompletableFuture<Head>();
        var taken = new LinkedBlockingQueue<Takeover>();
        // Record the promise state at callback entry, before the host can touch either half.
        var committedWhenInvoked = new AtomicBoolean();
        try (var fixture = new QuicFixture(admitTakeover(taken, () -> {
            var intercepted = held.getNow(null);
            committedWhenInvoked.set(intercepted != null && intercepted.promise().isSuccess());
        }), HttpEndpoint.Builder::streaming, holdHead(held))) {
            var client = fixture.stream();
            var response = reading(client.reader());
            write(client.writer(), "TUN1hello");
            try (var head = held.get(5, TimeUnit.SECONDS)) {
                assertFalse(head.promise().isDone());
                head.forward();
                Takeover takeover = taken.poll(5, TimeUnit.SECONDS);
                assertNotNull(takeover);
                assertTrue(committedWhenInvoked.get(), "the native write had completed when the callback ran");
                var request = reading(takeover.pipe().reader());
                assertEquals("TUN1hello", take(request, 9));
                write(takeover.pipe().writer(), "echo");
                assertEquals("echo", take(response, 4));
                takeover.pipe().writer().close();
                assertEquals("end", response.poll(5, TimeUnit.SECONDS));
                write(client.writer(), "still up");
                assertEquals("still up", take(request, 8));
                client.writer().close();
                assertEquals("end", request.poll(5, TimeUnit.SECONDS));
                takeover.pipe().reader().close();
                client.reader().close();
            }
        }
    }

    @Test void failedNativeHeadRetiresTakeoverWithoutInvokingIt() throws Exception {
        unopenedTakeover((listener, head) -> { });
    }

    @Test void expiredTakeoverRetainsSlotUntilNativeHeadSettles() throws Exception {
        unopenedTakeover((listener, head) -> {
            var paused = new CompletableFuture<Void>();
            var resume = new CompletableFuture<Void>();
            var gate = head.context().executor().submit(() -> {
                paused.complete(null);
                resume.get(30, TimeUnit.SECONDS);
                return null;
            });
            try {
                paused.get(30, TimeUnit.SECONDS);
                // Publish the setup's peek timeout before Netty observes the resulting cancellation.
                AdapterTestSupport.advanceTimers(head.handled(), PEEK_TIMEOUT).get(30, TimeUnit.SECONDS);
                awaitSetupResult(head);
                assertThrows(SocketTimeoutException.class, head.handled()::awaitSetup);
            } finally {
                resume.complete(null);
            }
            gate.get(30, TimeUnit.SECONDS);
        });
    }

    @Test void withdrawnTakeoverRetainsSlotUntilNativeHeadSettles() throws Exception {
        var held = new CompletableFuture<Head>();
        var taken = new LinkedBlockingQueue<Takeover>();
        var netty = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try (var loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build()).build();
            var limits = ListenerConfig.builder().session(config).limits(io.zmux.ListenerLimits.builder().maxPending(1).build());
            try (var listener = Zmux.listener(admitTakeover(taken, () -> {}).apply(limits).build());
                 var endpoint = HttpEndpoint.builder(listener).streaming().build();
                 var server = Http3HostedTest.bind(netty, endpoint, holdHead(held));
                 var client = QuicFixture.newClient()) {
                var pipe = client.dial(server.uri().resolve("/carrier"), io.zmux.http.HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
                checkUnopenedTakeover(listener, pipe, held, taken, (activeListener, head) -> {
                    assertTrue(server.observed().get(5, TimeUnit.SECONDS).cancel(false));
                    awaitSetupResult(head);
                });
            }
        } finally {
            netty.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).awaitUninterruptibly(5, TimeUnit.SECONDS);
        }
    }

    @Test void listenerCloseRetainsSlotUntilNativeHeadSettles() throws Exception {
        unopenedTakeover((listener, head) -> {
            listener.close();
            awaitSetupResult(head);
        });
    }

    @FunctionalInterface
    private interface Ending {
        void end(ZmuxListener listener, Head head) throws Exception;
    }

    private static void unopenedTakeover(Ending ending) throws Exception {
        var held = new CompletableFuture<Head>();
        var taken = new LinkedBlockingQueue<Takeover>();
        try (var fixture = new QuicFixture(b -> b,
                b -> admitTakeover(taken, () -> {}).apply(b).limits(io.zmux.ListenerLimits.builder().handshakeTimeout(PEEK_TIMEOUT.multipliedBy(2)).maxPending(1).build()),
                HttpEndpoint.Builder::streaming, holdHead(held))) {
            checkUnopenedTakeover(fixture.listener, fixture.stream(), held, taken, ending);
        }
    }

    private static void checkUnopenedTakeover(ZmuxListener listener, PipeIo client, CompletableFuture<Head> held,
                                                LinkedBlockingQueue<Takeover> taken, Ending ending) throws Exception {
        reading(client.reader());
        write(client.writer(), "TUN1");
        var head = held.get(5, TimeUnit.SECONDS);
        var retired = head.handled().closed();
        try (head) {
            ending.end(listener, head);
            assertFalse(head.promise().isDone());
            assertFalse(retired.isDone());
            assertTrue(AdapterTestSupport.holdsAdmissionSlot(head.handled()));
            assertFalse(canReserve(listener));
            assertTrue(taken.isEmpty());
        }
        retired.get(5, TimeUnit.SECONDS);
        assertFalse(AdapterTestSupport.holdsAdmissionSlot(head.handled()));
        if (!listener.isClosed()) assertTrue(canReserve(listener));
        assertTrue(taken.isEmpty());
    }

    private static void awaitSetupResult(Head head) throws Exception {
        // A final setup result can arrive before the held write relinquishes its attachment share.
        var finished = new CompletableFuture<Void>();
        AdapterPorts.setup(head.handled()).onFinished(() -> finished.complete(null));
        finished.get(5, TimeUnit.SECONDS);
    }

    private static boolean canReserve(ZmuxListener listener) {
        var slot = listener.adapter().reserve(LOOPBACK, LOOPBACK);
        if (slot == null) return false;
        slot.release();
        return true;
    }

    private static UnaryOperator<ListenerConfig.Builder> admitTakeover(LinkedBlockingQueue<Takeover> taken, Runnable entered) {
        return b -> b.admission(Admission.builder(4, Admission.Decider.immediate((info, prefix) ->
                Admission.Decision.takeover("tunnel"))).peekTimeout(PEEK_TIMEOUT).build())
                .fallback(t -> {
                    entered.run();
                    assertTrue(t.detach());
                    taken.add(t);
                    return null;
                });
    }

    private record Arrival(HttpMethod method, Channel channel) { }

    private static Arrival next(LinkedBlockingQueue<Arrival> arrivals) throws InterruptedException {
        var arrival = arrivals.poll(5, TimeUnit.SECONDS);
        assertNotNull(arrival);
        return arrival;
    }

    private static Supplier<ChannelHandler> observeSplit(LinkedBlockingQueue<Arrival> arrivals) {
        return () -> new ChannelInitializer<Channel>() {
            @Override protected void initChannel(Channel channel) {
                var codec = channel.pipeline().context(Http3FrameToHttpObjectCodec.class).name();
                channel.pipeline().addAfter(codec, null, new ChannelInboundHandlerAdapter() {
                    @Override public void channelRead(ChannelHandlerContext context, Object message) {
                        if (message instanceof HttpRequest request && request.headers().contains(JoinHint.PAIR_HEADER)) {
                            arrivals.add(new Arrival(request.method(), context.channel()));
                        }
                        context.fireChannelRead(message);
                    }
                });
                channel.pipeline().addLast(HttpTransport.notFound());
            }
        };
    }

    private static Supplier<ChannelHandler> holdHead(CompletableFuture<Head> held) {
        return () -> new ChannelInitializer<Channel>() {
            @Override protected void initChannel(Channel channel) {
                channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
                    @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                        if (msg instanceof ByteBuf bytes && !held.isDone()) {
                            var handled = H3TestSupport.currentSetup(ctx.channel());
                            if (handled != null && held.complete(new Head(ctx, bytes, promise, handled))) return;
                        }
                        ctx.write(msg, promise);
                    }
                });
                channel.pipeline().addLast(HttpTransport.notFound());
            }
        };
    }

    private record Head(ChannelHandlerContext context, AtomicReference<ByteBuf> encoded,
                        ChannelPromise promise, Handled handled) implements AutoCloseable {
        Head(ChannelHandlerContext context, ByteBuf bytes, ChannelPromise promise, Handled handled) {
            this(context, new AtomicReference<>(bytes), promise, handled);
        }

        void forward() throws Exception {
            context.executor().submit(() -> {
                ByteBuf bytes = encoded.getAndSet(null);
                if (bytes != null) context.writeAndFlush(bytes, promise);
            }).get(5, TimeUnit.SECONDS);
        }

        @Override public void close() {
            ByteBuf bytes = encoded.getAndSet(null);
            if (bytes != null) {
                ReferenceCountUtil.release(bytes);
                promise.tryFailure(new ClosedChannelException());
            }
        }
    }

    /** The server stops reading the request, a write of the client fails, and only then the redirect is sent. */
    @Test void aRedirectReachesTheCallerWhenTheWriteFailsFirst() throws Exception {
        var writeFailed = new CompletableFuture<Throwable>();
        var connections = new Http3ClientTransport(QuicSslContextBuilder.forClient().trustManager(H3TestSupport.tmf()), QUIC);
        var transport = new HttpTransport.Client() {
            @Override public CompletableFuture<Channel> connect(io.netty.channel.EventLoopGroup group, URI uri, Duration timeout,
                    java.util.function.Consumer<Channel> track) {
                return connections.connect(group, uri, timeout, track);
            }
            @Override public boolean reusable(Channel connection) { return connections.reusable(connection); }
            @Override public CompletableFuture<Channel> stream(Channel connection, Duration timeout) {
                return connections.stream(connection, timeout).thenApply(stream -> {
                    stream.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
                        @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                            ctx.write(msg, promise.unvoid().addListener(done -> { if (!done.isSuccess()) writeFailed.complete(done.cause()); }));
                        }
                    });
                    return stream;
                });
            }
        };
        Supplier<ChannelHandler> host = () -> new ChannelInboundHandlerAdapter() {
            @Override public void channelRead(ChannelHandlerContext ctx, Object message) {
                ReferenceCountUtil.release(message);
                if (!(message instanceof io.netty.handler.codec.http.HttpRequest)) return;
                ((io.netty.handler.codec.quic.QuicStreamChannel) ctx.channel()).shutdownInput(0);
                writeFailed.thenRun(() -> ctx.executor().execute(() -> {
                    var reply = new io.netty.handler.codec.http.DefaultFullHttpResponse(io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                            io.netty.handler.codec.http.HttpResponseStatus.TEMPORARY_REDIRECT);
                    reply.headers().set("location", "https://other.example/z");
                    ctx.writeAndFlush(reply);
                }));
            }
        };
        try (var fixture = new QuicFixture(b -> b, b -> b, host);
             var client = HttpTransport.clientBuilder(transport).timeout(WAIT).build()) {
            var pipe = client.dial(fixture.uri, io.zmux.http.HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
            var refused = new CompletableFuture<Throwable>();
            pipe.reader().start(new io.zmux.carrier.PipeReader.Sink() {
                @Override public void onChunk(io.zmux.Chunk chunk, Runnable consumed) { chunk.close(); consumed.run(); }
                @Override public void onEnd() { refused.complete(null); }
                @Override public void onError(Throwable cause) { refused.complete(cause); }
            });
            CompletableFuture<Throwable> last = CompletableFuture.completedFuture(null);
            // Writes go through until the stop arrives; the one that meets it stays open for the answer.
            while (last.getNow(new IOException("pending")) == null) {
                var written = new CompletableFuture<Throwable>();
                pipe.writer().write(OutboundBatch.of(java.nio.ByteBuffer.wrap(new byte[1024])), new PipeWriter.Completion() {
                    @Override public void completed() { written.complete(null); }
                    @Override public void failed(Throwable cause) { written.complete(cause); }
                });
                last = written;
                CompletableFuture.anyOf(written, writeFailed).get(5, TimeUnit.SECONDS);
            }
            assertInstanceOf(IOException.class, writeFailed.get(5, TimeUnit.SECONDS));
            var redirect = assertInstanceOf(io.zmux.HttpRedirectException.class, refused.get(5, TimeUnit.SECONDS));
            assertEquals(307, redirect.status());
            assertEquals("https://other.example/z", redirect.location());
            pipe.reader().close();
            pipe.writer().abort(null);
            assertEquals(redirect, last.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void splitUsesBoundTicketsOnTheQuicRequestHeadAndBody() throws Exception {
        var slot = Duration.ofSeconds(30);
        var id = new io.zmux.PrefixStore.Id(19, 72);
        var key = new byte[32];
        key[0] = 1;
        var generations = List.of(new io.zmux.PrefixStore.Generation(new byte[32], 0, -1));
        var options = new io.zmux.PrefixAuth.CarrierOptions(true, false);
        var store = new io.zmux.MemoryPrefixStore(new io.zmux.PrefixStore.Window(slot, 1), generations);
        store.addTicket(new io.zmux.PrefixStore.Ticket(id, key, 1, 0, -1, false));
        var verifier = new io.zmux.PrefixAuth.Verifier(options, store);
        var presenter = new io.zmux.PrefixAuth(options, slot, id, key, generations);
        try (var fixture = new QuicFixture(l -> l.admission(verifier.admission().build()), HttpEndpoint.Builder::streaming, null)) {
            var pipe = fixture.client.dial(fixture.uri, io.zmux.http.HttpDialOptions.split(Map.of()).withCredential(presenter));
            try (var _ = Zmux.start(pipe, Role.CLIENT, fixture.config);
                 var accepted = fixture.listener.accept(WAIT)) {
                assertEquals(id, io.zmux.PrefixAuth.boundPrincipal(accepted).orElseThrow());
            }
        }
    }

    static final class QuicFixture implements AutoCloseable {
        final EventLoops loops = EventLoops.create(2);
        final ZmuxConfig config;
        final ZmuxListener listener;
        final HttpEndpoint endpoint;
        final Http3Server server;
        final HttpCarrierClient client;
        final URI uri;

        QuicFixture(UnaryOperator<ListenerConfig.Builder> listenerConfig, UnaryOperator<HttpEndpoint.Builder> endpointConfig,
                    Supplier<ChannelHandler> host) throws Exception {
            this(b -> b, listenerConfig, endpointConfig, host);
        }

        QuicFixture(UnaryOperator<ZmuxConfig.Builder> sessionConfig, UnaryOperator<ListenerConfig.Builder> listenerConfig,
                    UnaryOperator<HttpEndpoint.Builder> endpointConfig, Supplier<ChannelHandler> host) throws Exception {
            config = sessionConfig.apply(ZmuxConfig.builder().runtime(io.zmux.RuntimeConfig.builder().eventLoops(loops).build())).build();
            listener = Zmux.listener(listenerConfig.apply(ListenerConfig.builder().session(config)).build());
            endpoint = endpointConfig.apply(HttpEndpoint.builder(listener)).build();
            var tls = QuicSslContextBuilder.forServer(H3TestSupport.kmf(), "changeit");
            server = host == null ? Http3Server.bind(LOOPBACK, tls, QUIC, endpoint)
                    : Http3Server.bind(LOOPBACK, tls, QUIC, endpoint, host);
            client = newClient();
            uri = URI.create("https://localhost:" + server.address().getPort() + "/carrier");
        }

        static HttpCarrierClient newClient() throws Exception {
            return Http3Client.builder(QuicSslContextBuilder.forClient().trustManager(H3TestSupport.tmf()), QUIC)
                    .timeout(WAIT).build();
        }

        PipeIo stream() throws IOException {
            return client.dial(uri, io.zmux.http.HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL));
        }

        @Override public void close() {
            try (loops; listener; endpoint; server; client) {
                // Close in reverse ownership order.
            }
        }
    }
}
