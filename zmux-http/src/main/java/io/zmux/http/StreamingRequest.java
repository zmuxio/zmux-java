package io.zmux.http;

import io.zmux.http.internal.HttpTransport;

import io.zmux.internal.spi.Loops;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.spi.AttachmentRelease;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.PromiseCombiner;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.zmux.Admission;
import io.zmux.CarrierKind;
import io.zmux.CarrierCredential;
import io.zmux.HttpRedirectException;
import io.zmux.HttpTarget;
import io.zmux.PipeOptions;
import io.zmux.RequestHead;
import io.zmux.carrier.Framing;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeReader;
import io.zmux.carrier.PipeWriter;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One streaming carrier ({@link HttpCarrierClient#dial(URI, HttpDialOptions)}) and the redirects of its request. Until
 * the first response that is not a redirect the uplink bytes are kept, up to
 * {@link Redirects#MAX_REPLAY}; a redirect {@link Redirects#check} allows repeats the whole
 * request at the new URL on a new request, with a fresh credential, and sends the kept bytes
 * first, so that the server sees no pipe byte lost or twice (a redirecting front delivered
 * none). Past the bound nothing more is kept and a later redirect fails the carrier with an
 * {@link HttpRedirectException}, as does a refused one. zmux sees one reader and one writer
 * throughout. The state is guarded by this; each request's carrier runs on its channel's loop.
 */
final class StreamingRequest {
    private final HttpCarrierClient client;
    private final Map<String, List<String>> headers;
    private final boolean get, reads, writes;
    private final CarrierCredential credential;
    private final HttpTarget target;

    // Guarded by this.
    private URI url;
    private int hops;
    private BodyCarrier current;
    private final AttachmentRelease cleanup = new AttachmentRelease();
    private ChannelFuture currentOpening;
    /** Installed only while a session tracks this outbound request as a carrier. */
    private List<Runnable> carrierWatchers;
    /** The connection whose TLS a bidirectional carrier reports; null for a split half. */
    private Channel boundConn;
    /** Increases with every request: a write's failure on an earlier one is not the carrier's. */
    private int generation;
    /** A redirect is under way: the next request is not ready yet. */
    private boolean redirecting;
    /** A response that is not a redirect arrived: nothing more is kept or followed. */
    private boolean settled, accepted;
    /** The last request whose response a failed write waits for. */
    private BodyCarrier awaited;
    /** Copies of the uplink bytes written so far; null once beyond the bound or settled. */
    private ArrayList<ByteBuf> kept = new ArrayList<>();
    private long keptBytes;
    /** Writes made while redirecting, completed once the next request took them. */
    private final ArrayList<PipeWriter.Completion> deferred = new ArrayList<>(0);
    private PipeReader.Sink sink;
    private boolean readerClosed, writerClosed;
    /** The first failure survives a redirect even when no reader has started. */
    private Throwable failure;

    private StreamingRequest(HttpCarrierClient client, URI url, Map<String, List<String>> headers, PipeOptions.Direction dir,
                             CarrierCredential credential, HttpTarget target) {
        this.client = client;
        this.url = url;
        this.headers = headers;
        this.get = dir == PipeOptions.Direction.RECEIVE_ONLY;
        this.reads = dir != PipeOptions.Direction.SEND_ONLY;
        this.writes = !get;
        this.credential = credential;
        this.target = target;
        if (!writes) kept = null;
    }

    private Runnable watchCarrier(Runnable watcher) {
        synchronized (this) {
            if (carrierWatchers == null) carrierWatchers = new ArrayList<>();
            carrierWatchers.add(watcher);
        }
        return () -> {
            synchronized (this) {
                if (carrierWatchers == null) return;
                carrierWatchers.removeIf(registered -> registered == watcher);
                if (carrierWatchers.isEmpty()) carrierWatchers = null;
            }
        };
    }

    private void carrierChanged() {
        List<Runnable> watchers;
        synchronized (this) {
            if (carrierWatchers == null) return;
            watchers = List.copyOf(carrierWatchers);
        }
        for (var watcher : watchers) watcher.run();
    }

    private synchronized Channel carrierRequest() {
        return redirecting || failure != null || current == null ? null : current.ch;
    }

    /** Opens the carrier at url (target's URL when there is a target). */
    static PipeIo open(HttpCarrierClient client, URI url, Map<String, List<String>> headers, PipeOptions.Direction dir,
                       CarrierCredential credential, HttpTarget target) throws IOException {
        if (target != null) url = URI.create(target.url());
        StreamingRequest r = new StreamingRequest(client, url, headers, dir, credential, target);
        Channel ch = client.await(client.conns.open(url, false, false), "connect");
        try {
            // Under the lock: a redirect answered on the first request may already be replacing current.
            //noinspection SynchronizationOnLocalVariableOrMethodParameter
            synchronized (r) {
                // A bidirectional carrier reports the TLS of this connection: a redirect may only continue it there.
                if (dir == PipeOptions.Direction.BIDIRECTIONAL) r.boundConn = Requests.connection(ch);
                var opened = r.request(ch, url, List.of());
                r.current = opened.body();
                r.currentOpening = opened.written();
            }
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
        PipeIo io = PipeIo.of(r.reads ? r.new Reader() : PipeIo.NO_READER, r.writes ? r.new Writer() : PipeIo.NO_WRITER, Framing.BYTE_STREAM, "http " + dir, Requests.connection(ch), PipeIo.Capabilities.NONE);
        boolean h3 = Requests.h3(ch);
        if (dir != PipeOptions.Direction.BIDIRECTIONAL) {
            return (h3 ? Requests.pipe(io, ch) : io.withCapabilities(caps -> caps.receiveMemory(BodyCarrier.RECEIVE_MEMORY))).withCarrier(CarrierKind.SPLIT);
        }
        io = Requests.pipe(io, ch);
        if (io.capabilities().datagramChannel() != null) io = io.withCapabilities(caps -> caps.datagramChannel(r.new Datagrams()));
        return io.withCarrier(h3 ? CarrierKind.HTTP3 : CarrierKind.STREAMING);
    }

    /** Sends the request head on ch, then the credential's prefix and replay, and returns its carrier. */
    private record Opened(BodyCarrier body, ChannelFuture written) {}

    private Opened request(Channel ch, URI u, List<ByteBuf> replay) throws IOException {
        var address = Connections.address(u);
        var security = Requests.outerSecurity(ch);
        var info = new Admission.CarrierInfo(address, address, "", security.encrypted() ? u.getHost() : "", Requests.exporter(ch), RequestHead.of(Map.of()), Requests.exporter(ch) != null, io.zmux.Admission.Stage.CARRIER, io.zmux.carrier.Framing.BYTE_STREAM, false, io.zmux.Admission.OuterSecurity.CLEAR)
                .withOuterSecurity(security)
                .at(get ? Admission.Stage.HEAD : Admission.Stage.CARRIER, Framing.BYTE_STREAM, false);
        byte[] prefix = null;
        CarrierCredential.HeaderField field = null;
        if (credential != null && credential != CarrierCredential.NONE) {
            // Computed afresh for every request: a fresh prefix token.
            if (get) field = credential.header(info);
            else prefix = credential.prefix(info);
        }
        boolean h1 = !Requests.multiplexed(ch);
        HttpRequest req = openingHead(u, headers, field, get, h1);
        ChannelPromise opening = ch.newPromise();
        ChannelPromise head = ch.newPromise(); // opening's result, a failure once no response can follow it
        BodyCarrier c = new BodyCarrier(ch, Framing.BYTE_STREAM, reads, writes, new BodyCarrier.Out() {
            @Override public ChannelFuture head() { return head; }
            @Override public Object content(ByteBuf data) { return new DefaultHttpContent(data); }
            @Override public Object end() { return new DefaultLastHttpContent(); }
        }, ch::close, cause -> { HttpTransport.abort(ch); return null; });
        int gen;
        synchronized (this) { gen = generation; }
        ch.pipeline().addLast(new HttpCarrierClient.ResponseReader(c, reads, new HttpCarrierClient.ResponseHook() {
            @Override public boolean redirect(int status, String location) { return StreamingRequest.this.redirect(gen, c, status, location); }
            @Override public void response(boolean ok) { settle(gen, ok); }
        }));
        opening.addListener(done -> {
            if (done.isSuccess()) {
                head.setSuccess();
                return;
            }
            c.writeFailed(done.cause());
            boundResponse(c, gen);
            HttpTransport.writeFailed(ch, done.cause(), () -> head.setFailure(done.cause()));
        });
        var preface = prefix;
        var held = replay.isEmpty() ? List.<ByteBuf>of() : replay.stream().map(ByteBuf::retainedDuplicate).toList();
        var loop = ch.eventLoop();
        Loops.dispatch(loop, loop.inEventLoop(), () -> {
            c.start();
            writeOpening(ch, req, preface, held, opening);
        }, () -> {
            ReferenceCountUtil.release(req);
            for (ByteBuf bytes : held) bytes.release();
            opening.tryFailure(new java.nio.channels.ClosedChannelException());
        });
        // Each generation owns its buffers through the final write. Detaching
        // an old body during a redirect must not retire the replacement.
        var generationRelease = cleanup.fork();
        AdapterPorts.releasedHalf(writes ? writerOf(c) : readerOf(c)).whenComplete((v, error) -> {
            synchronized (this) {
                if (gen == generation && !redirecting) {
                    dropKept();
                    cleanup.close();
                }
            }
            generationRelease.close();
        });
        return new Opened(c, head);
    }

    static HttpRequest openingHead(URI u, Map<String, List<String>> headers, CarrierCredential.HeaderField field,
                                   boolean get, boolean h1) {
        HttpRequest req = get ? new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, HttpCarrierClient.target(u), Unpooled.EMPTY_BUFFER)
                : new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, HttpCarrierClient.target(u));
        req.headers().set(HttpHeaderNames.HOST, HttpCarrierClient.authority(u));
        headers.forEach((k, vs) -> { for (String v : vs) req.headers().add(k, v); });
        if (field != null) req.headers().add(field.name(), field.value());
        if (!get) {
            // Framing belongs to this carrier, also on a redirect. A finite POST
            // would be classified as exchange. H2/H3 stream DATA without TE.
            req.headers().remove(HttpHeaderNames.CONTENT_LENGTH);
            req.headers().remove(HttpHeaderNames.TRANSFER_ENCODING);
            req.headers().set(HttpHeaderNames.CONTENT_TYPE, Requests.OCTETS);
            if (h1) HttpUtil.setTransferEncodingChunked(req, true);
        } else {
            HttpUtil.setContentLength(req, 0);
        }
        return req;
    }

    private static void writeOpening(Channel ch, HttpRequest request, byte[] prefix, List<ByteBuf> replay, ChannelPromise opening) {
        if ((prefix == null || prefix.length == 0) && replay.isEmpty()) {
            ch.writeAndFlush(request, opening);
            return;
        }
        var writes = new PromiseCombiner(ch.eventLoop());
        writes.add(ch.write(request));
        if (prefix != null && prefix.length > 0) writes.add(ch.write(new DefaultHttpContent(Unpooled.wrappedBuffer(prefix))));
        for (ByteBuf bytes : replay) writes.add(ch.write(new DefaultHttpContent(bytes)));
        writes.finish(opening);
        ch.flush();
    }

    /**
     * A write on request gen failed: its channel closes. Before the response, that is once the response or the
     * connection's end was read, or after the client's timeout; the response brings the first input, so nothing has
     * paused reading yet. After it nothing is awaited, and a paused reader would never see the connection's end: the
     * channel closes at once.
     */
    private void boundResponse(BodyCarrier c, int gen) {
        boolean answered, first;
        synchronized (this) {
            answered = settled || gen != generation;
            first = awaited != c;
            awaited = c;
        }
        if (answered) HttpTransport.abort(c.ch);
        else if (first && c.ch.isActive()) {
            var bound = Loops.schedule(c.ch.eventLoop(), () -> HttpTransport.abort(c.ch), client.timeout.toNanos(), TimeUnit.NANOSECONDS, () -> {});
            c.ch.closeFuture().addListener(closed -> Loops.cancel(bound));
        }
    }

    /** The first response that is not a redirect: the carrier keeps no more. */
    private void settle(int gen, boolean ok) {
        URI settledUrl;
        synchronized (this) {
            if (gen != generation || settled) return;
            settled = true;
            accepted = ok;
            dropKept();
            settledUrl = url;
        }
        carrierChanged();
        if (ok && target != null) target.redirected(settledUrl.toString());
    }

    private void dropKept() {
        if (kept == null) return;
        for (ByteBuf b : kept) b.release();
        kept = null;
    }

    /**
     * A redirect answered request gen on c (its loop): true when it is followed, the request
     * repeated at the new URL; false fails c with the reason.
     */
    private boolean redirect(int gen, BodyCarrier c, int status, String location) {
        URI next;
        HttpRedirectException refused = null;
        synchronized (this) {
            if (gen != generation || settled || failure != null) return false;
            next = null;
            try {
                next = Redirects.follow(url, get ? "GET" : "POST", status, location, hops, true);
                if (writes && kept == null) {
                    throw new HttpRedirectException(status, next.toString(), "more than " + Redirects.MAX_REPLAY + " uplink bytes sent");
                }
            } catch (HttpRedirectException e) {
                failure = refused = e;
                dropKept();
            }
            if (refused == null) {
                hops++;
                generation++;
                redirecting = true;
                url = next;
            }
        }
        carrierChanged();
        if (refused != null) {
            c.lost(refused); // the carrier's error, outside the lock
            return true;
        }
        // The old request goes without a word to zmux: its bytes are replayed.
        c.detach();
        HttpTransport.abort(c.ch);
        URI u = next;
        client.conns.open(u, false, false).whenComplete((ch, err) -> {
            if (err != null) {
                fail(err);
                return;
            }
            Loops.run(ch.eventLoop(), () -> {
                BodyCarrier nc;
                ChannelFuture replayed = null;
                List<PipeWriter.Completion> done;
                PipeReader.Sink s;
                boolean closeReader, closeWriter;
                int replayGeneration;
                Throwable why = null;
                synchronized (this) {
                    if (failure != null) { ch.close(); return; }
                    replayGeneration = generation;
                    // Every byte kept so far, the writes made while redirecting among them, goes
                    // first on the new request, and later writes go to it: one step under the lock.
                    try {
                        if (boundConn != null && Requests.connection(ch) != boundConn && Requests.tls(boundConn) != null) {
                            throw new HttpRedirectException(status, u.toString(), "redirect to another TLS connection");
                        }
                        var opened = request(ch, u, kept == null ? List.of() : kept);
                        nc = opened.body();
                        replayed = opened.written();
                    } catch (IOException | RuntimeException e) {
                        ch.close();
                        why = e;
                        nc = null;
                    }
                    if (nc == null) {
                        done = null;
                        s = null;
                        closeReader = closeWriter = false;
                    } else {
                        current = nc;
                        currentOpening = replayed;
                        redirecting = false;
                        done = new ArrayList<>(deferred);
                        deferred.clear();
                        s = sink;
                        closeReader = readerClosed;
                        closeWriter = writerClosed;
                    }
                }
                if (nc == null) {
                    fail(why);
                    return;
                }
                carrierChanged();
                if (reads) {
                    if (closeReader) readerOf(nc).close();
                    else if (s != null) readerOf(nc).start(s);
                }
                if (writes && closeWriter) writerOf(nc).close();
                for (PipeWriter.Completion completion : done) replayed(replayed, replayGeneration, completion);
            }, () -> { ch.close(); fail(new java.nio.channels.ClosedChannelException()); });
        });
        return true;
    }

    /** The read half of a carrier of this request, which has one when the request reads. */
    private static PipeReader readerOf(BodyCarrier c) {
        return java.util.Objects.requireNonNull(c.reader(), "a reading request's carrier has a read half");
    }

    /** The write half of a carrier of this request, which has one when the request writes. */
    private static PipeWriter writerOf(BodyCarrier c) {
        return java.util.Objects.requireNonNull(c.writer(), "a writing request's carrier has a write half");
    }

    /** A detached request cannot deliver the failure of its replacement. */
    private void fail(Throwable cause) {
        BodyCarrier c;
        PipeReader.Sink s;
        List<PipeWriter.Completion> done;
        synchronized (this) {
            if (failure != null) return;
            failure = cause;
            c = redirecting ? null : current;
            redirecting = false;
            dropKept();
            s = c == null ? sink : null;
            sink = null;
            done = new ArrayList<>(deferred);
            deferred.clear();
        }
        carrierChanged();
        if (c == null) cleanup.close();
        else if (writes) writerOf(c).abort(cause);
        else readerOf(c).close();
        for (PipeWriter.Completion d : done) d.failed(cause);
        if (s != null) s.onError(cause);
    }

    private synchronized io.zmux.carrier.CarrierChannel datagramChannel() {
        if (!accepted || failure != null || current == null) return null;
        var stream = io.zmux.http.internal.HttpTransport.stream(current.ch);
        return stream == null ? null : stream.datagrams();
    }

    /** Native datagrams belong to the settled request and are never replayed across a redirect. */
    private final class Datagrams implements io.zmux.carrier.CarrierChannel {
        @Override public long channelStreamId() { return -1; }

        @Override public int maxChannelDatagram() {
            var lower = datagramChannel();
            return lower == null ? 0 : lower.maxChannelDatagram();
        }

        @Override public int channelDatagramLimit(int room) {
            var lower = datagramChannel();
            return lower == null ? 0 : lower.channelDatagramLimit(room);
        }

        @Override public void send(byte[] bytes, Expiry expiry, java.util.function.Consumer<Outcome> completion) {
            var lower = datagramChannel();
            if (lower == null) completion.accept(Outcome.REJECTED);
            else lower.send(bytes, expiry, completion);
        }

        @Override public Runnable receive(io.zmux.carrier.CarrierChannel.Sink sink) {
            return subscribe(lower -> lower.receive(sink));
        }

        @Override public Runnable watch(Runnable changed) {
            return subscribe(lower -> {
                Runnable stop = lower.watch(changed);
                changed.run();
                return stop;
            });
        }

        private Runnable subscribe(java.util.function.Function<io.zmux.carrier.CarrierChannel, Runnable> start) {
            final class Subscription {
                private io.zmux.carrier.CarrierChannel currentChannel;
                private Runnable stop;
                private boolean closed;

                synchronized void refresh() {
                    if (closed) return;
                    var lower = datagramChannel();
                    if (lower == currentChannel) return;
                    if (stop != null) stop.run();
                    currentChannel = lower;
                    stop = lower == null ? null : start.apply(lower);
                }

                synchronized void close() {
                    closed = true;
                    if (stop != null) stop.run();
                }
            }
            var subscription = new Subscription();
            Runnable unwatch = watchCarrier(subscription::refresh);
            subscription.refresh();
            return () -> { unwatch.run(); subscription.close(); };
        }
    }

    private abstract class Half implements AdapterPorts.ReleasingHalf {
        @Override public java.util.concurrent.CompletionStage<Void> released() { return cleanup.completion(); }
    }

    private final class Reader extends Half implements PipeReader, Requests.CarrierHalf {
        @Override public Runnable watchCarrier(Runnable watcher) { return StreamingRequest.this.watchCarrier(watcher); }
        @Override public Channel carrierRequest() { return StreamingRequest.this.carrierRequest(); }
        @Override public void start(PipeReader.Sink s) {
            BodyCarrier c;
            Throwable cause;
            synchronized (StreamingRequest.this) {
                cause = failure;
                if (cause == null) sink = s;
                c = redirecting ? null : current;
            }
            if (cause != null) s.onError(cause);
            else if (c != null) readerOf(c).start(s);
        }

        @Override public void close() {
            BodyCarrier c;
            synchronized (StreamingRequest.this) {
                readerClosed = true;
                sink = null;
                c = redirecting ? null : current;
            }
            if (c != null) readerOf(c).close();
        }
    }

    private final class Writer extends Half implements Requests.CarrierWriter {
        @Override public java.util.OptionalLong unsent() {
            synchronized (StreamingRequest.this) {
                if (redirecting) return java.util.OptionalLong.of(keptBytes);
                return current.unsent();
            }
        }

        @Override public Runnable watchCarrier(Runnable watcher) { return StreamingRequest.this.watchCarrier(watcher); }

        @Override public Channel carrierRequest() { return StreamingRequest.this.carrierRequest(); }

        @Override public void write(OutboundBatch batch, Completion done) {
            BodyCarrier c;
            int gen;
            boolean keep;
            Throwable refused;
            synchronized (StreamingRequest.this) {
                refused = failure;
                keep = refused == null && kept != null && !settled;
                if (keep) {
                    long n = batch.bytes();
                    if (keptBytes + n > Redirects.MAX_REPLAY && !redirecting) {
                        // Beyond the bound: no more is kept, and a later redirect is refused.
                        dropKept();
                        keep = false;
                    } else {
                        ByteBuffer[] segs = batch.segments(null);
                        kept.add(Unpooled.copiedBuffer(java.util.Arrays.copyOf(segs, batch.segmentCount())));
                        keptBytes += n;
                    }
                }
                if (refused == null && redirecting) {
                    // Kept: the next request sends it first.
                    deferred.add(done);
                    return;
                }
                c = current;
                gen = generation;
            }
            if (refused != null) { done.failed(refused); return; }
            boolean kept = keep;
            writerOf(c).write(batch, new Completion() {
                @Override public void completed() { done.completed(); }

                @Override public void failed(Throwable cause) {
                    // The response may still be on its way (a front that answers and closes): it
                    // decides, read before the connection's end is.
                    boundResponse(c, gen);
                    // report is safe on any thread: a loop that refuses it has it here.
                    c.ch.closeFuture().addListener(x -> Loops.run(c.ch.eventLoop(), () -> writeFailed(gen, kept, done, cause),
                            () -> writeFailed(gen, kept, done, cause)));
                }
            });
        }

        @Override public void close() {
            BodyCarrier c;
            synchronized (StreamingRequest.this) {
                writerClosed = true;
                c = redirecting ? null : current;
            }
            if (c != null) writerOf(c).close();
        }

        @Override public void abort(Throwable cause) {
            fail(cause == null ? new java.nio.channels.ClosedChannelException() : cause);
        }
    }

    /** A write that request gen repeats with its opening. */
    private void replayed(ChannelFuture opening, int gen, PipeWriter.Completion done) {
        opening.addListener(result -> {
            if (result.isSuccess()) done.completed();
            else writeFailed(gen, true, done, result.cause());
        });
    }

    /** A write on request gen failed: a kept one goes with the request that followed a redirect, any other fails. */
    private void writeFailed(int gen, boolean kept, PipeWriter.Completion done, Throwable cause) {
        ChannelFuture next = null;
        int nextGeneration;
        Throwable why;
        synchronized (this) {
            nextGeneration = generation;
            if (kept && gen != nextGeneration && failure == null) {
                if (redirecting) { deferred.add(done); return; }
                next = currentOpening;
            }
            why = failure;
        }
        if (next != null) replayed(next, nextGeneration, done);
        else done.failed(why != null ? why : cause);
    }
}
