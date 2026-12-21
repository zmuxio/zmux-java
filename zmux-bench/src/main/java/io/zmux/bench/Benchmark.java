package io.zmux.bench;

import io.zmux.helper.Splice;
import io.zmux.helper.SpliceOptions;

import io.zmux.Chunk;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.MultipathConfig;
import io.zmux.PipeAuth;
import io.zmux.PipeOptions;
import io.zmux.Preamble;
import io.zmux.Priority;
import io.zmux.Role;
import io.zmux.RuntimeConfig;
import io.zmux.Scheduler;
import io.zmux.Scheduling;
import io.zmux.SessionError;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import io.zmux.carrier.*;
import java.io.IOException;
import java.lang.management.*;
import java.net.InetSocketAddress;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ByteChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** Standalone public-API measurements and the opt-in close latency gate. */
// A command-line tool: its options are set once by main, it prints its results, and any failure ends the run.
@SuppressWarnings({"NonFinalStaticField", "SystemOut", "InterruptedExceptionSwallowed"})
public final class Benchmark {
    private Benchmark() {}

    private static final Map<String, Number> samples = new LinkedHashMap<>();
    private enum Family { STANDARD, LOADED, FOOTPRINT, CLOSE }

    private static boolean quick;
    private static Family family = Family.STANDARD;
    private record Pair(ZmuxSession client, ZmuxSession server) implements AutoCloseable {
        @Override public void close() throws java.io.IOException {
            client.close(); server.close(); client.awaitClosed(); server.awaitClosed();
        }
    }
    private static Pair openPair(PipeIo[] pipes, ZmuxConfig config, ExecutorService workers) throws Exception {
        var accepting = workers.submit(() -> Zmux.start(pipes[1], Role.SERVER, config));
        var client = Zmux.start(pipes[0], Role.CLIENT, config);
        return new Pair(client, accepting.get(10, TimeUnit.SECONDS));
    }
    private static void control(ZmuxSession session) throws Exception {
        int warmup = quick ? 2000 : 20000;
        int count = quick ? 5000 : 50000;
        for (int i = 0; i < warmup; i++) session.adapter().isJoinReady();
        long[] ns = new long[count];
        for (int i = 0; i < count; i++) {
            long start = System.nanoTime(); session.adapter().isJoinReady(); ns[i] = System.nanoTime() - start;
        }
        Arrays.sort(ns);
        samples.put("control_samples", count);
        samples.put("control_p50_ns", ns[count / 2]);
        samples.put("control_p99_ns", ns[(count * 99) / 100]);
    }
    private static void carrierStats(ZmuxSession session) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (session.observation().pipeStats().getFirst().carrierSample().isEmpty()) {
            if (System.nanoTime() - deadline >= 0) throw new IllegalStateException("no TCP carrier observation");
            // The first carrier sample has no completion signal; this bounded setup poll waits for it.
            //noinspection BusyWait
            Thread.sleep(10);
        }
        int warmup = quick ? 2000 : 20000;
        int count = quick ? 5000 : 50000;
        for (int i = 0; i < warmup; i++) {
            if (session.observation().pipeStats().getFirst().carrierSample().isEmpty()) throw new IllegalStateException("TCP carrier observation disappeared");
        }
        long[] ns = new long[count];
        for (int i = 0; i < count; i++) {
            long start = System.nanoTime();
            if (session.observation().pipeStats().getFirst().carrierSample().isEmpty()) throw new IllegalStateException("TCP carrier observation disappeared");
            ns[i] = System.nanoTime() - start;
        }
        Arrays.sort(ns);
        samples.put("tcp_carrier_stats_samples", count);
        samples.put("tcp_carrier_stats_p50_ns", ns[count / 2]);
        samples.put("tcp_carrier_stats_p99_ns", ns[count * 99 / 100]);
    }
    private static long transfer(Pair pair, ExecutorService workers, int chunk, long bytes, boolean owned) throws Exception {
        var received = workers.submit(() -> {
            try (var stream = pair.server.acceptBi(Duration.ofSeconds(10))) {
                long count = 0;
                for (Chunk data; (data = stream.readChunk(1 << 20)) != null;) {
                    try (Chunk receivedChunk = data) { count += receivedChunk.remaining(); }
                }
                return count;
            }
        });
        byte[] payload = new byte[chunk]; Arrays.fill(payload, (byte) 17);
        long start = System.nanoTime();
        try (var stream = pair.client.openBi(Preamble.EMPTY)) {
            for (long sent = 0; sent < bytes;) {
                int n = (int)Math.min(chunk, bytes - sent);
                if (owned) stream.writeChunk(Chunk.of(ByteBuffer.wrap(payload, 0, n)));
                else stream.write(ByteBuffer.wrap(payload, 0, n));
                sent += n;
            }
            stream.finish();
            if (received.get(30, TimeUnit.SECONDS) != bytes) throw new AssertionError("incomplete transfer");
        }
        return System.nanoTime() - start;
    }
    private static void bulk(EventLoops loops, ExecutorService workers) throws Exception {
        var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
        try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var pair = new Pair(Zmux.start(Zmux.dial(listener.localAddress(), io.zmux.DialOptions.DEFAULT), Role.CLIENT, config), listener.accept(Duration.ofSeconds(10)))) {
            carrierStats(pair.client);
            for (int chunk : new int[] {4096, 65536, 1048576}) {
                for (boolean owned : new boolean[] {false, true}) {
                    transfer(pair, workers, chunk, 4L << 20, owned);
                    long bytes = quick ? 8L << 20 : 128L << 20;
                    long ns = transfer(pair, workers, chunk, bytes, owned);
                    String key = "tcp_" + chunk + (owned ? "_owned" : "_copied");
                    samples.put(key + "_bytes", bytes);
                    samples.put(key + "_ns", ns);
                    samples.put(key + "_bytes_per_second", bytes * 1e9 / ns);
                }
            }
        }
    }
    private static void throughput(String key, long bytes, long ns) {
        samples.put(key + "_bytes", bytes);
        samples.put(key + "_ns", ns);
        samples.put(key + "_bytes_per_second", bytes * 1e9 / ns);
    }

    /** A splice between two memory sessions: endpoint -> (a spliced to b) -> destination. */
    private static void splice(EventLoops loops, ExecutorService workers) throws Exception {
        var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
        try (var left = openPair(MemoryPipe.pair(Framing.BYTE_STREAM), config, workers);
             var right = openPair(MemoryPipe.pair(Framing.BYTE_STREAM), config, workers)) {
            long bytes = quick ? 8L << 20 : 128L << 20;
            var endpoint = left.client.openBi(Preamble.EMPTY);
            endpoint.write(new byte[] {1});
            var a = left.server.acceptBi(Duration.ofSeconds(10));
            if (a.read(ByteBuffer.allocate(1)) != 1) throw new AssertionError("no first byte");
            var b = right.client.openBi(Preamble.EMPTY);
            var spliced = Splice.splice(a, b, SpliceOptions.DEFAULT);
            var destination = workers.submit(() -> right.server.acceptBi(Duration.ofSeconds(10)));
            // The destination is accepted once the first relayed bytes opened b.
            long ns, start = System.nanoTime();
            var sender = workers.submit(() -> relayedSend(endpoint, bytes));
            try (var to = destination.get(10, TimeUnit.SECONDS)) {
                long count = 0;
                for (Chunk data; (data = to.readChunk(1 << 20)) != null;) {
                    try (Chunk c = data) { count += c.remaining(); }
                }
                ns = System.nanoTime() - start;
                if (count != bytes) throw new AssertionError("incomplete splice");
                sender.get(10, TimeUnit.SECONDS);
                to.finish();
            }
            endpoint.close();
            spliced.get(10, TimeUnit.SECONDS);
            throughput("splice_memory", bytes, ns);
        }
    }

    private static Void relayedSend(ZmuxStream from, long bytes) throws Exception {
        byte[] payload = new byte[65536]; Arrays.fill(payload, (byte) 29);
        for (long sent = 0; sent < bytes;) {
            int n = (int) Math.min(payload.length, bytes - sent);
            from.write(ByteBuffer.wrap(payload, 0, n));
            sent += n;
        }
        from.finish();
        return null;
    }

    /** A session over one HTTP exchange carrier on loopback (plain HTTP, binary pieces). */
    private static void exchange(EventLoops loops, ExecutorService workers) throws Exception {
        byte[] psk = new byte[32]; Arrays.fill(psk, (byte) 9);
        var exchange = io.zmux.http.ExchangeConfig.builder(psk).upPieceSize(256 << 10).downPieceSize(256 << 10).build();
        var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
        var group = new io.netty.channel.MultiThreadIoEventLoopGroup(2, io.netty.channel.nio.NioIoHandler.newFactory());
        try (var listener = Zmux.listener(ListenerConfig.of(config))) {
            var endpoint = io.zmux.http.HttpEndpoint.builder(listener).exchange(exchange).build();
            var server = new io.netty.bootstrap.ServerBootstrap().group(group).channel(io.netty.channel.socket.nio.NioServerSocketChannel.class)
                    .childHandler(endpoint.initializer(null, null)).bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)).sync().channel();
            String base = "http://localhost:" + ((InetSocketAddress) server.localAddress()).getPort() + "/z";
            try (var http = io.zmux.http.HttpCarrierClient.builder().group(group).timeout(Duration.ofSeconds(10)).build();
                 var pair = new Pair(Zmux.start(http.dial(base, exchange), Role.CLIENT, config), listener.accept(Duration.ofSeconds(10)))) {
                transfer(pair, workers, 65536, 1L << 20, false);
                long bytes = quick ? 4L << 20 : 64L << 20;
                throughput("exchange_http", bytes, transfer(pair, workers, 65536, bytes, false));
            } finally {
                endpoint.close();
                server.close().syncUninterruptibly();
            }
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    private record BulkResult(long bytes, long checksum) {}

    private static void ioTimeouts(ZmuxStream stream) {
        stream.setReadTimeout(Duration.ofSeconds(10));
        stream.setWriteTimeout(Duration.ofSeconds(10));
    }
    private static byte[] request(int sequence) {
        byte[] b = new byte[32];
        new Random(sequence).nextBytes(b);
        return b;
    }
    private static void readExactly(ZmuxStream stream, byte[] b) throws Exception {
        var dst = ByteBuffer.wrap(b);
        while (dst.hasRemaining()) if (stream.read(dst) < 0) throw new AssertionError("truncated response");
        if (stream.read(ByteBuffer.allocate(1)) != -1) throw new AssertionError("unexpected trailing data");
    }
    private static long[] roundTrips(Pair pair, ExecutorService workers, int count) throws Exception {
        var echo = workers.submit(() -> {
            for (int i = 0; i < count; i++) {
                try (var stream = pair.server.acceptBi(Duration.ofSeconds(10))) {
                    ioTimeouts(stream);
                    byte[] b = new byte[32]; readExactly(stream, b);
                    if (!Arrays.equals(b, request(i))) throw new AssertionError("request mismatch");
                    stream.write(ByteBuffer.wrap(b)); stream.finish();
                }
            }
            return true;
        });
        try {
            long[] ns = new long[count];
            for (int i = 0; i < count; i++) {
                byte[] sent = request(i), got = new byte[32];
                long start = System.nanoTime();
                try (var stream = pair.client.openBi(Preamble.EMPTY)) {
                    ioTimeouts(stream); stream.setPriority(new Priority(0, false));
                    stream.write(ByteBuffer.wrap(sent)); stream.finish(); readExactly(stream, got);
                    if (!Arrays.equals(sent, got)) throw new AssertionError("response mismatch");
                }
                ns[i] = System.nanoTime() - start;
            }
            echo.get(15, TimeUnit.SECONDS);
            Arrays.sort(ns);
            return ns;
        } finally { echo.cancel(true); }
    }
    private static void latencySamples(String key, long[] ns) {
        samples.put(key + "_samples", ns.length);
        samples.put(key + "_p50_ns", ns[ns.length / 2]);
        samples.put(key + "_p99_ns", ns[(ns.length * 99) / 100]);
        samples.put(key + "_max_ns", ns[ns.length - 1]);
    }
    /** Bench has no dependency on the core test fixtures. This channel exposes whole-close only. */
    private record WholeSocket(SocketChannel channel) implements ByteChannel {
        @Override public int read(ByteBuffer dst) throws IOException { return channel.read(dst); }
        @Override public int write(ByteBuffer src) throws IOException { return channel.write(src); }
        @Override public boolean isOpen() { return channel.isOpen(); }
        @Override public void close() throws IOException { channel.close(); }
    }

    private static PipeIo closePipe(SocketChannel socket, boolean whole) {
        ByteChannel channel = whole ? new WholeSocket(socket) : socket;
        return PipeChannel.pipe(channel, channel, Framing.BYTE_STREAM, 1 << 16);
    }

    private static void closeExchange(EventLoops loops, ExecutorService workers) throws Exception {
        var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
        var timeout = Duration.ofSeconds(20);
        var remote = new SessionError.ApplicationClosed(42, "benchmark", true);
        var local = new SessionError.ApplicationClosed(42, "benchmark", false);
        int warmup = quick ? 2 : 5;
        int count = quick ? 10 : 100;
        try (var listener = ServerSocketChannel.open().bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))) {
            for (boolean whole : new boolean[] {false, true}) {
                long[] ns = new long[count];
                for (int i = -warmup; i < count; i++) {
                    try (var a = SocketChannel.open(listener.getLocalAddress()); var b = listener.accept();
                         var pair = openPair(new PipeIo[] {closePipe(a, whole), closePipe(b, whole)}, config, workers)) {
                        long start = System.nanoTime();
                        pair.client.close(42, "benchmark");
                        var serverEnd = pair.server.awaitClosed(timeout);
                        var clientEnd = pair.client.awaitClosed(timeout);
                        long elapsed = System.nanoTime() - start;
                        if (!remote.equals(serverEnd) || !local.equals(clientEnd) || a.isOpen() || b.isOpen()) {
                            throw new AssertionError("close exchange did not give both carriers back");
                        }
                        if (i >= 0) ns[i] = elapsed;
                    }
                }
                Arrays.sort(ns);
                String key = whole ? "close_whole_socket" : "close_tcp";
                latencySamples(key, ns);
                long p95 = ns[Math.ceilDiv(ns.length * 95, 100) - 1];
                samples.put(key + "_p95_ns", p95);
                long worst = ns[ns.length - 1];
                if (!quick && (p95 >= TimeUnit.MILLISECONDS.toNanos(100) || worst >= TimeUnit.MILLISECONDS.toNanos(500))) {
                    throw new AssertionError(key + " p95=" + p95 + " ns, max=" + worst + " ns");
                }
            }
        }
    }

    private static void loadedCase(EventLoops loops, ExecutorService workers, int pipes,
                                   Scheduler scheduler, int round, boolean reverse) throws Exception {
        var builder = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).scheduling(Scheduling.builder().scheduler(scheduler).build());
        if (pipes > 1) builder
                .multipath(MultipathConfig.builder().steadyAttachments(pipes).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                .scheduling(Scheduling.builder().noProbation().build());
        var config = builder.build();
        String key = "rr_tcp" + pipes + "_" + scheduler + (reverse ? "_reverse" : "_forward") + "_round" + round;
        System.out.println("BENCH_PROGRESS," + key);
        try (var listener = Zmux.listener(ListenerConfig.of(config)).serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var connected = new Pair(Zmux.start(Zmux.dial(listener.localAddress(), io.zmux.DialOptions.DEFAULT), Role.CLIENT, config), listener.accept(Duration.ofSeconds(10)))) {
            var pair = reverse ? new Pair(/* client= */ connected.server, /* server= */ connected.client) : connected;
            for (int i = 1; i < pipes; i++) connected.client.addPipe(Zmux.dial(listener.localAddress(), io.zmux.DialOptions.DEFAULT), PipeOptions.defaults());
            long readyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (pipes > 1 && (eligible(pair.client) != pipes || eligible(pair.server) != pipes)) {
                if (System.nanoTime() >= readyDeadline) throw new AssertionError("pipes not eligible");
                //noinspection BusyWait: pipe eligibility has no change notification to wait on
                Thread.sleep(1);
            }
            int warmup = quick ? 20 : 200, count = quick ? 100 : 2000;
            roundTrips(pair, workers, warmup);
            latencySamples(key + "_idle", roundTrips(pair, workers, count));
            var stop = new java.util.concurrent.atomic.AtomicBoolean();
            var receiving = new CountDownLatch(1);
            var progress = new java.util.concurrent.atomic.AtomicLong();
            var received = workers.submit(() -> {
                try (var stream = pair.server.acceptBi(Duration.ofSeconds(10))) {
                    ioTimeouts(stream);
                    var crc = new java.util.zip.CRC32(); long bytes = 0;
                    for (Chunk data; (data = stream.readChunk(1 << 20)) != null;) {
                        try (Chunk chunk = data) {
                            bytes += chunk.remaining();
                            chunk.withBuffer(crc::update);
                            progress.set(bytes);
                        }
                        receiving.countDown();
                    }
                    return new BulkResult(bytes, crc.getValue());
                }
            });
            var sent = workers.submit(() -> {
                try (var stream = pair.client.openBi(Preamble.EMPTY)) {
                    ioTimeouts(stream); stream.setPriority(new Priority(7, true));
                    byte[] b = new byte[65536]; new Random(17).nextBytes(b);
                    var crc = new java.util.zip.CRC32(); long bytes = 0;
                    while (!stop.get()) {
                        stream.write(ByteBuffer.wrap(b)); crc.update(b); bytes += b.length;
                    }
                    stream.finish(); return new BulkResult(bytes, crc.getValue());
                }
            });
            try {
                if (!receiving.await(10, TimeUnit.SECONDS)) throw new AssertionError("bulk never became active");
                roundTrips(pair, workers, warmup);
                var before = pair.client.observation().pipeStats();
                long bulkBefore = progress.get();
                long start = System.nanoTime();
                latencySamples(key + "_loaded", roundTrips(pair, workers, count));
                long elapsed = System.nanoTime() - start;
                var after = pair.client.observation().pipeStats();
                long bytes = 0;
                for (var a : after) {
                    var b = before.stream().filter(x -> x.pipe().equals(a.pipe())).findFirst().orElseThrow();
                    long delta = a.bytesSent() - b.bytesSent(); bytes += delta;
                    samples.put(key + "_pipe" + a.pipe() + "_sent_bytes", delta);
                }
                long bulkDelta = progress.get() - bulkBefore;
                if (bulkDelta <= 0) throw new AssertionError("bulk made no progress");
                samples.put(key + "_bulk_received_interval_bytes", bulkDelta);
                samples.put(key + "_interval_ns", elapsed);
                samples.put(key + "_wire_bytes", bytes);
                stop.set(true);
                var written = sent.get(15, TimeUnit.SECONDS); var read = received.get(15, TimeUnit.SECONDS);
                if (!written.equals(read) || written.bytes() == 0) throw new AssertionError("bulk mismatch");
                samples.put(key + "_bulk_total_bytes", written.bytes());
            } finally {
                stop.set(true);
                pair.close(); // Wake blocked I/O before cancelling workers or closing their executor.
                sent.cancel(true); received.cancel(true);
            }
        }
    }
    private static int eligible(ZmuxSession s) {
        int n = 0;
        for (var p : s.observation().pipeStats()) if (p.eligible()) n++;
        return n;
    }
    private static void loaded(EventLoops loops, ExecutorService workers) throws Exception {
        for (int round = 0; round < (quick ? 1 : 3); round++) {
            for (boolean reverse : new boolean[] {false, true}) {
                loadedCase(loops, workers, 1, Scheduler.AFFINITY, round, reverse);
                loadedCase(loops, workers, 4, Scheduler.SPREAD_ETA, round, reverse);
                loadedCase(loops, workers, 4, Scheduler.SPREAD_ROUND_ROBIN, round, reverse);
            }
        }
    }
    private static long heap() throws InterruptedException {
        // A retained-heap estimate. GC/JIT noise is reported as measured, including negative deltas.
        for (int i = 0; i < 3; i++) { System.gc(); Thread.sleep(100); }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }
    private static long direct() {
        return ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                .filter(pool -> pool.getName().equals("direct")).mapToLong(BufferPoolMXBean::getMemoryUsed).sum();
    }
    private static void warmFootprint(ExecutorService workers, ZmuxConfig config) throws Exception {
        for (int i = 0; i < 8; i++) {
            try (var pair = openPair(MemoryPipe.pair(Framing.BYTE_STREAM), config, workers)) {
                var warm = new ArrayList<ZmuxStream>();
                openAccepted(pair, warm, 32);
                for (var stream : warm) stream.close();
            }
        }
    }
    // Match IdleFootprint. Provisional streams consume credit but cannot trigger MAX_STREAMS.
    private static void openAccepted(Pair pair, ArrayList<ZmuxStream> streams, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            var writer = pair.client.openBi(Preamble.EMPTY);
            writer.pinId();
            writer.flush();
            streams.add(writer);
            streams.add(pair.server.acceptBi());
        }
    }

    private static void footprint(EventLoops loops, ExecutorService workers, boolean multipath) throws Exception {
        int count = quick ? 20 : 200;
        var builder = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build());
        if (multipath) builder.multipath(MultipathConfig.builder().steadyAttachments(8).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build());
        var config = builder.build();
        warmFootprint(workers, config);
        String prefix = multipath ? "mp_bootstrap_" : "";
        var pipes = new ArrayList<PipeIo[]>();
        var pairs = new ArrayList<Pair>();
        var streams = new ArrayList<ZmuxStream>();
        for (int i = 0; i < count; i++) pipes.add(MemoryPipe.pair(Framing.BYTE_STREAM));
        long baseline = heap(), directBaseline = direct();
        try {
            for (var pipe : pipes) pairs.add(openPair(pipe, config, workers));
            long sessions = heap(), directSessions = direct();
            openAccepted(pairs.getFirst(), streams, 200);
            long withStreams = heap();
            samples.put(prefix + "footprint_session_count", 2 * count);
            samples.put(prefix + "retained_heap_per_session_estimate", (sessions - baseline) / (2L * count));
            samples.put(prefix + "direct_bytes_per_session_estimate", (directSessions - directBaseline) / (2L * count));
            samples.put(prefix + "footprint_accepted_stream_pairs", streams.size() / 2);
            samples.put(prefix + "retained_heap_per_accepted_stream_pair_estimate", (withStreams - sessions) / (streams.size() / 2));
        } finally {
            java.lang.ref.Reference.reachabilityFence(pipes);
            java.lang.ref.Reference.reachabilityFence(pairs);
            java.lang.ref.Reference.reachabilityFence(streams);
            for (var stream : streams) stream.close();
            for (var pair : pairs) pair.close();
        }
    }
    private static String quote(String s) { return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""; }
    private static void select(Family requested) {
        if (family != Family.STANDARD && family != requested) throw new IllegalArgumentException("choose one measurement family");
        family = requested;
    }

    static void main(String[] args) throws Exception {
        Path result = Path.of("target/benchmark.json");
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--quick")) quick = true;
            else if (args[i].equals("--loaded-only")) select(Family.LOADED);
            else if (args[i].equals("--footprint-only")) select(Family.FOOTPRINT);
            else if (args[i].equals("--close-only")) select(Family.CLOSE);
            else if (args[i].equals("--result-file") && i + 1 < args.length) result = Path.of(args[++i]);
            else throw new IllegalArgumentException("usage: [--quick] [--loaded-only|--footprint-only|--close-only] --result-file PATH");
        }
        Thread watchdog = Thread.ofPlatform().daemon(true).start(() -> {
            try { Thread.sleep(Duration.ofMinutes(5)); Runtime.getRuntime().halt(124); }
            catch (InterruptedException expected) { /* Measurements completed. */ }
        });
        try {
            try (EventLoops loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                switch (family) {
                    case LOADED -> loaded(loops, workers);
                    case CLOSE -> closeExchange(loops, workers);
                    case FOOTPRINT -> {
                        footprint(loops, workers, false);
                        footprint(loops, workers, true);
                    }
                    case STANDARD -> {
                        var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
                        try (var pair = openPair(MemoryPipe.pair(Framing.BYTE_STREAM), config, workers)) { control(pair.client); }
                        bulk(loops, workers);
                        splice(loops, workers);
                        exchange(loops, workers);
                        footprint(loops, workers, false);
                    }
                }
                if (io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops) != 0) throw new AssertionError("outstanding receive buffers");
            }
            StringBuilder json = new StringBuilder("{\n  \"java\": ").append(quote(System.getProperty("java.version")))
                    .append(",\n  \"os\": ").append(quote(System.getProperty("os.name") + " " + System.getProperty("os.arch")))
                    .append(",\n  \"profile\": ").append(quote(quick ? "quick" : "full"));
            json.append(",\n  \"family\": ");
            json.append(quote(family.name().toLowerCase(Locale.ROOT)));
            for (var entry : samples.entrySet()) json.append(",\n  ").append(quote(entry.getKey())).append(": ").append(entry.getValue());
            json.append("\n}\n");
            Path dir = result.toAbsolutePath().getParent();
            if (dir != null) Files.createDirectories(dir);
            //noinspection JvmTaintAnalysis: the result file is the one the operator names on the command line
            Files.writeString(result, json); System.out.print(json);
        } finally { watchdog.interrupt(); }
    }
}
