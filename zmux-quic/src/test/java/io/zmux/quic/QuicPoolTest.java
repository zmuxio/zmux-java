package io.zmux.quic;

import java.io.IOException;
import static org.junit.jupiter.api.Assertions.*;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.PipeOptions;
import io.zmux.PoolDecision;
import io.zmux.PoolMember;
import io.zmux.PoolPolicy;
import io.zmux.PoolView;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import io.zmux.carrier.PipeIo;
import java.time.Duration;
import java.nio.file.*;
import java.util.List;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class QuicPoolTest {
    @BeforeAll static void tls() throws Exception { TestTls.init(); }
    @FunctionalInterface interface Checked { boolean get() throws Exception; }
    static void until(Checked c) throws Exception {
        io.zmux.nettytest.Eventually.await(Duration.ofSeconds(20), "QUIC pool state", c::get);
    }
    static void release(PipeIo io) { try { io.reader().close(); } finally { io.writer().abort(new java.io.IOException("released")); } }
    private static String pending(QuicClient client) throws Exception {
        var field = QuicClient.class.getDeclaredField("pending"); field.setAccessible(true);
        return field.get(client).toString();
    }
    private static void nativeState(StringBuilder b, String role, QuicClient client, QuicServer server) {
        var connections = client == null ? server.connections() : client.connections();
        for (var c : connections) {
            b.append(role).append(" channel=").append(c).append(" active=").append(c.isActive())
                    .append(" loopShutdown=").append(c.eventLoop().isShuttingDown())
                    .append(" local=").append(c.localSocketAddress()).append(" remote=").append(c.remoteSocketAddress()).append('\n');
            try { b.append("stats=").append(c.collectStats().get(200, TimeUnit.MILLISECONDS)).append('\n'); }
            catch (Exception error) { b.append("stats unavailable: ").append(error).append('\n'); }
        }
    }
    private static void diagnose(long started, QuicPoolTest.Fixture f, QuicPool pool, CompletableFuture<PipeIo> future) throws Exception {
        var b = new StringBuilder("elapsed_ns=" + (System.nanoTime()-started) + " future=" + future + "\n");
        b.append("pool=").append(pool.connections()).append("\npending=").append(pending(f.client)).append('\n');
        var datagrams = QuicClient.class.getDeclaredField("datagrams"); datagrams.setAccessible(true);
        b.append("client UDP endpoints=").append(datagrams.get(f.client)).append(" server UDP=").append(f.server.address()).append('\n');
        for (String name : List.of("opening", "requests")) {
            var field = QuicPool.class.getDeclaredField(name); field.setAccessible(true);
            synchronized (pool) {
                Object value = field.get(pool); b.append(name).append('=').append(value).append('\n');
                if (name.equals("opening") && value != null) {
                    for (var detail : value.getClass().getDeclaredFields()) {
                        detail.setAccessible(true); b.append(detail.getName()).append('=').append(detail.get(value)).append('\n');
                    }
                }
            }
        }
        nativeState(b,"client",f.client,null); nativeState(b,"server",null,f.server);
        for (var entry : Thread.getAllStackTraces().entrySet()) {
            var t = entry.getKey(); b.append("\nTHREAD ").append(t.getName()).append(' ').append(t.getState()).append('\n');
            for (var frame : entry.getValue()) b.append("  ").append(frame).append('\n');
        }
        Path out = Path.of(System.getProperty("zmux.startup.diagnostics", "target"));
        Files.createDirectories(out); Files.writeString(out.resolve("quic-startup-" + System.nanoTime() + ".txt"),b);
    }
    static PipeIo firstPipe(Fixture f, QuicPool pool) throws Exception {
        long started = System.nanoTime();
        var opened = pool.openPipeAsync(io.zmux.OpenRequest.bidi());
        try { return opened.get(5,TimeUnit.SECONDS); }
        catch (TimeoutException timeout) {
            try { diagnose(started,f,pool,opened); }
            catch (Exception diagnosticFailure) { timeout.addSuppressed(diagnosticFailure); }
            finally { opened.cancel(false); }
            throw timeout;
        }
    }
    static final class Fixture implements AutoCloseable {
        final EventLoops loops=EventLoops.create(3);
        final ZmuxConfig config=QuicEndpointTest.config(loops);
        final ZmuxListener local=Zmux.listener(ListenerConfig.of(config)),remote=Zmux.listener(ListenerConfig.of(config));
        final QuicServer server;
        final QuicClient client;
        Fixture() throws Exception {
            server=new QuicServer(QuicTest.any(),TestTls.server,QuicOptions.defaults(),remote);
            client=new QuicClient(TestTls.client,QuicOptions.defaults(),local);
        }
        QuicPool pool(int concurrent,PoolPolicy policy) { return pool(concurrent,policy,null); }
        QuicPool poolWithClock(PoolPolicy policy, AtomicLong clock) {
            return QuicPool.builder(client, server.address(), "localhost").policy(policy).clock(clock::get).build();
        }
        QuicPool pool(int concurrent,PoolPolicy policy,java.util.function.Consumer<Throwable> rejected) {
            var b = QuicPool.builder(client, server.address(), "localhost").limits(QuicPool.Limits.defaults().withMaxPipesPerConnection(concurrent));
            if (policy != null) b.policy(policy);
            if (rejected != null) b.decisionRejected(rejected);
            return b.build();
        }
        QuicPool pool(int concurrent,long lifetime,Duration age) {
            return QuicPool.builder(client, server.address(), "localhost").limits(limits(concurrent, lifetime, age)).build();
        }
        static QuicPool.Limits limits(int concurrent, long lifetime, Duration age) {
            var l = QuicPool.Limits.defaults().withMaxPipesPerConnection(concurrent);
            if (lifetime > 0) l = l.withMaxPipesPerConnectionLifetime(lifetime);
            return age.isZero() ? l : l.withMaxConnectionAge(age);
        }
        @Override public void close() throws IOException { client.close();server.close();local.close();remote.close();loops.close();assertEquals(0,io.zmux.internal.diag.Diagnostics.outstandingBuffers(loops)); }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void concurrentRequestsShareDialsAndRespectReservationLimits() throws Exception {
        try (var f=new Fixture();var pool=f.pool(2,0,Duration.ZERO)) {
            var futures=new ArrayList<CompletableFuture<PipeIo>>();
            for(int i=0;i<12;i++) futures.add(pool.openPipeAsync(io.zmux.OpenRequest.bidi()));
            var carriers=new ArrayList<PipeIo>();
            try {
                for(var future:futures) carriers.add(future.get(8,TimeUnit.SECONDS));
                assertEquals(6,pool.connections().size(),"shared pending dial should fill available slots before dialing again");
                var groups=new HashSet<Long>();
                for(var info:pool.connections()) { assertEquals(2,info.active());assertEquals(2,info.total());assertTrue(info.fateGroup()>0 && info.fateGroup()<(1L<<62));groups.add(info.fateGroup()); }
                assertEquals(6,groups.size());
                for(var io:carriers) assertTrue(groups.contains(io.capabilities().fateGroup()));
            } finally { for(var io:carriers) release(io); }
            until(() -> pool.connections().stream().allMatch(c -> c.active()==0));
            pool.close();until(() -> pool.connections().isEmpty());
        }
    }
    @Test void cancellingPrivateSetupReleasesTheConnectionAndLayer() throws Exception {
        try (var f = new Fixture()) {
            for (int i = 0; i < 200; i++) {
                var entered = new CompletableFuture<PipeIo>();
                var layer = new CompletableFuture<PipeIo>();
                var options = ConnectOptions.registered().withLayer(pipe -> {
                    entered.complete(pipe);
                    return layer;
                });
                var connect = f.client.connectAsync(f.server.address(), "localhost", options);
                var pipe = entered.get(10, TimeUnit.SECONDS);
                try {
                    var connection = (io.netty.handler.codec.quic.QuicChannel) pipe.carrierConn();
                    assertTrue(connect.cancel(true));
                    layer.handle((value, failure) -> failure).get(10, TimeUnit.SECONDS);
                    assertTrue(layer.isCancelled());
                    connection.closeFuture().get(10, TimeUnit.SECONDS);
                } finally {
                    release(pipe);
                }
            }
        }
    }

    @Test void delegatedAbsenceDoesNotInheritOrShareStandaloneCredentials() throws Exception {
        var credential = new io.zmux.CarrierCredential() {
            @Override public byte[] prefix(io.zmux.Admission.CarrierInfo info) { return new byte[0]; }
            @Override public HeaderField header(io.zmux.Admission.CarrierInfo info) { throw new AssertionError(); }
        };
        try (var f = new Fixture();
             var pool = QuicPool.builder(f.client, f.server.address(), "localhost").credential(credential).limits(Fixture.limits(2, 2, Duration.ZERO)).build()) {
            var direct = io.zmux.OpenRequest.bidi();
            var delegated = new io.zmux.OpenRequest(direct.setup(), 0, direct.stage(), direct.need(), direct.layout(),
                    io.zmux.CarrierCredential.NONE, direct.timeout(), direct.lifetime(), direct.cause());
            for (int i = 0; i < 200; i++) {
                var one = pool.openPipeAsync(direct);
                var two = pool.openPipeAsync(delegated);
                var a = one.get(10, TimeUnit.SECONDS);
                try {
                    var b = two.get(10, TimeUnit.SECONDS);
                    try { assertNotSame(a.carrierConn(), b.carrierConn()); }
                    finally { release(b); }
                } finally { release(a); }
            }
        }
    }

    @Test void lifetimeRetiresOnlyAfterTheLastStreamAndReusesFreeSlots() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,3,Duration.ZERO)) {
            var one=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            var two=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            assertSame(one.carrierConn(),two.carrierConn());assertEquals(one.capabilities().fateGroup(),two.capabilities().fateGroup());
            release(one);until(() -> pool.connections().getFirst().active()==1);
            var three=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            assertSame(two.carrierConn(),three.carrierConn());assertTrue(pool.connections().getFirst().retiring());
            var four=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            assertNotSame(three.carrierConn(),four.carrierConn());
            var original=(io.netty.handler.codec.quic.QuicChannel)two.carrierConn();assertTrue(original.isActive());
            release(two);release(three);until(() -> !original.isActive());
            release(four);
        }
    }
    @Test void ageRetirementDrainsActiveConnectionsAndClosesIdleOnesWithoutFurtherGets() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,0,Duration.ofMillis(150))) {
            var one=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            var original=(io.netty.handler.codec.quic.QuicChannel)one.carrierConn();
            until(() -> pool.connections().getFirst().retiring());assertTrue(original.isActive());
            var two=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);assertNotSame(one.carrierConn(),two.carrierConn());
            release(one);until(() -> !original.isActive());release(two);until(() -> pool.connections().isEmpty());
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void poolCloseKeepsJoinedTrafficAndReleasesConnectionAfterItsStreamsEnd() throws Exception {
        try(var f=new Fixture();var workers=Executors.newVirtualThreadPerTaskExecutor();var pool=f.pool(2,0,Duration.ZERO)) {
            var a=f.client.connectAsync(f.server.address(), "localhost", ConnectOptions.registered()).get(8,TimeUnit.SECONDS);
            var b=f.remote.accept(Duration.ofSeconds(5));assertNotNull(b);
            try {
                var bootstrap=f.client.connections().getFirst();
                var first=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
                var second=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
                a.addPipe(first,PipeOptions.defaults());a.addPipe(second,PipeOptions.defaults());
                var pooled=(io.netty.handler.codec.quic.QuicChannel)first.carrierConn();
                pool.close();assertTrue(pooled.isActive());bootstrap.close().sync();
                QuicTest.transfer(workers,a,b,4,128<<10);QuicTest.transfer(workers,b,a,2,64<<10);
                assertThrows(ExecutionException.class,() -> pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(2,TimeUnit.SECONDS));
                QuicEndpointTest.closed(a,b);until(() -> pool.connections().isEmpty() && !pooled.isActive());
            } finally { QuicEndpointTest.closed(a,b); }
        }
    }
    @Test void cancellationDoesNotReturnAPendingNativeStreamSlotEarlyAndCountsTheCreatedStream() throws Exception {
        try(var f=new Fixture();var pool=f.pool(1,2,Duration.ZERO)) {
            var first=firstPipe(f,pool);
            var connection=(io.netty.handler.codec.quic.QuicChannel)first.carrierConn();release(first);
            until(() -> pool.connections().getFirst().active()==0);
            var entered=new CountDownLatch(1);var proceed=new CountDownLatch(1);
            connection.eventLoop().execute(() -> { entered.countDown();try { proceed.await(3,TimeUnit.SECONDS); } catch(InterruptedException e) { Thread.currentThread().interrupt(); } });
            assertTrue(entered.await(2,TimeUnit.SECONDS));
            try {
                var pending=pool.openPipeAsync(io.zmux.OpenRequest.bidi());assertTrue(pending.cancel(false));
                assertEquals(1,pool.connections().getFirst().active(),"cancelled notification is not native resource completion");
            } finally { proceed.countDown(); }
            // Disposal closes the channel asynchronously on its event loop; wait for both effects.
            until(() -> pool.connections().isEmpty() && !connection.isActive());
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void failedConnectionsAreNotReusedAndOneCancelledWaiterDoesNotCancelOtherDialWaiters() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,0,Duration.ZERO)) {
            var old=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            ((io.netty.handler.codec.quic.QuicChannel)old.carrierConn()).close().sync();until(() -> pool.connections().isEmpty());
            var next=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            assertNotSame(old.carrierConn(),next.carrierConn());assertNotEquals(old.capabilities().fateGroup(),next.capabilities().fateGroup());release(next);
        }
        try(var f=new Fixture();var blackhole=new java.net.DatagramSocket(QuicTest.any());
            var pool=QuicPool.builder(f.client, (java.net.InetSocketAddress)blackhole.getLocalSocketAddress(), "localhost").build()) {
            var one=pool.openPipeAsync(io.zmux.OpenRequest.bidi());var two=pool.openPipeAsync(io.zmux.OpenRequest.bidi());
            assertTrue(one.cancel(false));
            f.client.nativeLoop().submit(() -> {}).get(20, TimeUnit.SECONDS);
            assertFalse(two.isDone());
            pool.close();assertThrows(ExecutionException.class,() -> two.get(3,TimeUnit.SECONDS));
        }
    }
    @Test void closingPoolWinsAgainstSuccessWhileFailureNotificationsAreStillRunning() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,0,Duration.ZERO);var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var warm=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            var connection=(io.netty.handler.codec.quic.QuicChannel)warm.carrierConn();release(warm);
            until(() -> pool.connections().getFirst().active()==0);
            var nativeEntered=new CountDownLatch(1);var nativeProceed=new CountDownLatch(1);
            var failed=new CountDownLatch(1);var finishFailure=new CountDownLatch(1);
            var once=new java.util.concurrent.atomic.AtomicBoolean();
            connection.eventLoop().execute(() -> { nativeEntered.countDown();try { nativeProceed.await(3,TimeUnit.SECONDS); } catch(InterruptedException e) { Thread.currentThread().interrupt(); } });
            assertTrue(nativeEntered.await(2,TimeUnit.SECONDS));
            var one=pool.openPipeAsync(io.zmux.OpenRequest.bidi());var two=pool.openPipeAsync(io.zmux.OpenRequest.bidi());
            for(var future:java.util.List.of(one,two)) future.whenComplete((value,error) -> {
                if(error!=null && once.compareAndSet(false,true)) {
                    failed.countDown();try { finishFailure.await(3,TimeUnit.SECONDS); } catch(InterruptedException e) { Thread.currentThread().interrupt(); }
                }
            });
            var stopping=workers.submit(pool::close);
            try {
                assertTrue(failed.await(2,TimeUnit.SECONDS));nativeProceed.countDown();
                until(() -> pool.connections().isEmpty());
                assertTrue(!one.isDone() || one.isCompletedExceptionally());
                assertTrue(!two.isDone() || two.isCompletedExceptionally());
            } finally { nativeProceed.countDown();finishFailure.countDown();stopping.get(4,TimeUnit.SECONDS); }
        }
    }
    @SuppressWarnings("UndefinedEquals") // the wrapped set holds CompletableFutures, whose equality is identity
    @Test void cancelledOldFactoryCannotStartAlongsideItsReplacement() throws Exception {
        try(var f=new Fixture();var pool=f.pool(1,0,Duration.ZERO)) {
            var field=QuicClient.class.getDeclaredField("pending");field.setAccessible(true);
            // The field's declared type, read by reflection.
            @SuppressWarnings("unchecked") var original=(java.util.Set<CompletableFuture<?>>)field.get(f.client);
            var calls=new java.util.concurrent.atomic.AtomicInteger();var entered=new CountDownLatch(1);var proceed=new CountDownLatch(1);
            java.util.Set<CompletableFuture<?>> gate=new java.util.AbstractSet<>() {
                @Override public java.util.Iterator<CompletableFuture<?>> iterator() { return original.iterator(); }
                @Override public int size() { return original.size(); }
                @Override public boolean remove(Object value) { return original.remove(value); }
                @Override public boolean add(CompletableFuture<?> value) {
                    if(calls.incrementAndGet()==2) { entered.countDown();try { proceed.await(3,TimeUnit.SECONDS); } catch(InterruptedException e) { Thread.currentThread().interrupt(); } }
                    return original.add(value);
                }
            };
            field.set(f.client,gate);
            var one=pool.openPipeAsync(io.zmux.OpenRequest.bidi());var two=pool.openPipeAsync(io.zmux.OpenRequest.bidi());
            CompletableFuture<PipeIo> replacement=null;
            try {
                assertTrue(entered.await(3,TimeUnit.SECONDS));
                for(var future:java.util.List.of(one,two)) if(!future.cancel(false)) future.thenAccept(QuicPoolTest::release);
                replacement=pool.openPipeAsync(io.zmux.OpenRequest.bidi());
                assertEquals(2,calls.get(),"new factory started before the cancelled factory returned its handle");
            } finally { proceed.countDown(); }
            if(replacement!=null) release(replacement.get(8,TimeUnit.SECONDS));
        }
    }
    @Test void streamObserverSeesInitializationBeforeRegistrationFailure() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,0,Duration.ZERO)) {
            var warm=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            var connection=(io.netty.handler.codec.quic.QuicChannel)warm.carrierConn();
            var carrier=connection.attr(ConnectionCarrier.KEY).get();
            var seen=new CompletableFuture<io.netty.handler.codec.quic.QuicStreamChannel>();
            var failures=new java.util.concurrent.atomic.AtomicInteger();
            var broken=carrier.openManagedPipe(new ConnectionCarrier.StreamObserver() {
                @Override public void created(io.netty.handler.codec.quic.QuicStreamChannel stream) { seen.complete(stream);throw new IllegalStateException("initializer rejected stream"); }
                @Override public void failed(Throwable error) { failures.incrementAndGet(); }
            }).toCompletableFuture();
            assertThrows(ExecutionException.class,() -> broken.get(3,TimeUnit.SECONDS));
            var failedStream=seen.get(3,TimeUnit.SECONDS);until(() -> failedStream.closeFuture().isDone());assertEquals(1,failures.get());
            assertTrue(connection.isActive());release(warm);connection.close().sync();
            var notSeen=new java.util.concurrent.atomic.AtomicInteger();var failedEarly=new java.util.concurrent.atomic.AtomicInteger();
            assertThrows(ExecutionException.class,() -> carrier.openManagedPipe(new ConnectionCarrier.StreamObserver() {
                @Override public void created(io.netty.handler.codec.quic.QuicStreamChannel stream) { notSeen.incrementAndGet(); }
                @Override public void failed(Throwable error) { failedEarly.incrementAndGet(); }
            }).toCompletableFuture().get(3,TimeUnit.SECONDS));
            assertEquals(0,notSeen.get());assertEquals(1,failedEarly.get());
        }
    }
    @SuppressWarnings("try") // closes a resource of the try early on purpose; closing it again is a no-op
    @Test void oneNativeConnectionServesSeveralSessionsAndClosingOneDoesNotCloseTheOthers() throws Exception {
        try(var f=new Fixture();var pool=f.pool(2,0,Duration.ZERO);var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var first=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            var a=f.local.start(first, Role.CLIENT);var b=f.remote.accept(Duration.ofSeconds(5));assertNotNull(b);
            var second=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);
            assertSame(first.carrierConn(),second.carrierConn());
            var c=f.local.start(second, Role.CLIENT);var d=f.remote.accept(Duration.ofSeconds(5));assertNotNull(d);
            try {
                assertEquals(1,pool.connections().size());assertEquals(2,pool.connections().getFirst().active());
                until(() -> a.observation().pipeStats().getFirst().carrierSample().isPresent()
                        && c.observation().pipeStats().getFirst().carrierSample().isPresent());
                var sample = a.observation().pipeStats().getFirst().carrierSample().orElseThrow();
                assertEquals(sample.carrierId(), c.observation().pipeStats().getFirst().carrierSample().orElseThrow().carrierId());
                assertEquals(io.zmux.CarrierSource.NETTY_QUIC, sample.source());
                assertEquals(0, sample.generation());
                var counts = assertInstanceOf(io.zmux.QuicCounters.class, sample.counts().orElseThrow());
                assertTrue(counts.packetsSent() > 0);
                QuicEndpointTest.closed(a,b);until(() -> pool.connections().getFirst().active()==1);
                QuicTest.transfer(workers,c,d,2,128<<10);
                var third=pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS);assertSame(second.carrierConn(),third.carrierConn());release(third);
                pool.close();QuicTest.transfer(workers,d,c,2,64<<10);QuicEndpointTest.closed(c,d);until(() -> pool.connections().isEmpty());
            } finally { QuicEndpointTest.closed(a,b);QuicEndpointTest.closed(c,d); }
        }
    }

    static PipeIo get(QuicPool pool) throws Exception { return pool.openPipeAsync(io.zmux.OpenRequest.bidi()).get(5,TimeUnit.SECONDS); }
    @Test void policyCountSpreadsPipesOverThatManyConnections() throws Exception {
        var grown = new CompletableFuture<Void>();
        PoolPolicy policy = view -> {
            if (view.members().size() == 3) grown.complete(null);
            return PoolDecision.KEEP.withCount(3);
        };
        try (var f = new Fixture(); var pool = f.pool(8, policy)) {
            var pipes = new ArrayList<PipeIo>();
            try {
                pipes.add(get(pool));
                grown.get(25, TimeUnit.SECONDS);
                for (int i = 1; i < 3; i++) pipes.add(get(pool));
                assertEquals(3, pool.connections().size());
                assertTrue(pool.connections().stream().allMatch(c -> c.active() == 1));
                for (int i = 0; i < 3; i++) pipes.add(get(pool));
                assertEquals(3, pool.connections().size());
                assertTrue(pool.connections().stream().allMatch(c -> c.active() == 2));
            } finally { pipes.forEach(QuicPoolTest::release); }
        }
    }
    @Test void aLowerCountRetiresTheIdleSurplus() throws Exception {
        var count=new AtomicInteger(3);
        PoolPolicy policy = v -> PoolDecision.KEEP.withCount(count.get());
        try (var f=new Fixture();var pool=f.pool(8,policy)) {
            var pipes=new ArrayList<PipeIo>();
            for (int i=0;i<3;i++) pipes.add(get(pool));
            assertEquals(3,pool.connections().size());
            var kept=pipes.removeFirst();
            pipes.forEach(QuicPoolTest::release);
            count.set(1); // the next look (at most 100 ms away) retires the two idle connections first, not the busy one
            until(() -> pool.connections().size()==1);
            assertEquals(1,pool.connections().getFirst().active());
            assertFalse(pool.connections().getFirst().retiring());
            release(kept);
        }
    }
    @Test void aLowerCountRetiresBusyConnectionsTooAndTheyCloseAfterTheirLastPipe() throws Exception {
        var count=new AtomicInteger(2);
        PoolPolicy policy = v -> PoolDecision.KEEP.withCount(count.get());
        try (var f=new Fixture();var pool=f.pool(1,policy)) {
            var one=get(pool); var two=get(pool);
            assertEquals(2,pool.connections().size());
            count.set(1); // both carry a pipe (idle 0, one pipe each): the younger retires
            until(() -> pool.connections().stream().filter(QuicPool.PooledConnection::retiring).count()==1);
            var retired=pool.connections().stream().filter(QuicPool.PooledConnection::retiring).findFirst().orElseThrow();
            assertSame(two.carrierConn(),retired.connection(),"the least age retires first");
            assertTrue(retired.connection().isActive(),"its pipe is not cut");
            release(two);
            until(() -> pool.connections().size()==1 && !pool.connections().getFirst().retiring());
            release(one);
        }
    }
    /** A dial a pipe request waits for is on-demand: not in the view's dialing, not counted, and a shrink never cancels it. */
    @Test void anOnDemandDialIsNeitherCountedNorCancelledByAShrink() throws Exception {
        var dialing=new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
        var since=new java.util.concurrent.ConcurrentLinkedQueue<Duration>();
        PoolPolicy policy = v -> { dialing.add(v.dialing()); v.sinceLastDial().ifPresent(since::add); return PoolDecision.KEEP.withCount(1).withRecheck(Duration.ofMillis(10)); };
        try (var f=new Fixture();var blackhole=new java.net.DatagramSocket(QuicTest.any());
             var pool=QuicPool.builder(f.client,(java.net.InetSocketAddress)blackhole.getLocalSocketAddress(),"localhost").policy(policy).build()) {
            var pending=pool.openPipeAsync(io.zmux.OpenRequest.bidi()); // no connection answers: its dial stays in progress, for the request
            until(() -> pool.appliedLooks()>=5);
            assertFalse(pending.isDone(),"the request's dial was cancelled");
            assertTrue(dialing.stream().allMatch(n -> n==0),"an on-demand dial is not a growth dial: "+dialing);
            // A cancel and redial would restart the time since the last dial.
            Duration last=Duration.ZERO;
            for (Duration d : since) { assertTrue(d.compareTo(last)>=0,"the dial was restarted: "+since); last=d; }
            pending.cancel(false);
        }
    }
    /** A request that a connection with room was passed over for, to reach the count, waits for a growth dial: the view counts it. */
    @Test void aDialForADivertedRequestIsStillAGrowthDial() throws Exception {
        var growthSeen = new CountDownLatch(1);
        PoolPolicy policy = v -> {
            if (v.dialing() == 1) growthSeen.countDown();
            return PoolDecision.KEEP.withCount(2).withDialAfter(Duration.ofSeconds(1));
        };
        var clock = new AtomicLong();
        try (var f=new Fixture();var pool=f.poolWithClock(policy, clock)) {
            var one=get(pool);
            until(() -> pool.appliedLooks()>=1);
            io.zmux.ZmuxFuture<PipeIo> request;
            // A fast dial can already be complete when the pool registers its callback.
            // Keep it in flight until the policy has seen the diverted request.
            var resume = new CompletableFuture<Void>();
            f.client.nativeLoop().execute(resume::join);
            try {
                synchronized (pool) {
                    assertEquals(1,pool.connections().size());
                    clock.set(TimeUnit.SECONDS.toNanos(1));
                    request=pool.openPipeAsync(io.zmux.OpenRequest.bidi());
                }
                assertTrue(growthSeen.await(5, TimeUnit.SECONDS), "the policy must count the growth dial");
            } finally {
                resume.complete(null);
            }
            var two=request.get(5,TimeUnit.SECONDS);
            assertNotSame(one.carrierConn(), two.carrierConn());
            release(two); release(one);
        }
    }
    /** The look loop leaves and clears its flag in one step: a look asked for meanwhile goes on, never lost. */
    @Test void endingTheLookLoopAndTheFlagAreOneStep() throws Exception {
        try (var f=new Fixture();var pool=f.pool(8,v -> PoolDecision.KEEP)) {
            var looking=QuicPool.class.getDeclaredField("looking"); looking.setAccessible(true);
            var again=QuicPool.class.getDeclaredField("lookAgain"); again.setAccessible(true);
            looking.setBoolean(pool,true); again.setBoolean(pool,true);
            assertFalse(pool.endLook(),"a look was asked for meanwhile: the loop goes on");
            assertTrue(looking.getBoolean(pool));
            again.setBoolean(pool,false);
            assertTrue(pool.endLook());
            assertFalse(looking.getBoolean(pool),"leaving clears the flag in the same step");
        }
    }
    /** The policy is asked on a thread of the pool's own, never under the pool's lock, and a slow policy holds back no request. */
    @Test void thepolicyIsAskedOffTheEventLoopAndOutsideTheLock() throws Exception {
        var pool=new AtomicReference<QuicPool>();
        var locked=new java.util.concurrent.ConcurrentLinkedQueue<Boolean>(); var threads=new java.util.concurrent.ConcurrentLinkedQueue<Thread>();
        var release=new java.util.concurrent.CountDownLatch(1); var asked=new java.util.concurrent.CountDownLatch(1);
        PoolPolicy policy = v -> {
            locked.add(Thread.holdsLock(pool.get())); threads.add(Thread.currentThread());
            asked.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            return PoolDecision.KEEP;
        };
        try (var f=new Fixture();var p=f.pool(8,policy)) {
            pool.set(p);
            var pipe=get(p); // returns although the policy has not answered: no timeout, and the request does not wait for it
            try {
                assertTrue(asked.await(5,TimeUnit.SECONDS));
                assertTrue(locked.stream().noneMatch(b -> b),"asked under the pool's lock");
                assertTrue(threads.stream().noneMatch(t -> t==Thread.currentThread() || t instanceof io.netty.util.concurrent.FastThreadLocalThread),"asked on the caller's or an event loop thread");
                assertEquals(1,p.connections().size());
            } finally { release.countDown(); release(pipe); }
        }
    }
    /** The pool grows by its own dial to the policy's count, and a lower count then retires the surplus. */
    @Test void thePoolGrowsToTheCountByItsOwnDialAndShrinksBack() throws Exception {
        var count=new AtomicInteger(2);
        PoolPolicy policy = v -> PoolDecision.KEEP.withCount(count.get()).withRecheck(Duration.ofMillis(10));
        try (var f=new Fixture();var pool=f.pool(8,policy)) {
            var one=get(pool); // a connection; the policy wants two: the pool dials the second itself
            try {
                until(() -> pool.connections().size()==2);
                assertTrue(pool.appliedLooks()>=1);
                count.set(1);
                long before=pool.appliedLooks();
                until(() -> pool.appliedLooks()>=before+2);
                until(() -> pool.connections().stream().filter(c -> !c.retiring()).count()==1);
            } finally { release(one); }
        }
    }
    @Test void policyDialAfterSpacesAddedConnections() throws Exception {
        var since=new AtomicReference<Duration>();
        PoolPolicy policy = v -> { since.set(v.sinceLastDial().orElse(null)); return PoolDecision.KEEP.withCount(2).withDialAfter(Duration.ofMillis(400)); };
        var clock = new AtomicLong();
        try (var f=new Fixture();var pool=f.poolWithClock(policy, clock)) {
            var pipes=new ArrayList<PipeIo>();
            try {
                pipes.add(get(pool));
                until(() -> pool.appliedLooks() > 0);
                clock.set(TimeUnit.MILLISECONDS.toNanos(399));
                pipes.add(get(pool));
                assertEquals(1,pool.connections().size(),"second connection is not due yet");
                assertNotNull(since.get());
                clock.set(TimeUnit.MILLISECONDS.toNanos(400));
                pipes.add(get(pool));
                assertEquals(2,pool.connections().size());
            } finally { pipes.forEach(QuicPoolTest::release); }
        }
    }
    @Test void policyRetireStopsNewPipesAndClosesAfterTheLastOne() throws Exception {
        var retire=new AtomicLong(-1);
        PoolPolicy policy = v -> PoolDecision.KEEP.withRetireConnections(retire.get()<0 ? Set.of() : Set.of(retire.get()));
        try(var f=new Fixture();var pool=f.pool(8,policy);var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var first=get(pool);
            var a=f.local.start(first, Role.CLIENT);var b=f.remote.accept(Duration.ofSeconds(5));assertNotNull(b);
            try {
                var old=(io.netty.handler.codec.quic.QuicChannel)first.carrierConn();
                var spare=get(pool);assertSame(old,spare.carrierConn());
                retire.set(first.capabilities().fateGroup());
                release(spare); // the release asks the policy, which retires the connection
                until(() -> pool.connections().size()==1 && pool.connections().getFirst().retiring());
                assertTrue(old.isActive(), "a retired connection keeps the pipes it carries");
                QuicTest.transfer(workers,a,b,2,64<<10);
                // The pool dials a new connection when a pipe needs room: the retired one takes none.
                var next=get(pool);assertNotSame(old,next.carrierConn());release(next);
                QuicEndpointTest.closed(a,b);
                until(() -> !old.isActive() && pool.connections().size()==1);
            } finally { QuicEndpointTest.closed(a,b); }
        }
    }
    @Test void policyExceptionsAndNullDecisionsAreRejectedAndKeepThePoolBehaviour() throws Exception {
        var calls=new AtomicInteger(); var rejected=new java.util.concurrent.ConcurrentLinkedQueue<Throwable>();
        PoolPolicy policy = v -> { if (calls.incrementAndGet()%2==0) return null; throw new IllegalStateException("policy failure"); };
        try (var f=new Fixture();var pool=f.pool(2,policy,rejected::add)) {
            var pipes=new ArrayList<PipeIo>();
            try {
                for (int i=0;i<3;i++) pipes.add(get(pool));
                assertEquals(2,pool.connections().size());
                assertTrue(calls.get()>=3);
                until(() -> rejected.stream().anyMatch(e -> e instanceof NullPointerException) && rejected.stream().anyMatch(e -> e instanceof IllegalStateException));
            } finally { pipes.forEach(QuicPoolTest::release); }
            until(() -> pool.connections().stream().allMatch(c -> c.active()==0));
        }
    }
    private static PoolDecision rotateAfterAge(PoolView view) {
        Duration threshold = Duration.ofMillis(300);
        Set<Long> retire = new java.util.LinkedHashSet<>();
        Duration recheck = threshold;
        for (PoolMember member : view.members()) {
            Duration remaining = threshold.minus(member.age());
            if (!remaining.isPositive()) retire.add(member.fateGroup());
            else if (remaining.compareTo(recheck) < 0) recheck = remaining;
        }
        return PoolDecision.KEEP.withCount(1).withRetireConnections(retire).withRecheck(recheck);
    }

    @Test void policyAgeRuleRotatesConnectionsUnderALiveSession() throws Exception {
        var clock = new AtomicLong();
        try(var f=new Fixture();var pool=f.poolWithClock(QuicPoolTest::rotateAfterAge, clock);var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var first=get(pool);long fate=first.capabilities().fateGroup();
            var a=f.local.start(first, Role.CLIENT);var b=f.remote.accept(Duration.ofSeconds(5));assertNotNull(b);
            try {
                clock.set(TimeUnit.MILLISECONDS.toNanos(301));
                release(get(pool));
                until(() -> pool.connections().stream().anyMatch(c -> !c.retiring() && c.fateGroup()!=fate));
                assertTrue(pool.connections().stream().anyMatch(c -> c.retiring() && c.fateGroup()==fate));
                QuicTest.transfer(workers,a,b,2,64<<10);
                QuicEndpointTest.closed(a,b);
                until(() -> pool.connections().stream().noneMatch(c -> c.fateGroup()==fate));
            } finally { QuicEndpointTest.closed(a,b); }
        }
    }
    @Test void policyAgeRuleRetiresABusyConnectionByRecheckAlone() throws Exception {
        var clock = new AtomicLong();
        try(var f=new Fixture();var pool=f.poolWithClock(QuicPoolTest::rotateAfterAge, clock);var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var first=get(pool);long fate=first.capabilities().fateGroup();
            var a=f.local.start(first, Role.CLIENT);var b=f.remote.accept(Duration.ofSeconds(5));assertNotNull(b);
            try {
                // Advancing age leaves the existing recheck as the only trigger.
                clock.set(TimeUnit.MILLISECONDS.toNanos(301));
                until(() -> pool.connections().stream().anyMatch(c -> !c.retiring() && c.fateGroup()!=fate));
                assertTrue(pool.connections().stream().anyMatch(c -> c.retiring() && c.fateGroup()==fate));
                QuicTest.transfer(workers,a,b,2,64<<10);
            } finally { QuicEndpointTest.closed(a,b); }
            until(() -> pool.connections().stream().noneMatch(c -> c.fateGroup()==fate));
        }
    }
    /** The recheck's floor and cap as pure arithmetic: no clock, no count of looks in a window. */
    @Test void aRecheckIsFlooredAndCappedByTheInterval() {
        long tick=1_000_000; // nanoseconds in one tick of 1 ms
        assertEquals(10*tick,QuicPool.recheckDelay(PoolDecision.KEEP.withRecheck(Duration.ofNanos(1))),"the 10 ms floor");
        assertEquals(20*tick,QuicPool.recheckDelay(PoolDecision.KEEP.withRecheck(Duration.ofMillis(20))));
        assertEquals(100*tick,QuicPool.recheckDelay(PoolDecision.KEEP.withRecheck(Duration.ofSeconds(30))),"a long recheck adds nothing to the interval");
        assertEquals(100*tick,QuicPool.recheckDelay(PoolDecision.KEEP),"unset: the maintenance interval");
    }
    /** A policy that asks for a recheck is asked again by it, within a generous bound. */
    @Test void aShortRecheckAsksAgain() throws Exception {
        var calls=new AtomicInteger();
        PoolPolicy policy = v -> { calls.incrementAndGet(); return PoolDecision.KEEP.withRecheck(Duration.ofNanos(1)); };
        try (var f=new Fixture();var pool=f.pool(8,policy)) {
            var pipe=get(pool);
            try {
                int before=calls.get();
                until(() -> calls.get()>=before+5);
            } finally { release(pipe); }
        }
    }
    /** A recheck that fires after a newer one was scheduled leaves the newer one pending. */
    @Test void aStaleRecheckKeepsTheNewerOne() throws Exception {
        var calls=new AtomicInteger();
        PoolPolicy policy = v -> { calls.incrementAndGet(); return PoolDecision.KEEP.withRecheck(Duration.ofSeconds(30)); };
        try (var f=new Fixture();var pool=f.pool(8,policy)) {
            var pipe=get(pool);
            try {
                var looking=QuicPool.class.getDeclaredField("looking"); looking.setAccessible(true);
                var lookAgain=QuicPool.class.getDeclaredField("lookAgain"); lookAgain.setAccessible(true);
                var recheck=QuicPool.class.getDeclaredField("recheck"); recheck.setAccessible(true);
                var generation=QuicPool.class.getDeclaredField("recheckGeneration"); generation.setAccessible(true);
                var fired=QuicPool.class.getDeclaredMethod("rechecked", long.class); fired.setAccessible(true);
                // Under the pool's lock no look can start or finish, so the asking is read off its two flags.
                synchronized (pool) {
                    Object pending=recheck.get(pool); long g=(long) generation.get(pool);
                    assertNotNull(pending);
                    boolean wasLooking=(boolean) looking.get(pool), wasAgain=(boolean) lookAgain.get(pool);
                    fired.invoke(pool, g-1); // an older recheck, replaced while it fired
                    assertSame(pending, recheck.get(pool), "the newer recheck was dropped");
                    assertEquals(wasLooking, looking.get(pool), "a stale recheck asked the policy");
                    assertEquals(wasAgain, lookAgain.get(pool), "a stale recheck asked the policy");
                    fired.invoke(pool, g); // the pending one
                    assertTrue((boolean) looking.get(pool) || (boolean) lookAgain.get(pool), "the pending recheck did not ask the policy");
                }
            } finally { release(pipe); }
        }
    }
    /** A connection member is idle 0 while it carries a pipe, else since its last pipe ended (or since it was added). */
    @Test void connectionIdleFollowsItsPipes() throws Exception {
        var seen=new AtomicReference<List<PoolMember>>();
        PoolPolicy policy = v -> { seen.set(List.copyOf(v.members())); return PoolDecision.KEEP.withRecheck(Duration.ofMillis(10)); };
        var clock = new AtomicLong();
        try (var f=new Fixture();var pool=f.poolWithClock(policy, clock)) {
            var pipe=get(pool);
            clock.set(TimeUnit.MILLISECONDS.toNanos(70));
            until(() -> seen.get() != null && seen.get().size()==1 && seen.get().getFirst().pipes()==1);
            assertEquals(Duration.ZERO, seen.get().getFirst().idle());
            release(pipe);
            until(() -> seen.get().getFirst().pipes()==0);
            clock.set(TimeUnit.MILLISECONDS.toNanos(100));
            until(() -> seen.get().getFirst().idle().toMillis()==30);
            assertTrue(seen.get().getFirst().age().compareTo(seen.get().getFirst().idle())>0, "idle counts from the last pipe, not from the connection's birth");
        }
    }
}
