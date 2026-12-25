package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class MemoryBudgetTest {
    @Test void coalescesToFinalCutAndUnregistersIndependently() throws Exception {
        var budget = MemoryBudget.create(4096);
        var entered = new java.util.concurrent.CompletableFuture<PressureEvent>();
        var unblock = new java.util.concurrent.CompletableFuture<Void>();
        var last = new java.util.concurrent.CompletableFuture<PressureEvent>();
        budget.onPressure(event -> {
            if (event.sequence() == 1) {
                budget.setLimit(event.limit());
                entered.complete(event);
                unblock.join();
            } else last.complete(event);
        });
        assertEquals(0, budget.used());
        var independent = new java.util.concurrent.CompletableFuture<PressureEvent>();
        var registration = budget.subscribePressure(independent::complete);
        try (registration) {
            long subscription = budget.used();
            assertTrue(subscription > 0);
            long payload = budget.limit() - subscription;
            assertTrue(budget.ledger.tryCharge(payload));
            assertEquals(new PressureEvent(1, true, 4096, 4096), entered.join());
            assertEquals(entered.join(), independent.join());
            budget.ledger.release(payload);
            assertTrue(budget.ledger.tryCharge(payload));
            budget.ledger.release(payload);
            unblock.complete(null);
            assertEquals(new PressureEvent(4, false, subscription, 4096), last.join());
            assertTrue(budget.snapshot().pressureCoalesced() >= 2);
        }
    }

    @Test void registrationStorageReturnsAndFailureLeavesTheHookInPlace() throws Exception {
        for (long limit : new long[] {0, 1, 4096}) {
            var budget = MemoryBudget.create(limit);
            if (limit != 0) assertTrue(budget.ledger.tryCharge(limit));
            budget.onPressure(event -> fail());
            var exit = new java.util.concurrent.CompletableFuture<PressureEvent>();
            budget.onPressure(exit::complete);
            assertEquals(limit, budget.used());
            assertThrows(IllegalStateException.class, () -> budget.subscribePressure(event -> {}));
            budget.setLimit(4096 + limit);
            assertFalse(exit.join().pressure());
            budget.onPressure(null);
            assertEquals(limit, budget.used());
            var registration = budget.subscribePressure(event -> {});
            try (registration) {
                assertTrue(budget.used() > limit);
            }
            assertEquals(limit, budget.used());
        }
    }

    @Test void replacementSharesTheRunningSlotAndCancelsPendingDelivery() {
        var budget = MemoryBudget.create(1);
        var entered = new java.util.concurrent.CompletableFuture<Void>();
        var unblock = new java.util.concurrent.CompletableFuture<Void>();
        var done = new java.util.concurrent.CompletableFuture<PressureEvent>();
        var count = new java.util.concurrent.atomic.AtomicInteger();
        budget.onPressure(event -> {
            count.incrementAndGet();
            entered.complete(null);
            unblock.join();
        });
        assertTrue(budget.ledger.tryCharge(1));
        entered.join();
        budget.ledger.release(1);
        budget.onPressure(done::complete);
        assertTrue(budget.ledger.tryCharge(1));
        assertFalse(done.isDone());
        budget.ledger.release(1);
        unblock.complete(null);
        assertEquals(new PressureEvent(4, false, 0, 1), done.join());
        assertEquals(1, count.get());
    }

    @Test void unlimitedOverflowCannotMakeFiniteRoom() {
        var budget = MemoryBudget.unlimited();
        assertTrue(budget.ledger.tryCharge(Long.MAX_VALUE));
        assertTrue(budget.ledger.tryCharge(2));
        assertEquals(Long.MAX_VALUE, budget.used());
        assertTrue(budget.snapshot().overflow());
        budget.setLimit(Long.MAX_VALUE - 1);
        assertFalse(budget.ledger.tryCharge(1), "a total beyond the counter leaves nothing free");
        budget.setLimit(2);
        assertTrue(budget.pressure());
        assertEquals(1, budget.snapshot().sequence());
        budget.ledger.release(Long.MAX_VALUE);
        assertFalse(budget.snapshot().overflow());
        assertTrue(budget.pressure());
    }

    @Test void defaultStandaloneSessionsShareOnlyTheDescriptor() {
        var options = ZmuxConfig.builder().build();
        var role = io.zmux.internal.core.CoreConfig.Role.INITIATOR;
        var a = options.toCore(role, role);
        var b = options.toCore(role, role);
        assertSame(a.settings(), b.settings());
        assertNotSame(a.local(), b.local());
        assertNotSame(a.live(), b.live());
        assertNotSame(a.budget(), b.budget());
        var session = new io.zmux.internal.core.Session(a, 0);
        try {
            assertEquals(128, session.localParams().maxStreamsBidi);
            assertEquals(16, session.localParams().maxStreamsUni);
            assertEquals(2_885_888, a.budget().used());
            assertEquals(0, b.budget().used());
        } finally { session.abandon(); }
        assertEquals(0, a.budget().used());
    }

    @Test void transitionsCarryTheOriginalSnapshotAndChangesAreAtomic() throws Exception {
        var snapshots = new LinkedBlockingQueue<Long>();
        var budget = MemoryBudget.unlimited().onPressure(event -> snapshots.add(event.used()));
        budget.setLimit(24L << 20);
        long hook = budget.used();
        assertTrue(budget.ledger.tryCharge((24L << 20) - hook));
        assertTrue(budget.pressure());
        assertFalse(budget.ledger.tryCharge(1));
        budget.setLimit(budget.used() - 1);
        assertEquals((24L << 20) - 1, budget.limit());
        assertEquals(24L << 20, budget.used());
        budget.setLimit(24L << 20);
        assertEquals(24L << 20, snapshots.poll(5, TimeUnit.SECONDS));
        budget.ledger.release(6L << 20);
        assertTrue(budget.pressure());
        budget.ledger.release(1);
        assertFalse(budget.pressure());
        assertEquals((18L << 20) - 1, snapshots.poll(5, TimeUnit.SECONDS));
        budget.ledger.release(budget.used() - hook);
        try (var small = budget.ledger.register(0)) {
            budget.setLimit(2 << 20);
            try (var large = budget.ledger.register(0)) {
                assertFalse(large.pressure());
            }
            assertFalse(small.pressure());
        }
    }

    @Test void releasedLanesReturnAllRoomWithoutAnotherWriter() throws Exception {
        try (var loops = EventLoops.create(2)) {
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().clockDomain(new ManualClock().domain()).eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(cfg)).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg);
                 var server = listener.accept(Duration.ofSeconds(5))) {
                for (int i = 0; i < 10000; i++) {
                    if (i % 2 == 0) client.openBi(Preamble.EMPTY).close();
                    else client.openUni(Preamble.EMPTY).close();
                }
                assertEquals(0, client.stats().memory().reservedUncommitted());
                assertEquals(0, client.stats().sendBuffered());
                try (var st = client.openBi(Preamble.EMPTY)) {
                    st.write(new byte[] {1});
                    var accepted = server.acceptBi();
                    accepted.reject();
                    accepted.close();
                    assertEquals(0, server.stats().memory().reservedUncommitted());
                    assertEquals(0, server.stats().sendBuffered());
                }
            }
        }
    }

    private static void read(ZmuxStream stream, byte[] expected) throws Exception {
        ByteBuffer bytes = ByteBuffer.allocate(expected.length);
        while (bytes.hasRemaining()) assertTrue(stream.read(bytes) > 0);
        assertArrayEquals(expected, bytes.array());
    }

    @Test void twoPipesRoundTripAndResumeWithinOneGatewayBudget() throws Exception {
        var budget = MemoryBudget.create(24L << 20);
        try (var loops = EventLoops.create(2)) {
            var clock = new ManualClock();
            var cfg = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).clockDomain(clock.domain()).build())
                    .multipath(MultipathConfig.builder().steadyAttachments(2)
                            .pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).resumeTimeout(Duration.ofSeconds(10)).build())
                    .scheduling(Scheduling.builder().noProbation().build())
                    .windows(Windows.builder().initialStreamReceiveWindow(32 << 10).maxStreamReceiveWindow(4 << 20)
                            .initialConnectionReceiveWindow(256 << 10).maxConnectionReceiveWindow(8 << 20).sendBuffer(1 << 20).build())
                    .maxIncomingStreams(4).maxIncomingUniStreams(0).datagram(DatagramConfig.builder().receiveBytes(256 << 10).sendBytes(256 << 10).build());
            var options = ListenerConfig.builder().session(cfg.build()).memoryBudget(budget)
                    .limits(ListenerLimits.builder().sessionReceiveGrowthLimit(1 << 20).build()).build();
            try (var listener = Zmux.listener(options).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg.memoryBudget(budget).build());
                 var server = listener.accept(Duration.ofSeconds(5))) {
                var pipe = PipeOptions.builder().noProbation().build();
                client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), pipe);
                byte[] payload = new byte[4096];
                try (var a = client.openBi(Preamble.EMPTY)) {
                    a.write(payload);
                    try (var b = server.acceptBi()) {
                        read(b, payload);
                        for (int i = 0; i < 128; i++) {
                            payload[0] = (byte) i;
                            a.write(payload);
                            b.write(payload);
                            read(a, payload);
                            read(b, payload);
                            clock.advance(Duration.ofMillis(10));
                            assertTrue(budget.used() <= budget.limit());
                        }
                        assertEquals(2, client.stats().pipesActive());
                        client.pipes().forEach(p -> p.abort());
                        ResumeTest.event(client, SessionEvent.SessionSuspended.class);
                        ResumeTest.event(server, SessionEvent.SessionSuspended.class);
                        client.addPipe(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), pipe);
                        ResumeTest.event(client, SessionEvent.SessionResumed.class);
                        ResumeTest.event(server, SessionEvent.SessionResumed.class);
                        a.write(payload);
                        read(b, payload);
                        assertFalse(budget.ledger.tryCharge(budget.limit()));
                    }
                }
            }
        }
        assertEquals(0, budget.used());
    }
}
