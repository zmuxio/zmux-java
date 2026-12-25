package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.CoreConfig;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(40)
class ListenerLimitsTest {
    @Test void splitBootstrapRequiresTwoSourceSlots() {
        assertThrows(IllegalArgumentException.class, () -> ListenerLimits.builder().maxPendingPerSource(1));
        assertEquals(2, ListenerLimits.builder().maxPendingPerSource(2).build().maxPendingPerSource());
    }

    @Test void setLimitsUpdatesTheGrowthPolicyOfAnExistingAccount() {
        assertEquals(0, ListenerLimits.defaults().sessionReceiveGrowthLimit());
        var initial = ListenerLimits.builder().sessionReceiveGrowthLimit(16).build();
        try (var loops = EventLoops.create(1);
             var listener = Zmux.listener(ListenerConfig.builder()
                     .session(ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build()).limits(initial).build())) {
            assertEquals(16, listener.limits().sessionReceiveGrowthLimit());
            var budget = listener.hub.prepare(CoreConfig.defaults()).budget();
            var account = budget.reserveReceive(new io.zmux.internal.memory.SharedMemory.Admission(32, 32, 2, 0, 0, 0, 0, 1, 1, 1, io.zmux.internal.memory.SharedMemory.SendSpace.NONE), false);
            assertNotNull(account);
            try {
                assertEquals(39, account.growWindow(account.windowAllowance()));
                var raised = listener.limits().toBuilder().sessionReceiveGrowthLimit(32).build();
                listener.setLimits(raised);
                assertEquals(raised, listener.limits());
                assertEquals(47, account.growWindow(account.windowAllowance()));
                var lowered = raised.toBuilder().sessionReceiveGrowthLimit(4).build();
                listener.setLimits(lowered);
                assertEquals(47, account.growWindow(account.windowAllowance()));
                assertEquals(32, account.renew(32, 32, Long.MAX_VALUE, 0));
                assertEquals(33, account.growWindow(account.windowAllowance()));
                assertEquals(34, account.renew(33, 34, 1, 1));
            } finally {
                account.close();
            }
        }
    }

    @Test void setLimitsRoundTripsAndALoweredMaxSuspendedClosesSuspendedSessions() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> ListenerLimits.builder().maxPendingPerSource(0));
        assertThrows(IllegalArgumentException.class, () -> ListenerLimits.builder().firstRecordTimeout(Duration.ZERO));
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ListenerResourcesTest.config(loops);
            var lc = ListenerConfig.builder().session(cfg).limits(ListenerLimits.builder().noMaxPending().build()).build();
            try (var listener = Zmux.listener(lc).serve(NetworkTest.any())) {
                assertEquals(lc.limits().toBuilder().sourcePrefixV4(32).sourcePrefixV6(64).build(), listener.limits(), "unset prefixes read back as their defaults");
                assertTrue(listener.limits().maxPending().isEmpty());
                var changed = listener.limits().toBuilder().maxPending(5).firstRecordTimeout(Duration.ofSeconds(1)).build();
                listener.setLimits(changed);
                assertEquals(changed, listener.limits());
                assertEquals(Duration.ofSeconds(1), listener.adapter().firstRecordTimeout());

                var accepted = ex.submit((Callable<ZmuxSession>) listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = accepted.get();
                c.pipes().getFirst().abort();
                SessionTestSupport.awaitEvent(SessionEvent.SessionSuspended.class, s::nextEvent);
                assertFalse(s.isClosed());
                listener.setLimits(changed.toBuilder().maxSuspended(0).build());
                assertInstanceOf(SessionError.ResumeTimeout.class, s.awaitClosed());
                c.close(); c.awaitClosed();
            }
            Leaks.none(loops);
        }
    }

    @Test void loweringMemoryBelowCommitmentsKeepsTheSessionAndTheListenerLimits() throws Exception {
        var events = new LinkedBlockingQueue<long[]>();
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var cfg = ListenerResourcesTest.config(loops);
            var lc = ListenerConfig.builder().session(cfg).memoryBudget(MemoryBudget.unlimited().onPressure(event -> events.add(new long[] {event.used(), event.limit()}))).build();
            try (var listener = Zmux.listener(lc).serve(NetworkTest.any())) {
                var original = listener.limits();
                assertEquals(Long.MAX_VALUE, lc.memoryBudget().limit());
                var accepted = ex.submit((Callable<ZmuxSession>) listener::accept);
                var c = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, cfg); var s = accepted.get();
                var valid = original.toBuilder().maxPending(5).maxSuspended(0)
                        .firstRecordTimeout(Duration.ofSeconds(1)).build();
                assertTrue(events.isEmpty());
                long committed = lc.memoryBudget().used();
                var w = c.openBi(Preamble.EMPTY); w.write(new byte[] {42});
                var held = s.acceptBi();
                lc.memoryBudget().setLimit(0);
                assertTrue(lc.memoryBudget().used() >= committed);
                long[] entered = events.poll(5, TimeUnit.SECONDS);
                assertNotNull(entered);
                assertTrue(entered[0] > entered[1]);
                assertEquals(original, listener.limits());
                assertEquals(original.firstRecordTimeout(), listener.adapter().firstRecordTimeout());
                byte[] value = new byte[1];
                assertEquals(1, held.read(value, 0, 1));
                assertEquals(42, value[0]);
                lc.memoryBudget().setLimit(1L << 30);
                listener.setLimits(valid);
                assertEquals(valid, listener.limits());
                held.close(); w.close();
                c.close(); c.awaitClosed();
            }
            Leaks.none(loops);
        }
    }
}
