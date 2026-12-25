package io.zmux.internal.loop;

import io.zmux.internal.buffer.WriteWorkspace;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Session;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.spi.AttachmentRelease;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

final class IdleAdmissionTest {
    @Test void drainWaitsForTheLastRetainedViewAndRejectsNewWriters() {
        var encoder = new WriteWorkspace();
        assertTrue(encoder.tryTake());
        var release = encoder.retain(null);
        var closed = new CompletableFuture<Void>();
        var done = encoder.closeAfter(closed).toCompletableFuture();
        encoder.giveBack(null, false);
        closed.complete(null);
        assertFalse(done.isDone());
        release.run();
        release.run();
        assertTrue(done.isDone());
        assertFalse(encoder.tryTake());
        assertTrue(encoder.drain().toCompletableFuture().isDone());
    }

    @Test void physicalFailureStillWaitsForWritesAndLateSubscribersSeeTheFirstError() {
        var order = new ArrayList<String>();
        var release = new AttachmentRelease(() -> order.add("retired"));
        var physical = new CompletableFuture<Void>();
        var writes = new CompletableFuture<Void>();
        release.untilClosed(new AttachmentRelease.Resource() {
            @Override public CompletableFuture<Void> whenClosed() { return physical; }
            @Override public CompletableFuture<Void> writesReleased() {
                order.add("writes");
                return writes;
            }
        });
        release.close();
        assertTrue(order.isEmpty());
        var cause = new IllegalStateException();
        physical.completeExceptionally(cause);
        assertEquals(java.util.List.of("writes"), order);
        writes.completeExceptionally(new IllegalArgumentException());
        assertEquals(java.util.List.of("writes", "retired"), order);
        assertSame(cause, assertThrows(CompletionException.class, release.completion()::join).getCause());
        var noWork = new AttachmentRelease();
        noWork.close();
        assertTrue(noWork.completion().isDone());
    }

    @Test void aShortHeaderReturnsTheBulkFrameOnPark() {
        var pool = new BufferPool(0);
        var reader = new ChannelReader(pool, true);
        reader.room().putInt(0, 123);
        reader.lim = 4;
        reader.parkSocket();
        assertEquals(BufferPool.IDLE_SIZE, reader.capacity());
        assertEquals(123, reader.room().getInt(0));
        assertEquals(1, pool.outstanding());
        reader.consumed(4, true);
        assertEquals(0, pool.outstanding());
    }

    @Test void partialTcpRecordCompactsInTheOnlyFundedFrame() {
        var pool = new BufferPool(0);
        var reader = new ChannelReader(pool, true);
        var buffer = reader.room(true, true, 1);
        buffer.put(255, (byte) 71);
        reader.lim = 256;
        reader.consumed(0, true);
        buffer = reader.room(true, false, 1);
        assertEquals(65535 + Long.BYTES, buffer.capacity());
        assertEquals(71, buffer.get(255));
        reader.lim = buffer.capacity();
        reader.consumed(255, true);
        assertEquals(1, pool.outstanding());
        assertEquals(71, reader.room(true, false, 1).get(0));
        assertEquals(255, reader.room(true, false, 1).remaining());
        reader.consumed(reader.unreadBytes(), true);
        assertEquals(0, pool.outstanding());
    }

    @Test void nineDefaultTcpEndpointsShareTwentyFourMiB() {
        long carrier = ChannelReader.WORKING_BYTES + CarrierCapacity.OUTBOUND_WORKSPACE;
        long history = 4_040; // Retained frames, ACK samples, range pages and warm rings per output.
        assertEquals(143_694 + history, carrier);
        for (boolean listener : new boolean[] {false, true}) {
            var ledger = new MemoryBudget(24L << 20, null);
            var sessions = new ArrayList<Session>();
            var releases = new ArrayList<Runnable>();
            var builder = CoreConfig.builder().role(listener ? CoreConfig.Role.RESPONDER : CoreConfig.Role.INITIATOR);
            long minimum = builder.build().minimumReceiveAdmission();
            assertEquals(400_640, minimum);
            try (var registration = listener ? ledger.register(0) : null) {
                builder.budget(listener ? registration : ledger);
                for (int i = 0; i < 9; i++) {
                    Runnable release = ledger.acquireCarrier(new Object(), 0, carrier);
                    assertNotNull(release);
                    releases.add(release);
                    var session = new Session(builder.build(), 0);
                    sessions.add(session);
                    assertEquals(i == 8 ? 105 : 128, session.localParams().maxStreamsBidi);
                    assertEquals(i == 8 ? 14 : 16, session.localParams().maxStreamsUni);
                    assertEquals(i == 8 ? 17_565 : 1 << 20, session.localParams().initialMaxData);
                }
                assertEquals(ledger.limit(), ledger.used());
                assertNull(ledger.acquireCarrier(new Object(), 0, carrier));
            } finally {
                sessions.forEach(Session::abandon);
                releases.forEach(Runnable::run);
            }
            assertEquals(0, ledger.used());
        }
    }

    @Test void contendedTurnSkipsACancelledWaiterWithoutLosingTheNextOne() {
        var turn = new Turn() {
            @Override public void wake() { fail("no owner wait"); }
            @Override String asyncOperations() { return "test"; }
        };
        assertTrue(turn.tryEnter());
        var taken = new ArrayList<Integer>();
        turn.enqueue(() -> false);
        turn.enqueue(() -> taken.add(1));
        turn.enqueue(() -> taken.add(2));
        assertTrue(taken.isEmpty());
        turn.releaseTurn();
        assertFalse(turn.tryEnter());
        assertEquals(java.util.List.of(1), taken);
        turn.releaseTurn();
        assertEquals(java.util.List.of(1, 2), taken);
        turn.releaseTurn();
        assertTrue(turn.tryEnter());
        turn.releaseTurn();
    }
}
