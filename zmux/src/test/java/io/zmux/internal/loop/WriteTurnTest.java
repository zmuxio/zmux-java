package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

final class WriteTurnTest {
    @Test void queuedWritersPassInOrderAcrossCancellationAndNewArrivals() {
        Turn turn = new Turn() {
            @Override String asyncOperations() { return "writes"; }
            @Override public void wake() {}
        };
        var sequence = new ArrayList<Integer>();
        assertTrue(turn.tryEnter());
        turn.enqueue(() -> sequence.add(1));
        Turn.Waiting cancelled = () -> sequence.add(2);
        turn.enqueue(cancelled);
        turn.enqueue(() -> sequence.add(3));
        turn.remove(cancelled);
        turn.releaseTurn();
        assertEquals(List.of(1), sequence);
        assertFalse(turn.tryEnter());
        turn.enqueue(() -> sequence.add(4));
        turn.releaseTurn();
        assertEquals(List.of(1, 3), sequence);
        turn.releaseTurn();
        assertEquals(List.of(1, 3, 4), sequence);
        turn.releaseTurn();
        assertTrue(turn.turnAvailable());
    }
}
