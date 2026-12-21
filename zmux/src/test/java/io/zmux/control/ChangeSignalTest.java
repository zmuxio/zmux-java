package io.zmux.control;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class ChangeSignalTest {
    @Test void aChangeSignalledBeforeTheWaitBeginsIsNotLost() {
        var signal = new ChangeSignal();
        long seen = signal.version();
        signal.signal();
        assertTrue(signal.after(seen).isDone());
    }

    @Test void aWaitAtTheCurrentVersionCompletesAtTheNextChangeOnly() {
        var signal = new ChangeSignal();
        long seen = signal.version();
        var first = signal.after(seen);
        var second = signal.after(seen);
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        signal.signal();
        assertTrue(first.isDone());
        assertTrue(second.isDone());
        assertFalse(signal.after(signal.version()).isDone());
    }

    /** A long idle wait woken only by its timer: nothing accumulates on the signal across the rounds. */
    @Test void timerWakesAtOneVersionLeaveNothingBehind() throws Exception {
        var signal = new ChangeSignal();
        long seen = signal.version();
        var stop = new CompletableFuture<Void>();
        for (int round = 0; round < 10_000; round++) {
            var timer = new CompletableFuture<Void>();
            var any = CompletableFuture.anyOf(signal.after(seen), stop, timer);
            timer.complete(null);
            any.get();
        }
        assertTrue(signal.after(seen).getNumberOfDependents() <= 2,
                () -> "dependents " + signal.after(seen).getNumberOfDependents());
        signal.signal();
        assertFalse(signal.after(signal.version()).isDone());
    }
}
