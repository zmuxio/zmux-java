package io.zmux.internal.loop;

import io.zmux.EventLoops;
import io.zmux.adapter.Handled;
import io.zmux.internal.spi.AdapterPorts;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/** Lifecycle probes for sibling adapter tests using private event loops. */
public final class AdapterTestSupport {
    private AdapterTestSupport() {}

    public static CompletableFuture<Void> advanceTimers(Handled handled, Duration elapsed) {
        return advance(setup(handled).ownerLoop(), elapsed);
    }

    /** Runs a timer turn in a fixture with one owner loop. */
    public static CompletableFuture<Void> advanceTimers(EventLoops loops, Duration elapsed) {
        return advance(io.zmux.TestOwner.next(loops), elapsed);
    }

    public static boolean holdsAdmissionSlot(Handled handled) {
        return setup(handled).holdsAdmissionSlot();
    }

    private static CompletableFuture<Void> advance(SessionHost owner, Duration elapsed) {
        var result = new CompletableFuture<Void>();
        owner.execute(() -> {
            owner.runTimers(io.zmux.internal.core.Time.add(owner.timerNow(), elapsed.toNanos()));
            result.complete(null);
        });
        return result;
    }

    private static CarrierSetup setup(Handled handled) {
        return (CarrierSetup) AdapterPorts.setup(handled);
    }
}
