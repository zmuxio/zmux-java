package io.zmux.helper;

import io.zmux.ManualClock;
import io.zmux.ZmuxStream;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** Test access to relay scheduling and cleanup. */
public final class RelayTestAccess {
    private RelayTestAccess() {}

    static io.zmux.internal.loop.SpliceClock clock(ManualClock clock) {
        return new io.zmux.internal.loop.SpliceClock() {
            @Override public long now() { return clock.now(); }
            @Override public Runnable schedule(long at, Runnable wake) { return clock.schedule(at, wake); }
        };
    }

    public static CompletableFuture<Boolean> cleanup(ZmuxStream stream) {
        return Splice.boundedCleanup(stream);
    }

    public static SpliceOptions.Builder options(ManualClock clock) {
        return SpliceOptions.builder().clock(clock(clock));
    }

    public static Supplier<CompletionStage<Boolean>> settled(SpliceOptions.Builder builder) {
        var probe = new java.util.concurrent.atomic.AtomicReference<Supplier<CompletionStage<SpliceProbe>>>();
        builder.inspect((direction, reader) -> {
            if (direction == SpliceUnit.Direction.A_TO_B) probe.set(reader);
        });
        return () -> probe.get().get().thenApply(state -> state.delayedItems() == 0 && state.datagramCleanupSlots() == 0);
    }
}
