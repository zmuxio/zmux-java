package io.zmux.internal.loop;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.LongSupplier;

/**
 * The shared carrier sampler on a script's clock for the pipe-pool host contract: its background queries run when the
 * script pumps them, and every published time is a reading of the given clock.
 */
public final class SamplerProbe implements AutoCloseable {
    private final ConcurrentLinkedQueue<Runnable> work = new ConcurrentLinkedQueue<>();
    private final CarrierSampler.Registry previous;

    public SamplerProbe(LongSupplier clock) {
        previous = CarrierSampler.exchange(new CarrierSampler.Registry(clock, work::add));
    }

    /** Runs the queries the sampler started so far. */
    public int pump() {
        int count = 0;
        for (Runnable task; (task = work.poll()) != null; count++) task.run();
        return count;
    }

    @Override public void close() { CarrierSampler.exchange(previous); }
}
