package io.zmux;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.zmux.helper.Limiter;
import io.zmux.internal.loop.SerialCallbacks;
import io.zmux.testutil.Watchdog;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** A refund of a request's grant is visible only after its cleanup slot is free. */
class SpliceGrantsTest {
    private static final SpliceLimits ONE_SLOT = new SpliceLimits(256, 1 << 18, 1 << 20, 64, 4L << 20, Duration.ZERO, 1, 1);

    /** Grants {@code granted} bytes and records, at the callback's refund and at the limiter's, whether a slot is free. */
    private static final class Observed implements Limiter {
        final SerialCallbacks owner = new SerialCallbacks();
        final Semaphore woken = new Semaphore(0);
        final List<String> refunds = new CopyOnWriteArrayList<>();
        final long granted;
        final SpliceGrants grants;

        Observed(long granted) {
            this.granted = granted;
            grants = new SpliceGrants(this, ONE_SLOT, owner, woken::release, n -> refunds.add("unused " + free()));
        }

        private String free() { return grants.reliableAvailable() ? "free" : "held"; }

        @Override public CompletionStage<Long> acquire(long min, long max) { return CompletableFuture.completedFuture(granted); }
        @Override public long tryAcquire(long min, long max) { return granted; }
        @Override public void refund(long n) { refunds.add("limiter " + free()); }

        SpliceGrants.Request returned() throws Exception {
            var request = grants.request(1, 8, false);
            assertTrue(woken.tryAcquire(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS));
            return request;
        }

        void onOwner(Consumer<SpliceGrants.Request> action, SpliceGrants.Request request) throws Exception {
            var done = new CompletableFuture<Void>();
            owner.execute(() -> { action.accept(request); done.complete(null); });
            done.get(Watchdog.DURATION.toNanos(), TimeUnit.NANOSECONDS);
        }
    }

    @Test void anUnadoptedGrantIsRefundedAfterItsSlotIsFree() throws Exception {
        var limiter = new Observed(8);
        limiter.onOwner(SpliceGrants.Request::revoke, limiter.returned());
        assertEquals(List.of("unused free", "limiter free"), limiter.refunds);
    }

    @Test void anAdoptedGrantIsRefundedAfterItsSlotIsFree() throws Exception {
        var limiter = new Observed(8);
        limiter.onOwner(request -> request.adopt().close(), limiter.returned());
        assertEquals(List.of("limiter free"), limiter.refunds);
    }

    @Test void anAdoptedInvalidGrantIsRefundedAfterItsSlotIsFree() throws Exception {
        var limiter = new Observed(9); // above max: adoption refuses and refunds it
        limiter.onOwner(request -> assertNull(request.adopt()), limiter.returned());
        assertEquals(List.of("unused free", "limiter free"), limiter.refunds);
    }
}
