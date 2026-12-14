package io.zmux.internal.spi;

import io.zmux.internal.util.Futures;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

/** A single-use share of an attachment. Only a live share can register another owner. */
public final class AttachmentRelease implements AutoCloseable {
    /** A transport with asynchronous physical close and a possible final write completion. */
    public interface Resource {
        CompletionStage<Void> whenClosed();
        CompletionStage<Void> writesReleased();
    }

    private static final class Lifetime {
        private static final AtomicIntegerFieldUpdater<Lifetime> OWNERS =
                AtomicIntegerFieldUpdater.newUpdater(Lifetime.class, "owners");
        private volatile int owners = 1;
        private Throwable failure;
        private CompletableFuture<Void> done;
        private boolean retired;
        Runnable retire;

        Lifetime(Runnable retire) { this.retire = retire; }

        synchronized void failed(Throwable cause) {
            if (!retired && failure == null) failure = cause;
        }

        synchronized CompletableFuture<Void> completion() {
            if (done == null) {
                done = new CompletableFuture<>();
                if (retired) publish(done);
            }
            return done;
        }

        private void publish(CompletableFuture<Void> target) {
            Throwable cause = failure;
            if (cause == null) target.complete(null);
            else target.completeExceptionally(cause);
        }

        void release() {
            if (OWNERS.decrementAndGet(this) != 0) return;
            try { if (retire != null) retire.run(); }
            finally {
                retire = null;
                CompletableFuture<Void> target;
                synchronized (this) {
                    retired = true;
                    target = done;
                }
                // Subscribers can synchronously enter arbitrary completion code.
                if (target != null) publish(target);
            }
        }
    }

    private final Lifetime lifetime;
    private boolean held = true;
    public AttachmentRelease() { this((Runnable) null); }
    public AttachmentRelease(Runnable retire) { lifetime = new Lifetime(retire); }
    private AttachmentRelease(Lifetime lifetime) { this.lifetime = lifetime; }

    private static final AttachmentRelease INACTIVE = new AttachmentRelease();
    static { INACTIVE.close(); }

    public static AttachmentRelease inactive() { return INACTIVE; }
    public boolean active() { return this != INACTIVE; }

    public AttachmentRelease fork() {
        synchronized (this) {
            if (this == INACTIVE) return INACTIVE;
            if (!held) throw new IllegalStateException("attachment guard already returned");
            Lifetime.OWNERS.incrementAndGet(lifetime);
            return new AttachmentRelease(lifetime);
        }
    }

    public CompletableFuture<Void> completion() { return Futures.copy(lifetime.completion()); }
    public void track(CompletionStage<?> work) { handOver(fork(), work); }
    public void track(Resource carrier) { handOver(fork(), carrier); }

    /** Gives share to work: {@link #until} owns it from here and closes it when the work ends. */
    public static void handOver(AttachmentRelease share, CompletionStage<?> work) { share.until(work); }

    /** Gives share to carrier: {@link #untilClosed} owns it from here and closes it once the carrier closed. */
    public static void handOver(AttachmentRelease share, Resource carrier) { share.untilClosed(carrier); }

    public void untilClosed(Resource carrier) {
        if (!active()) return;
        CompletionStage<Void> closed;
        try {
            closed = carrier.whenClosed();
        } catch (RuntimeException failure) {
            failed(failure);
            close();
            throw failure;
        }
        transfer(closed, carrier);
    }

    public void failed(Throwable cause) { if (active()) lifetime.failed(cause); }

    /** Transfer this share to the work. Closing the old handle cannot release it early. */
    public void until(CompletionStage<?> work) {
        if (active()) transfer(work, null);
    }

    private void transfer(CompletionStage<?> work, Resource carrier) {
        synchronized (this) {
            if (!held) throw new IllegalStateException("attachment guard already returned");
            held = false;
        }
        var moved = new AttachmentRelease(lifetime);
        try {
            work.whenComplete((v, error) -> {
                if (error != null) moved.failed(error);
                if (carrier == null) {
                    moved.close();
                    return;
                }
                // Observe write completion only once physical close has settled.
                try {
                    moved.until(carrier.writesReleased());
                } catch (RuntimeException | Error failure) {
                    moved.failed(failure);
                    moved.close();
                }
            });
        } catch (RuntimeException | Error failure) {
            failed(failure);
            moved.close();
            throw failure;
        }
    }

    @Override public void close() {
        synchronized (this) {
            if (!held) return;
            held = false;
        }
        lifetime.release();
    }
}
