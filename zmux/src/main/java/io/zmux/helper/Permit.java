package io.zmux.helper;

import io.zmux.CallbackFailedException;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import io.zmux.ZmuxFuture;
import io.zmux.internal.spi.Spi;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Num;

/**
 * Bytes taken from a {@link Limiter}: what is not {@linkplain #consume consumed} goes back when it is closed.
 * Not thread-safe: one owner uses and closes it; closing twice gives back nothing more.
 *
 * <p>The static calls apply the limiter contract for zmux and for applications alike: arguments are clamped as
 * {@link Limiter} says before the limiter sees them ({@code max <= 0} does not call it), a failing {@code acquire}
 * fails the stage, a failing {@code tryAcquire} counts as nothing taken, and a failing {@code refund} is ignored.
 */
public final class Permit implements AutoCloseable {
    private final Limiter limiter;
    private long left;

    private Permit(Limiter limiter, long left) { this.limiter = limiter; this.left = left; }

    /**
     * Waits for a grant of min through max bytes ({@link Limiter#acquire}); with {@code max <= 0} an empty permit at
     * once, without calling the limiter. Cancel-safe: cancelling the returned future cancels the limiter's wait, and
     * a grant that arrives after the cancellation goes back, so there is nothing else to abandon. The future fails
     * with {@link CallbackFailedException} when the limiter throws, fails its stage or grants outside {@code 1..max}
     * (a positive invalid grant is refunded). A permit the future already holds is the caller's to close.
     */
    public static ZmuxFuture<Permit> acquire(Limiter limiter, long min, long max) {
        return acquire(limiter, min, max, false);
    }

    /**
     * Requires the entire size of an atomic unit. A positive short grant is refunded and the
     * request fails, allowing permanent burst limits to terminate the operation.
     */
    public static ZmuxFuture<Permit> acquireExact(Limiter limiter, long size) {
        return acquire(limiter, size, size, true);
    }

    private static ZmuxFuture<Permit> acquire(Limiter limiter, long min, long max, boolean exact) {
        Objects.requireNonNull(limiter);
        if (max <= 0) return Spi.future(CompletableFuture.completedFuture(new Permit(limiter, 0)), null);
        long lo = Num.clamp(min, 1, max);
        CompletableFuture<Long> wait;
        try {
            wait = Objects.requireNonNull(limiter.acquire(lo, max), "limiter returned null").toCompletableFuture();
        } catch (RuntimeException | AssertionError e) {
            return Spi.future(Futures.failed(new CallbackFailedException("limiter failed", e)), null);
        }
        CompletableFuture<Permit> out = new CompletableFuture<>();
        wait.whenComplete((got, error) -> {
            if (error != null) {
                Throwable cause = Spi.completionCause(error);
                out.completeExceptionally(cause instanceof CancellationException ? cause : new CallbackFailedException("limiter failed", cause));
                return;
            }
            if (got == null || got < 1 || got > max || (exact && got != max)) {
                if (got != null && got > 0) refund(limiter, got);
                out.completeExceptionally(new CallbackFailedException("invalid limiter grant " + got + " for max " + max));
                return;
            }
            Permit p = new Permit(limiter, got);
            if (!out.complete(p)) p.close(); // cancelled meanwhile: the grant goes back
        });
        out.whenComplete((p, error) -> { if (error instanceof CancellationException) wait.cancel(true); });
        // A grant published after the future was cancelled or completed from outside is closed: it goes back.
        return Spi.future(out, () -> out.cancel(true));
    }

    /**
     * A grant of min through max bytes available now ({@link Limiter#tryAcquire}); empty when the limiter grants 0,
     * when {@code max <= 0} (the limiter is not called), and when it throws or grants outside {@code 0..max}, which
     * counts as nothing taken (a positive invalid grant is refunded).
     */
    public static Permit tryAcquire(Limiter limiter, long min, long max) {
        Objects.requireNonNull(limiter);
        if (max <= 0) return new Permit(limiter, 0);
        long got;
        try { got = limiter.tryAcquire(Num.clamp(min, 1, max), max); }
        catch (RuntimeException | AssertionError e) { return new Permit(limiter, 0); }
        if (got > max) { refund(limiter, got); got = 0; }
        return new Permit(limiter, Math.max(got, 0));
    }

    /** Attempts a full atomic reservation. A short grant is refunded and returned empty. */
    public static Permit tryAcquireExact(Limiter limiter, long size) {
        Permit permit = tryAcquire(limiter, size, size);
        if (permit.size() != size) permit.close();
        return permit;
    }

    /**
     * Polices one atomic unit (a datagram) of n bytes with {@code tryAcquire(n, n)}: true when granted, the grant
     * then staying taken (the whole unit may be sent even when fewer bytes were granted); false with nothing taken
     * otherwise, a failing limiter included. An empty unit passes without a call.
     */
    public static boolean police(Limiter limiter, long n) {
        if (n <= 0) return true;
        return keep(tryAcquire(limiter, n, n));
    }

    /** Keeps a granted unit taken for good; an empty permit holds nothing. Whether the unit was granted. */
    private static boolean keep(Permit unit) {
        if (unit.isEmpty()) return false;
        unit.left = 0;
        return true;
    }

    /** Gives n bytes back ({@link Limiter#refund}), ignoring a failure of the limiter; nothing for n {@code <= 0} or no limiter. */
    public static void refund(Limiter limiter, long n) {
        if (limiter == null || n <= 0) return;
        try { limiter.refund(n); }
        catch (RuntimeException | AssertionError ignored) { /* a failing refund is ignored */ }
    }

    /** Takes ownership of an already granted positive reservation. */
    public static Permit fromGrant(Limiter limiter, long bytes) {
        if (bytes <= 0) throw new IllegalArgumentException("empty grant");
        return new Permit(Objects.requireNonNull(limiter), bytes);
    }

    /** Moves a portion of this reservation to an independently settled receipt. */
    public Permit split(long bytes) {
        if (bytes < 0 || bytes > left) throw new IllegalArgumentException("permit split outside grant");
        left -= bytes;
        return new Permit(limiter, bytes);
    }

    /** The bytes it holds unused. */
    public long size() { return left; }

    /** Whether it holds nothing. */
    public boolean isEmpty() { return left == 0; }

    /** Uses n of its bytes (at most what it holds): they stay taken. */
    public void consume(long n) {
        if (n < 0) throw new IllegalArgumentException("negative");
        left -= Math.min(n, left);
    }

    /** Gives back what it holds unused. */
    @Override public void close() {
        long n = left; left = 0;
        refund(limiter, n);
    }

    @Override public String toString() { return "Permit[left=" + left + "]"; }
}
