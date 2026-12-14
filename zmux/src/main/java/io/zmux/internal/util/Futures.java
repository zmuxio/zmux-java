package io.zmux.internal.util;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The {@link CompletableFuture} methods of JDK 9 and 12 that Android has only from API 31 and 34, with the JDK's
 * results: a copy completes as its source does, exceptionally with a {@link java.util.concurrent.CompletionException}
 * around the source's failure.
 */
public final class Futures {
    private Futures() {}

    /** {@code CompletableFuture.copy()}: a new future that completing does not affect the source. */
    public static <T> CompletableFuture<T> copy(CompletableFuture<T> source) {
        return source.thenApply(Function.identity());
    }

    /** {@code minimalCompletionStage()}: a stage of source, a new one per call, through which source cannot be completed. */
    public static <T> CompletionStage<T> minimal(CompletableFuture<T> source) {
        return source.thenApply(Function.identity());
    }

    /** {@code CompletableFuture.failedFuture}. */
    public static <T> CompletableFuture<T> failed(Throwable error) {
        CompletableFuture<T> f = new CompletableFuture<>();
        f.completeExceptionally(error);
        return f;
    }

    /** {@code completeOnTimeout}: completes f with value unless it completes within the delay; returns f. */
    public static <T> CompletableFuture<T> completeOnTimeout(CompletableFuture<T> f, T value, long delay, TimeUnit unit) {
        if (f.isDone()) return f;
        java.util.TimerTask timer = new java.util.TimerTask() {
            @Override public void run() { f.complete(value); }
        };
        Delayer.TIMER.schedule(timer, Math.max(0, unit.toMillis(delay)));
        f.whenComplete((v, e) -> {
            if (timer.cancel()) Delayer.TIMER.purge();
        });
        return f;
    }

    /** {@code CompletionStage.exceptionallyCompose}. */
    public static <T> CompletableFuture<T> exceptionallyCompose(CompletionStage<T> stage, Function<Throwable, ? extends CompletionStage<T>> fn) {
        return stage.handle((v, e) -> e == null ? CompletableFuture.completedFuture(v) : fn.apply(e))
                .thenCompose(Function.identity()).toCompletableFuture();
    }

    /** The timer thread of {@link #completeOnTimeout}, a daemon; it only completes futures, whose dependents run elsewhere when async. */
    private static final class Delayer {
        static final java.util.Timer TIMER = new java.util.Timer("zmux-delayer", true);
    }
}
