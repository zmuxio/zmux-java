package io.zmux;

import io.zmux.internal.loop.SessionRuntime;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Lists;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** A carrier-opening attempt. Cancelling an observer leaves the attempt running. */
public final class Attempt {
    /** The reason a carrier-opening attempt finished. */
    public enum Disposition { CONFIRMED, DIAL_FAILED, HOOK_FAILED, CANCELLED, NO_LONGER_NEEDED, SESSION_CLOSED, DEADLINE, DIAL_AFTER,
        JOIN_REFUSED, CONFIRMATION_FAILED }

    /**
     * Why the attempt was started: the session's first carrier, an addition while every direction is covered, a
     * missing direction, a planned replacement (a drain), or a capacity change the host began.
     */
    public enum Cause { BOOTSTRAP, GROWTH, RECOVERY, REPLACE, MANUAL }

    /** The outcome committed for this attempt. */
    public record Result(long id, long generation, long batch, Disposition disposition, MemberId member, List<PipeId> pipes, Throwable error) {
        public Result { pipes = List.copyOf(pipes); }
    }

    /** The current protocol stages of the attachments from one opener. */
    public record Attachment(PipeId pipe, boolean replied, boolean confirmed) {}

    /** An attempt's purpose, protocol phases and final result if it has finished. */
    public record Snapshot(long id, long generation, long batch, String candidate, MemberId member, Directions need, long startedAt, Long finishedAt,
                           List<Attachment> attachments, Result result, Cause cause) {
        public Snapshot {
            attachments = List.copyOf(attachments);
            java.util.Objects.requireNonNull(cause);
        }

    }

    record Terminal(Result result, long at) {}

    private volatile long id;
    private final String candidate;
    private final Directions need;
    private final Cause cause;
    private final MemberId member;
    private final ClockDomain clock;
    private final long reservedAt;
    private final long generation, batch;
    private final java.util.concurrent.Executor completionExecutor;
    private final Runnable cancel;
    private final java.util.function.Consumer<Runnable> notifier;
    private volatile Long openerStartedAt;
    private final Cancellation setup = new Cancellation();
    private final CompletableFuture<Void> opening = new CompletableFuture<>();
    private final CompletableFuture<Void> decided = new CompletableFuture<>();
    private final CompletableFuture<Result> outcome = new CompletableFuture<>();
    private final CompletableFuture<List<PipeId>> replies = new CompletableFuture<>();
    private final CompletableFuture<Void> released = new CompletableFuture<>();
    private volatile int expectedReplies;
    private final java.util.concurrent.atomic.AtomicInteger verifiedReplies = new java.util.concurrent.atomic.AtomicInteger();
    private volatile Terminal terminal;
    /**
     * The ending the opener's return classified (a refusal), recorded by the worker before it hands the result to the
     * owner; null until then. Whichever path settles the attempt later keeps it: a deadline verdict that runs between
     * the return and its report does not replace it. Guarded by this.
     */
    private Terminal returned;
    private volatile List<SessionRuntime.JoinAttempt> attachments = List.of();

    Attempt(String candidate, Directions need, Cause cause, MemberId member, ClockDomain clock, long generation, long batch,
            java.util.concurrent.Executor completionExecutor, Runnable cancel, java.util.function.Consumer<Runnable> notifier) {
        this.candidate = candidate;
        this.need = need;
        this.cause = java.util.Objects.requireNonNull(cause);
        this.member = member;
        this.clock = clock;
        reservedAt = clock.now();
        this.generation = generation;
        this.batch = batch;
        this.completionExecutor = completionExecutor;
        this.cancel = cancel;
        this.notifier = notifier;
    }

    /** The attempt ID, or zero before the opener starts. */
    public long id() { return id; }

    /** Why the attempt was started. */
    public Cause cause() { return cause; }

    public CompletableFuture<Result> completion() { return Futures.copy(outcome); }

    /** Observes the authenticated Replies for the whole member. */
    public CompletableFuture<List<PipeId>> replies() { return Futures.copy(replies); }

    /** Observes the end of the opener and of I/O ownership for all returned carriers. */
    public CompletableFuture<Void> released() { return Futures.copy(released); }

    public Snapshot snapshot() {
        var end = terminal;
        var stages = attachments.stream().map(join -> new Attachment(join.assignedPipe(), replied(join), confirmed(join))).collect(Lists.toList());
        Long started = openerStartedAt;
        return new Snapshot(id, generation, batch, candidate, member, need, started == null ? reservedAt : started, end == null ? null : end.at(), stages,
                end == null ? null : end.result(), cause);
    }

    private static boolean replied(SessionRuntime.JoinAttempt join) { return join.verifiedReply().isDone() && !join.verifiedReply().isCompletedExceptionally(); }

    private static boolean confirmed(SessionRuntime.JoinAttempt join) {
        var confirmation = join.confirmation();
        return confirmation.isDone() && !confirmation.isCompletedExceptionally();
    }

    public void cancel() { cancel.run(); }

    Cancellation setup() { return setup; }

    CompletableFuture<Void> opening() { return opening; }
    CompletableFuture<Void> decided() { return decided; }

    void started() { opening.complete(null); }

    Long openerStartedAt() { return openerStartedAt; }

    boolean beginOpener(java.util.function.BooleanSupplier admission, Runnable stale,
                                     java.util.function.LongSupplier allocateId) {
        if (terminal != null || openerStartedAt != null || setup.isCancelled()) {
            stale.run();
            return false;
        }
        if (!admission.getAsBoolean()) return false;
        id = allocateId.getAsLong();
        openerStartedAt = clock.now();
        return true;
    }

    MemberId member() { return member; }

    Long finishedAt() {
        var end = terminal;
        return end == null ? null : end.at();
    }

    Result result() {
        var end = terminal;
        return end == null ? null : end.result();
    }

    void handoff(List<SessionRuntime.JoinAttempt> joins, SessionRuntime runtime) {
        List<SessionRuntime.JoinAttempt> group = List.copyOf(joins);
        attachments = group;
        CompletableFuture.allOf(group.stream().map(SessionRuntime.JoinAttempt::verifiedReply).toArray(CompletableFuture[]::new)).whenCompleteAsync((value, error) -> {
            if (error != null) replies.completeExceptionally(error);
            else replies.complete(group.stream().map(SessionRuntime.JoinAttempt::assignedPipe).collect(Lists.toList()));
        }, runtime::publishCompletion);
    }

    void releaseAfter(List<SessionRuntime.JoinAttempt> joins, CompletableFuture<Void> discarded,
                      Cancellation lifetime, SessionRuntime runtime) {
        var pending = java.util.stream.Stream.concat(joins.stream().map(join -> join.released().toCompletableFuture()),
                java.util.stream.Stream.of(discarded)).toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(pending).whenCompleteAsync((value, error) -> {
            try { lifetime.close(); }
            finally { released.complete(null); }
        }, runtime::publishCompletion);
    }

    void expectReplies(int expected) { expectedReplies = expected; }

    boolean verifiedReply() { return verifiedReplies.incrementAndGet() == expectedReplies; }

    boolean hasVerifiedReplies() { return verifiedReplies.get() == expectedReplies; }

    /** Records the opener's classified ending at its return, before the owner applies it; ignored once settled. */
    synchronized void openerReturned(Disposition disposition, Throwable error, long at) {
        if (terminal == null && returned == null) returned = new Terminal(new Result(id, generation, batch, disposition, null, List.of(), error), at);
    }

    /** Settles the attempt; its ending, or null when it had settled already. */
    synchronized Terminal finish(Disposition disposition, Throwable error, long at) {
        if (terminal != null) return null;
        if (returned != null) {
            // The opener's ending came first: a later settle (the deadline verdict, a close) keeps it.
            disposition = returned.result().disposition();
            error = returned.result().error();
            at = returned.at();
        }
        var pipes = attachments.stream().map(SessionRuntime.JoinAttempt::assignedPipe)
                .filter(pipe -> !pipe.equals(PipeId.UNASSIGNED)).collect(Lists.toList());
        var result = new Result(id, generation, batch, disposition, pipes.isEmpty() ? null : member, pipes, error);
        var end = new Terminal(result, at);
        terminal = end;
        return end;
    }

    void publishResult() {
        var result = terminal.result();
        var disposition = result.disposition();
        var error = result.error();
        if (disposition != Disposition.CONFIRMED) {
            // Cancelled here, so the opener sees it at once; its callbacks run off the owner.
            notifier.accept(setup.cancelNow());
        }
        decided.complete(null);
        completionExecutor.execute(() -> {
            if (disposition == Disposition.CONFIRMED) replies.complete(result.pipes());
            else if (!hasVerifiedReplies()) replies.completeExceptionally(error == null
                    ? new java.util.concurrent.CancellationException() : error);
            outcome.complete(result);
        });
    }
}
