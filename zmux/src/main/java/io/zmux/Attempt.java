package io.zmux;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/** A carrier-opening attempt. Cancelling an observer leaves the attempt running. */
public sealed interface Attempt permits io.zmux.internal.control.OpeningState {

    /** The reason a carrier-opening attempt finished. */
    enum Disposition { CONFIRMED, DIAL_FAILED, HOOK_FAILED, CANCELLED, NO_LONGER_NEEDED, SESSION_CLOSED, DEADLINE, DIAL_AFTER,
        JOIN_REFUSED, CONFIRMATION_FAILED }

    /**
     * Why the attempt was started: the session's first carrier, an addition while every direction is covered, a
     * missing direction, a planned replacement (a drain), or a capacity change the host began.
     */
    enum Cause { BOOTSTRAP, GROWTH, RECOVERY, REPLACE, MANUAL }

    /** The outcome committed for this attempt. */
    record Result(long id, long generation, long batch, Disposition disposition, MemberId member, List<PipeId> pipes, Throwable error) {
        public Result { pipes = List.copyOf(pipes); }
    }

    /** The current protocol stages of the attachments from one opener. */
    record Attachment(PipeId pipe, boolean replied, boolean confirmed) {}

    /** An attempt's purpose, protocol phases and final result if it has finished. */
    record Snapshot(long id, long generation, long batch, String candidate, MemberId member, Directions need, long startedAt, Long finishedAt,
                           List<Attachment> attachments, Result result, Cause cause) {
        public Snapshot {
            attachments = List.copyOf(attachments);
            java.util.Objects.requireNonNull(cause);
        }

    }

    /** The attempt ID, or zero until the opener starts. */
    long id();
    /** The reason for opening the carrier. */
    Cause cause();
    /** Observes the decision for this attempt. */
    CompletableFuture<Result> completion();
    /** Observes the authenticated replies for the whole member. */
    CompletableFuture<List<PipeId>> replies();
    /** Observes the end of the opener and I/O ownership of all returned carriers. */
    CompletableFuture<Void> released();
    /** Returns the current phases and any committed result. */
    Snapshot snapshot();
    /** Requests cancellation of this attempt, including an in-progress opener. */
    void cancel();
}
