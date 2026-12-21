package io.zmux;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * The preparation and atomic drain of a session capacity change.
 *
 * <p>Take a capacity snapshot and create a {@link ChangeRequest} with its policy revision
 * and observation. Start each requested addition before committing the change.
 * A replacement must confirm and satisfy stability before planned drains can proceed;
 * the remaining attachments must preserve direction coverage. Observe an attempt on its
 * completion future and cancel the attempt itself to stop setup. Cancel the change to
 * discard its uncommitted work. Confirmed, committed attachments remain session-owned.
 */
public sealed interface CapacityChange extends AutoCloseable permits io.zmux.internal.control.TransactionState {

    /** The status of committing the batch. */
    enum Status { COMMITTED, WAITING_CONFIRMATION, WAITING_STABILITY, WAITING_EPOCH, BLOCKED_COVERAGE, BLOCKED_CLEANUP, QUEUE_FULL,
        ATTEMPT_FAILED, STALE_POLICY, STALE_TARGET, STALE_DECISION, EXPIRED, CANCELLED, SESSION_CLOSED }

    /** The observation and member IDs from the same owner turn as the commit. */
    record Result(Status status, CapacitySnapshot capacity, Set<MemberId> draining) {
        public Result { draining = Set.copyOf(draining); }
    }

    /** Starts the specified member with the supplied carrier opener. */
    Attempt startMember(int index, CarrierOpener opener) throws IOException;
    /** Checks readiness and commits the entire batch when ready. */
    Result commit() throws IOException;
    /** Observes the final decision without acquiring cancellation ownership. */
    CompletableFuture<Void> done();
    /** Cancels a pending change and releases its reservations. */
    void cancel();
    /** Cancels a change that is still pending. */
    @Override void close();
}
