package io.zmux.internal.core;

/** One entry of an outbound lane's retention log. */
final class Retained {
    /** Lane position after the record carrying the frame. */
    final long end;
    final FrameDesc d;
    private boolean reinjected;
    boolean reinjected() { return reinjected; }

    private boolean deferred;
    void deferControl() { deferred = true; }
    boolean resumeControl() {
        if (!deferred) return false;
        deferred = false;
        return true;
    }

    void restore() { reinjected = deferred = false; }

    /** Process a loss once until the carrier recovers. */
    boolean reinject() {
        if (reinjected && !deferred) return false;
        deferred = false;
        reinjected = true;
        settleCopy();
        return true;
    }
    /** When the batch was handed to the carrier. */
    final long sent;
    final Retention.Confirmation confirmation;
    /** Earliest confirmation deadline observed for this retained range. */
    private long repairDue = Time.NEVER;
    private Pipe source, repairTarget;
    /** The range chosen for a prefix copy ends at repairEnd and is written up to repairedTo. */
    private long repairedTo, repairEnd;
    private OwnerQueue.Link<Retained> streamLink, repairAccount;

    Pipe source() { return source; }
    Pipe repairTarget() { return repairTarget; }
    long repairDue() { return repairDue; }
    long repairedTo() { return repairedTo; }
    long repairEnd() { return repairEnd; }
    /** Where the frame's record ends in the send order of its pipe. */
    long order() { return end + confirmation.orderBase(); }

    void index(Pipe pipe, OwnerQueue<Retained> stream, OwnerQueue<Retained> accounting) {
        source = pipe;
        streamLink = new OwnerQueue.Link<>(this);
        stream.add(streamLink);
        if (accounting != null) {
            repairAccount = new OwnerQueue.Link<>(this);
            accounting.add(repairAccount);
        }
    }

    void targetRepair(Pipe target) { repairTarget = target; }

    void repaired(long to, long rangeEnd) {
        repairTarget = null;
        repairedTo = to;
        repairEnd = rangeEnd;
    }

    void boundRepair(long due) { repairDue = Math.min(repairDue, due); }

    /** The frame no longer counts as an outstanding copy. */
    void settleCopy() {
        if (repairAccount != null) {
            repairAccount.remove();
            repairAccount = null;
        }
    }

    /** Releases the stream index and any in-flight copy accounting with this log entry. */
    void forget() {
        if (streamLink != null) {
            streamLink.remove();
            streamLink = null;
        }
        settleCopy();
        source = repairTarget = null;
    }

    Retained(long end, FrameDesc d, long sent, Retention.Confirmation confirmation) {
        this.end = end;
        this.d = d;
        this.sent = sent;
        this.confirmation = confirmation;
    }
}
