package io.zmux.shaping;

/** Updates the pending intents on a pipe. Times use the monotonic session clock. */
public final class Effects {
    private static final int INJECT = 1, WAKE = 2, GATE = 4, WEIGHT = 8, STOP = 16;
    private int set;
    private boolean injectNone, wakeNone;
    private long wakeAt, gateUntil, gateRate, gateBurst, weight;
    private CoverIntent intent;
    private final java.util.ArrayList<WindowReset> resets = new java.util.ArrayList<>();
    private final java.util.ArrayList<Transfer> transfers = new java.util.ArrayList<>();
    private final java.util.List<WindowReset> resetView = java.util.Collections.unmodifiableList(resets);
    private final java.util.List<Transfer> transferView = java.util.Collections.unmodifiableList(transfers);

    /**
     * A supply or a release of one account, applied when the entry that asked for it ends.
     *
     * @param kind what moves
     * @param account the account it acts on: the direction's instance, or the instance of the shaper's own attachment
     * @param bytes the bytes to release or add, or the level to raise the balance to
     * @param forMicros how long a released tranche lives, microseconds of the session clock
     */
    public record Transfer(Kind kind, AccountRef account, long bytes, long forMicros) {
        /** What a transfer does. */
        public enum Kind {
            /** Moves balance of a gated account into a tranche that expires. */
            RELEASE,
            /** Adds to a balance. */
            CREDIT,
            /** Raises a balance to a level when it is lower. */
            CREDIT_TO
        }
    }

    private Effects transfer(Transfer.Kind kind, AccountRef account, long bytes, long forMicros) {
        java.util.Objects.requireNonNull(account, "account");
        if (bytes < 0 || forMicros < 0) throw new IllegalArgumentException("negative transfer");
        if (bytes > 0) transfers.add(new Transfer(kind, account, bytes, forMicros));
        return this;
    }

    /** Moves up to bytes of a gated balance into a tranche that pays for forMicros microseconds and then expires. */
    public Effects release(AccountRef account, long bytes, long forMicros) {
        return transfer(Transfer.Kind.RELEASE, account, bytes, forMicros);
    }

    /** Adds bytes to a balance, up to its ceiling. */
    public Effects credit(AccountRef account, long bytes) { return transfer(Transfer.Kind.CREDIT, account, bytes, 0); }

    /** Raises a balance to level when it is lower, up to its ceiling. */
    public Effects creditTo(AccountRef account, long level) { return transfer(Transfer.Kind.CREDIT_TO, account, level, 0); }

    /** The releases and credits asked for, in execution order: a read-only view, valid until the effects are cleared. */
    public java.util.List<Transfer> transfers() { return transferView; }

    /** Moves one machine's observation window. */
    public record WindowReset(int owner, long window) {}

    public Effects resetWindow(int owner, long window) {
        resets.add(new WindowReset(owner, window));
        return this;
    }

    /** The window moves asked for, in order: a read-only view, valid until the effects are cleared. */
    public java.util.List<WindowReset> windowResets() { return resetView; }

    /** No effects. */
    public Effects() {}

    /** Requests opportunistic cover of the specified length. */
    public Effects inject(long requestId, long atNanos, int padBytes) {
        return inject(new CoverIntent(requestId, atNanos, CoverIntent.Placement.MERGE_OPPORTUNISTIC,
                padBytes, false, 0, 0, null));
    }

    /** Replaces the pending injection at the end of this entry. */
    public Effects inject(CoverIntent request) {
        intent = java.util.Objects.requireNonNull(request);
        set |= INJECT;
        injectNone = false;
        return this;
    }

    /** Removes the pending injection. */
    public Effects noInject() { set |= INJECT; injectNone = true; return this; }

    /** Replaces the wake-up: an {@link EventKind#TIMER} at this time. */
    public Effects wake(long atNanos) { set |= WAKE; wakeNone = false; wakeAt = atNanos; return this; }

    /** Removes the wake-up. */
    public Effects noWake() { set |= WAKE; wakeNone = true; return this; }

    /**
     * Replaces the gate on the pipe's stream data: held until this time, then a rate in bytes per second (0: no limit) and
     * a burst in bytes (0: one largest record). The time only ever moves a hold later.
     */
    public Effects gate(long pauseUntilNanos, long rate, long burst) {
        set |= GATE; gateUntil = pauseUntilNanos; gateRate = rate; gateBurst = burst; return this;
    }

    /** The pipe's weight in scheduler views; 0: none. */
    public Effects weight(long w) { set |= WEIGHT; weight = w; return this; }

    /** Shaping of the pipe ends. */
    public Effects stop() { set |= STOP; return this; }

    public boolean isEmpty() { return set == 0 && resets.isEmpty() && transfers.isEmpty(); }
    public boolean isInjectSet() { return (set & INJECT) != 0; }
    public boolean isInjectNone() { return injectNone; }
    public long injectId() { return intent.id(); }
    public long injectAtNanos() { return intent.notBeforeNanos(); }
    public int injectLength() { return intent.target() ? 0 : (int) intent.amount(); }
    public CoverIntent coverIntent() { return intent; }
    public boolean isWakeSet() { return (set & WAKE) != 0; }
    public boolean isWakeNone() { return wakeNone; }
    public long wakeAtNanos() { return wakeAt; }
    public boolean isGateSet() { return (set & GATE) != 0; }
    public long gatePauseUntilNanos() { return gateUntil; }
    public long gateRate() { return gateRate; }
    public long gateBurst() { return gateBurst; }
    public boolean isWeightSet() { return (set & WEIGHT) != 0; }
    public long weight() { return weight; }
    public boolean isStopRequested() { return (set & STOP) != 0; }

    /** Resets every item. */
    public void clear() { set = 0; intent = null; resets.clear(); transfers.clear(); }
}
