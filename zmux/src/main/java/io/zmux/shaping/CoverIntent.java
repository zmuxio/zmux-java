package io.zmux.shaping;

/** One request for active padding. A target measures total wire bytes in the owner's window. */
public record CoverIntent(long id, long notBeforeNanos, Placement placement, long amount,
                          boolean target, int owner, long window, Long streamId, Charge charge) {
    /** A request that pays under the default charge of cover. */
    public CoverIntent(long id, long notBeforeNanos, Placement placement, long amount,
                       boolean target, int owner, long window, Long streamId) {
        this(id, notBeforeNanos, placement, amount, target, owner, window, streamId, null);
    }

    /** This request paying under named; null: the default charge of cover. */
    public CoverIntent withCharge(Charge named) {
        return new CoverIntent(id, notBeforeNanos, placement, amount, target, owner, window, streamId, named);
    }

    /** How the request may use the next reliable record. */
    public enum Placement { MERGE_OPPORTUNISTIC, STANDALONE, MERGE_NEXT, MERGE_STREAM_FIRST_FRAME }
}
