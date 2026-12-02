package io.zmux.shaping;

/** One request for active padding. A target measures total wire bytes in the owner's window. */
public record CoverIntent(long id, long notBeforeNanos, Placement placement, long amount,
                          boolean target, int owner, long window, Long streamId) {
    /** How the request may use the next reliable record. */
    public enum Placement { MERGE_OPPORTUNISTIC, STANDALONE, MERGE_NEXT, MERGE_STREAM_FIRST_FRAME }
}
