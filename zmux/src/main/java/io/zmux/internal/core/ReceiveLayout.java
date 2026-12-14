package io.zmux.internal.core;

/** Conservative accounting units for Java's receive representation. */
final class ReceiveLayout {
    private ReceiveLayout() {}

    // Payload, presence, arrival and compaction overhead per outstanding offset.
    static final long CREDIT_COST = 2;
    // Direction state and index links only. Fragment backing is session-wide.
    // Historical HotSpot graph for both handles is 2704 B per pair.
    // Charge 1 KiB for the direction and 1 KiB for its indexes and handoff.
    static final long STREAM_CHARGE = 2048;

    static final long VIEW_PIECE = 160;
    static final long VIEW_ROOT = 192;
    static final long LOAN_FLOOR = io.zmux.internal.buffer.ReceiveSizes.MAX_BLOCK + io.zmux.internal.buffer.ReceiveLoans.DESCRIPTOR;
    // The carrier already owns the input and output records. A session
    // needs a movable compaction destination (including incomplete slabs),
    // its core objects, and an independent loan through the last holder.
    static final long WORKING = io.zmux.internal.buffer.ReceiveSizes.MAX_BLOCK + (32 << 10) + LOAN_FLOOR;
}
