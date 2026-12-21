package io.zmux.helper;

/**
 * Test instrumentation of one direction's helper-owned state: work counters and
 * root-charge probes. Read on the direction's serial context; never part of a result.
 *
 * @param completeOutputBytes target stream bytes of complete validated output, the protected prefix
 * @param delayedItems datagram groups the helper holds in its delay queue
 * @param fallbackFifoGroups datagram groups committed to capsules and not yet fully written
 * @param datagramCleanupSlots limiter cleanup slots datagram groups hold
 * @param liveHookBorrows hook scopes whose borrowed views are still live
 */
record SpliceProbe(long completeOutputBytes, int delayedItems, int fallbackFifoGroups, int datagramCleanupSlots,
                   int liveHookBorrows) {}
