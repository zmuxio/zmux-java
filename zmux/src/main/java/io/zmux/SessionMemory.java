package io.zmux;

/** Detached attribution of physical commitments and logical gauges, in bytes unless named otherwise. */
public record SessionMemory(
        long generation, long committed, boolean overflow, long netReleasable,
        long liveUniqueBacking, long unfulfilledCreditReserve, long metadataReserve, long unspentProgressWorkspace,
        long coreCommitted, long carrierCommitted, long loaned, long workspaceInUse, long gapPinned,
        long reservedUncommitted, long preambleUnsent, long preambleInFlight, long flightBytes,
        long sendBuffered, long retained, long recvBuffered, long outstandingCredit,
        long datagramSendBytes, long datagramReceiveBytes, long datagramReceiveEntries,
        long datagramBacking, long datagramMetadata, long receiveDescriptorCapacity, long capsuleBacking, long carrierBacking, long foreign) {
    /** Java has no asyncio convenience layer. */
    public long asyncioCommitted() { return 0; }
    public long asyncioQueued() { return 0; }
    public long asyncioFlushing() { return 0; }
}
