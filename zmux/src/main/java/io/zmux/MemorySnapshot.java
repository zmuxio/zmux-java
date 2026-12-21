package io.zmux;

/** One budget cut. Idle allocator capacity is reclaimable and excluded from committed bytes. */
public record MemorySnapshot(long limit, boolean pressure, long sequence, long pressureCoalesced,
                             long idleCache, SessionMemory totals,
                             long waitingConsumers, long waitingObservers, long offeredBytes, long protectedBytes) {
    public long generation() { return totals.generation(); }
    public long committed() { return totals.committed(); }
    public boolean overflow() { return totals.overflow(); }
    public long netReleasable() { return totals.netReleasable(); }
    public long liveUniqueBacking() { return totals.liveUniqueBacking(); }
    public long unfulfilledCreditReserve() { return totals.unfulfilledCreditReserve(); }
    public long metadataReserve() { return totals.metadataReserve(); }
    public long unspentProgressWorkspace() { return totals.unspentProgressWorkspace(); }
    public long coreCommitted() { return totals.coreCommitted(); }
    public long carrierCommitted() { return totals.carrierCommitted(); }
    public long loaned() { return totals.loaned(); }
    public long workspaceInUse() { return totals.workspaceInUse(); }
    public long gapPinned() { return totals.gapPinned(); }
    public long reservedUncommitted() { return totals.reservedUncommitted(); }
    public long preambleUnsent() { return totals.preambleUnsent(); }
    public long preambleInFlight() { return totals.preambleInFlight(); }
    public long flightBytes() { return totals.flightBytes(); }
    public long sendBuffered() { return totals.sendBuffered(); }
    public long retained() { return totals.retained(); }
    public long recvBuffered() { return totals.recvBuffered(); }
    public long outstandingCredit() { return totals.outstandingCredit(); }
    public long datagramSendBytes() { return totals.datagramSendBytes(); }
    public long datagramReceiveBytes() { return totals.datagramReceiveBytes(); }
    public long datagramReceiveEntries() { return totals.datagramReceiveEntries(); }
    public long datagramBacking() { return totals.datagramBacking(); }
    public long datagramMetadata() { return totals.datagramMetadata(); }
    public long receiveDescriptorCapacity() { return totals.receiveDescriptorCapacity(); }
    public long foreign() { return totals.foreign(); }
    public long asyncioCommitted() { return totals.asyncioCommitted(); }
    public long asyncioQueued() { return totals.asyncioQueued(); }
    public long asyncioFlushing() { return totals.asyncioFlushing(); }
    public long carrierBacking() { return totals.carrierBacking(); }
    public long capsuleBacking() { return totals.capsuleBacking(); }
}
