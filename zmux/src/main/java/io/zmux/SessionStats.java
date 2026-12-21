package io.zmux;

import io.zmux.internal.core.CoreException.DatagramDrop;

import java.time.Duration;
import java.util.List;

/**
 * A snapshot of a session, as of its loop's last round. Cumulative counts only
 * increase; gauges are current values; RTTs are null before the first sample.
 *
 * @param drainOutcome the local drain result, pending until decided
 * @param carrier the carrier kind a carrier choice chose (the latest, after a switch); null for a
 *     session not dialed in a mode
 * @param carrierCandidates the tries of the mode's candidates in order, joins included: the latest 64
 * @param bytesSent bytes of the records passed to the carriers, every frame included
 * @param bytesReceived bytes of the records received from the carriers
 * @param recordsSent records passed to the carriers
 * @param recordsReceived records received from the carriers
 * @param bytesWritten application bytes written to streams
 * @param bytesRead application bytes read from streams
 * @param datagramBytesSent payload bytes of datagrams handed to a carrier
 * @param datagramBytesReceived payload bytes of datagrams returned to the application
 * @param streamsOpenedLocal streams opened by this endpoint: counted at their first frame or when pinned
 * @param streamsOpenedRemote streams opened by the peer: counted when first seen
 * @param streamsActive gauge: streams the session holds
 * @param streamCreditWaits opens that had to wait for stream-count credit
 * @param datagramsSent session and stream datagrams handed to a carrier
 * @param datagramsReceived datagrams received and queued for the application
 * @param datagramsSentChannel of datagramsSent, those on a carrier datagram channel
 * @param datagramsReceivedChannel of datagramsReceived, those that arrived on a carrier datagram channel
 * @param datagramsDroppedSend datagrams dropped from the send queue (full, or not allowed by the peer); packet-stream
 *     capsules dropped before they were sent count in capsulesDroppedSend instead
 * @param datagramsDroppedResource receive drops for lack of physical funding
 * @param packetResourceRefusals send attempts refused for lack of physical funding
 * @param datagramsDroppedRecv received datagrams dropped: a full queue, an unknown or closed stream, the byte limit
 * @param datagramsDroppedLimit datagrams dropped by a datagram limiter, sent or received
 * @param datagramDuplicatesDropped received copies already occupying a sequence position
 * @param datagramStaleDropped received copies outside the sequence window
 * @param datagramSendDrops of datagramsDroppedSend, the count under each reason
 * @param datagramCopiesSent extra datagram copies dispatched
 * @param datagramCopyBytes payload bytes of extra datagram copies dispatched
 * @param noEffectBudget gauge: the current tokens of the no-effect budget
 * @param joinFailures gauge: consecutive failed join attempts, reset by a Proven join
 * @param heldArrivals frames received on held attachments, including in-flight application frames
 * @param qualityEntriesAboveDeliveryBound PIPE_QUALITY entries discarded at the cumulative delivery bound, plus frames the sender must not have sent
 * @param joinBatchDropped frames of a Hello's or a Reply's first batch dropped
 * @param logLinesDropped log lines not delivered because a logger queue or hand-off was full; always 0 here: the
 *     {@link LogSink} of {@link io.zmux.Hooks.Builder#logger} is called directly, never through a queue
 * @param smoothedRtt pipe 0's estimate outside multipath, the primary pipe's in a multipath session
 * @param minRtt the minimum RTT
 * @param latestRtt the latest sample
 * @param meanDeviation the RTT variation; null where the source measures none
 * @param bytesReinjected stream bytes sent again after a pipe failed or became suspect, or opportunistically
 * @param bytesOpportunistic of bytesReinjected, those sent opportunistically
 * @param penalties pipes penalized for slowing down
 * @param reinjections reinjection episodes: a pipe's data reinjected
 * @param bytesRedundant stream bytes sent as redundant copies
 * @param bytesDuplicateReceived stream bytes received that had been received already (multipath)
 * @param memory session ledger at this reading
 * @param sendBuffered gauge: written stream bytes not yet sent
 * @param recvBuffered gauge: received stream bytes not yet read
 * @param retained gauge: sent stream bytes not yet acknowledged (multipath)
 * @param pipesActive gauge: outbound pipes that are ACTIVE
 * @param pipesAdded attachments added, joined either way, the bootstrap pair included
 * @param pipeFailures attachments that failed
 * @param joinAuthFailures joins whose token did not verify ({@link SessionEvent.JoinAuthFailed})
 * @param joinReplays joins closed as replays or too late
 * @param joinPending peer joins held for want of join keys (a deferred PSK not supplied yet, an Unmanaged first pipe
 *     not declared); not join authentication failures
 * @param joinRefusals own joins the peer refused with ZMUX_PIPE_RESOURCE_LIMIT
 * @param suspensions times the session entered SUSPENDED
 * @param suspendedTime time spent suspended, the current suspension included
 * @param schedulerAnswers custom scheduler answers applied
 * @param schedulerFallbacks custom scheduler answers replaced by the affinity choice
 * @param capsulesSent packet-stream capsules committed whole to their streams
 * @param capsuleBytesSent payload bytes of capsulesSent (capsule header and context ID excluded)
 * @param capsulesDroppedSend packet-stream capsules dropped before they were committed, by cause
 */
public record SessionStats(DrainOutcome drainOutcome, CarrierKind carrier, List<CandidateResult> carrierCandidates,
                           long bytesSent, long bytesReceived, long recordsSent, long recordsReceived,
                           long bytesWritten, long bytesRead, long datagramBytesSent, long datagramBytesReceived,
                           long streamsOpenedLocal, long streamsOpenedRemote, long streamsActive, long streamCreditWaits,
                           long datagramsSent, long datagramsReceived, long datagramsSentChannel, long datagramsReceivedChannel,
                           long datagramsDroppedSend, long datagramsDroppedRecv, long datagramsDroppedResource, long packetResourceRefusals, long datagramsDroppedLimit, long datagramDuplicatesDropped, long datagramStaleDropped, DatagramDrops datagramSendDrops, long datagramCopiesSent, long datagramCopyBytes,
                           long noEffectBudget, Duration smoothedRtt, Duration minRtt, Duration latestRtt,
                           Duration meanDeviation, long bytesReinjected, long bytesOpportunistic, long penalties,
                           long reinjections, long bytesRedundant, long bytesDuplicateReceived, long sendBuffered,
                           long recvBuffered, long retained, long pipesActive, long pipesAdded, long pipeFailures,
                           long joinAuthFailures, long joinReplays, long joinPending, long joinRefusals, long suspensions,
                           Duration suspendedTime, long schedulerAnswers, long schedulerFallbacks, long joinFailures, long joinBatchDropped,
                           long logLinesDropped, long capsulesSent, long capsuleBytesSent, CapsuleDrops capsulesDroppedSend,
                           long heldArrivals, long qualityEntriesAboveDeliveryBound, SessionMemory memory) {
    /**
     * Packet-stream capsules dropped before they were committed to their stream.
     *
     * @param queueOverflow evicted, oldest first, to make room in the stream's budget
     * @param deadline expired before they could be committed
     * @param flowClosed dropped as their stream or session ended (flow_closed)
     */
    public record CapsuleDrops(long queueOverflow, long deadline, long flowClosed) {
        public static final CapsuleDrops NONE = new CapsuleDrops(0, 0, 0);

        /** All causes. */
        public long total() { return queueOverflow + deadline + flowClosed; }
    }

    /**
     * Original datagrams dropped on the send side, by reason; they sum to {@link #datagramsDroppedSend()}. A copy
     * dropped for want of budget or path counts as a copy degradation instead.
     *
     * @param noNativePath the required native representation was unavailable
     * @param queueOverflow a packet or byte budget refused or evicted it
     * @param limiter the datagram limiter refused it
     * @param codel CoDel dropped it after its queue delay stayed above the target
     * @param deadline its deadline elapsed, before or after it was queued
     * @param sequenceExhausted the send sequence space ran out
     * @param flowClosed its stream or session ended before it was sent
     * @param size no representation fits the negotiated bounds any more
     * @param carrierRejected the carrier rejected, expired or cancelled the native handoff
     */
    public record DatagramDrops(long noNativePath, long queueOverflow, long limiter, long codel, long deadline,
                                long sequenceExhausted, long flowClosed, long size, long carrierRejected) {
        public static final DatagramDrops NONE = new DatagramDrops(0, 0, 0, 0, 0, 0, 0, 0, 0);

        static DatagramDrops of(io.zmux.internal.core.SessionStats.Snapshot s) {
            return new DatagramDrops(s.datagramSendDrops(DatagramDrop.NO_NATIVE_PATH), s.datagramSendDrops(DatagramDrop.QUEUE_OVERFLOW),
                    s.datagramSendDrops(DatagramDrop.LIMITER), s.datagramSendDrops(DatagramDrop.CODEL), s.datagramSendDrops(DatagramDrop.DEADLINE),
                    s.datagramSendDrops(DatagramDrop.SEQUENCE_EXHAUSTED), s.datagramSendDrops(DatagramDrop.FLOW_CLOSED),
                    s.datagramSendDrops(DatagramDrop.SIZE), s.datagramSendDrops(DatagramDrop.CARRIER_REJECTED));
        }

        /** All reasons. */
        public long total() {
            return noNativePath + queueOverflow + limiter + codel + deadline + sequenceExhausted + flowClosed + size
                    + carrierRejected;
        }
    }

    public SessionStats {
        carrierCandidates = List.copyOf(carrierCandidates);
        java.util.Objects.requireNonNull(suspendedTime);
        java.util.Objects.requireNonNull(capsulesDroppedSend);
        java.util.Objects.requireNonNull(datagramSendDrops);
    }

    static SessionStats of(DrainOutcome outcome, io.zmux.internal.core.SessionStats.Snapshot s, CarrierKind carrier, List<CandidateResult> tries,
                           long now) {
        var g = s.gauges();
        long suspended = s.suspendedTotal() + (s.suspendedSince() >= 0 ? Math.max(0, now - s.suspendedSince()) : 0);
        return new SessionStats(outcome, carrier, tries, s.bytesSent(), s.bytesReceived(), s.recordsSent(), s.recordsReceived(),
                s.appBytesWritten(), s.appBytesRead(), s.datagramBytesSent(), s.datagramBytesReceived(),
                s.streamsOpenedLocal(), s.streamsOpenedRemote(), g.streamsActive(), s.streamCreditWaits(),
                s.datagramsSent(), s.datagramsReceived(), s.datagramsSentChannel(), s.datagramsReceivedChannel(),
                s.datagramsDroppedSend(), s.datagramsDroppedRecv(), s.datagramsDroppedResource(), s.packetResourceRefusals(), s.datagramsDroppedLimit(), s.datagramDuplicatesDropped(), s.datagramStaleDropped(), DatagramDrops.of(s), s.datagramCopiesSent(), s.datagramCopyBytes(), s.budgetTokens(),
                rtt(g.smoothedRtt()), rtt(g.minRtt()), rtt(g.latestRtt()), rtt(g.meanDeviation()),
                s.bytesReinjected(), s.bytesOpportunistic(), s.penalties(), s.reinjections(), s.bytesRedundant(),
                s.bytesDuplicateReceived(), g.sendBuffered(), g.recvBuffered(), g.retained(), g.pipesActive(),
                s.pipesAdded(), s.pipeFailures(), s.joinAuthFailures(), s.joinReplays(), s.joinPending(), s.joinRefusals(), s.suspensions(),
                Duration.ofNanos(suspended), s.schedulerAnswers(), s.schedulerFallbacks(), s.joinFailures(), s.joinBatchDropped(), 0,
                s.capsulesSent(), s.capsuleBytesSent(),
                new CapsuleDrops(s.capsulesDroppedOverflow(), s.capsulesDroppedDeadline(), s.capsulesDroppedClosed()), s.heldArrivals(),
                s.qualityEntriesAboveDeliveryBound(), g.memory());
    }

    private static Duration rtt(long nanos) {
        return nanos < 0 ? null : Duration.ofNanos(nanos);
    }
}
