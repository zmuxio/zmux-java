package io.zmux.internal.diag;

import io.zmux.CarrierKind;
import io.zmux.CarrierSample;
import io.zmux.MemberId;
import io.zmux.PipeId;
import io.zmux.PipeState;
import io.zmux.PipeStats;
import io.zmux.RecordMode;
import io.zmux.shaping.InjectionStats;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Only the library builds snapshots. Ownership of both ordered account maps passes here. */
public final class PipeSnapshot extends PipeStats {
    private final PipeId pipe;
    private final MemberId member;
    private final RecordMode recordMode;
    private final boolean local;
    private final long fateGroup;
    private final String label;
    private final CarrierKind carrier;
    private final String variant;
    private final PipeState.Outbound outbound;
    private final PipeState.Inbound inbound;
    private final Duration attachedFor;
    // Epoch and queued bytes use -1 for absence. Absolute nanoTime deadlines
    // span all long values. The five outbound measurements share one presence flag.
    private final long epoch;
    private final boolean hasReplaceBy;
    private final long replaceBy;
    private final boolean peerAttached;
    private final boolean holdLocal;
    private final boolean holdPeer;
    private final boolean holdSettled;
    private final long suspectCount;
    private final long failureCount;
    private final Failure failure;
    private final long sendPriority;
    private final SettingSource sendPrioritySource;
    private final boolean standby;
    private final SettingSource standbySource;
    private final long receivePriority;
    private final boolean receiveStandby;
    private final long requestSeq;
    private final PeerRequest peerRequest;
    private final long weight;
    private final boolean hasProbationUntil;
    private final long probationUntil;
    private final boolean inProbation;
    private final boolean revalidating;
    private final boolean eligible;
    private final boolean writable;
    private final boolean saturated;
    private final RttSource rttSource;
    private final Duration smoothedRtt;
    private final Duration minRtt;
    private final Duration rttvar;
    private final Duration latestRtt;
    private final Duration sinceLastRtt;
    private final Duration oneWayDelay;
    private final boolean outLive;
    private final long deliveryRate;
    private final long queuedBytes;
    private final Duration queueDelay;
    private final long bytesInFlight;
    private final long bytesSent;
    private final long bytesReceived;
    private final long bytesAcked;
    private final long recordsSent;
    private final long recordsReceived;
    private final long bytesReinjected;
    private final long bytesLost;
    private final long recordsLost;
    private final CarrierSample carrierSample;
    private final long bytesOpportunistic;
    private final long bytesRedundant;
    private final long bytesDuplicateReceived;
    private final long pingsSent;
    private final long pingsAnswered;
    private final Duration sinceLastAck;
    private final Duration sinceLastReceive;
    private final Duration sinceLastTraffic;
    private final long lanesOut;
    private final long lanesIn;
    private final long lanesRefused;
    private final List<LaneStats> lanes;
    private final InjectionStats injection;
    private final long recordSplits;
    private final long recordSplitRejectedOverheadLimit;
    private final java.util.Map<String, io.zmux.shaping.AccountStats> accounts;
    private final java.util.Map<String, io.zmux.shaping.AccountStats> localAccounts;
    private final long clippedBytes;

    public PipeSnapshot(PipeId pipe, MemberId member, RecordMode recordMode, boolean local, long fateGroup, String label, CarrierKind carrier,
                        String variant, PipeState.Outbound outbound, PipeState.Inbound inbound, Duration attachedFor,
                        long epoch, boolean hasReplaceBy, long replaceBy, boolean peerAttached, boolean holdLocal, boolean holdPeer, boolean holdSettled, long suspectCount,
                        long failureCount, Failure failure,
                        long sendPriority, SettingSource sendPrioritySource, boolean standby, SettingSource standbySource,
                        long receivePriority, boolean receiveStandby, long requestSeq, PeerRequest peerRequest, long weight,
                        boolean hasProbationUntil, long probationUntil, boolean inProbation, boolean revalidating, boolean eligible,
                        boolean writable, boolean saturated, RttSource rttSource, Duration smoothedRtt, Duration minRtt,
                        Duration rttvar, Duration latestRtt, Duration sinceLastRtt, Duration oneWayDelay, boolean outLive, long deliveryRate, long queuedBytes,
                        Duration queueDelay, long bytesInFlight, long bytesSent, long bytesReceived,
                        long bytesAcked, long recordsSent, long recordsReceived, long bytesReinjected,
                        long bytesLost, long recordsLost, CarrierSample carrierSample,
                        long bytesOpportunistic, long bytesRedundant, long bytesDuplicateReceived, long pingsSent,
                        long pingsAnswered, Duration sinceLastAck, Duration sinceLastReceive, Duration sinceLastTraffic,
                        long lanesOut, long lanesIn, long lanesRefused, List<LaneStats> lanes, InjectionStats injection,
                        long recordSplits, long recordSplitRejectedOverheadLimit,
                        java.util.Map<String, io.zmux.shaping.AccountStats> accounts,
                        java.util.Map<String, io.zmux.shaping.AccountStats> localAccounts, long clippedBytes) {
        this.pipe = pipe;
        this.member = member;
        this.recordMode = recordMode;
        this.local = local;
        this.fateGroup = fateGroup;
        this.label = label;
        this.carrier = carrier;
        this.variant = variant;
        this.outbound = outbound;
        this.inbound = inbound;
        this.attachedFor = attachedFor;
        this.epoch = epoch;
        this.hasReplaceBy = hasReplaceBy;
        this.replaceBy = replaceBy;
        this.peerAttached = peerAttached;
        this.holdLocal = holdLocal;
        this.holdPeer = holdPeer;
        this.holdSettled = holdSettled;
        this.suspectCount = suspectCount;
        this.failureCount = failureCount;
        this.failure = failure;
        this.sendPriority = sendPriority;
        this.sendPrioritySource = sendPrioritySource;
        this.standby = standby;
        this.standbySource = standbySource;
        this.receivePriority = receivePriority;
        this.receiveStandby = receiveStandby;
        this.requestSeq = requestSeq;
        this.peerRequest = peerRequest;
        this.weight = weight;
        this.hasProbationUntil = hasProbationUntil;
        this.probationUntil = probationUntil;
        this.inProbation = inProbation;
        this.revalidating = revalidating;
        this.eligible = eligible;
        this.writable = writable;
        this.saturated = saturated;
        this.rttSource = rttSource;
        this.smoothedRtt = smoothedRtt;
        this.minRtt = minRtt;
        this.rttvar = rttvar;
        this.latestRtt = latestRtt;
        this.sinceLastRtt = sinceLastRtt;
        this.oneWayDelay = oneWayDelay;
        this.outLive = outLive;
        this.deliveryRate = deliveryRate;
        this.queuedBytes = queuedBytes;
        this.queueDelay = queueDelay;
        this.bytesInFlight = bytesInFlight;
        this.bytesSent = bytesSent;
        this.bytesReceived = bytesReceived;
        this.bytesAcked = bytesAcked;
        this.recordsSent = recordsSent;
        this.recordsReceived = recordsReceived;
        this.bytesReinjected = bytesReinjected;
        this.bytesLost = bytesLost;
        this.recordsLost = recordsLost;
        this.carrierSample = carrierSample;
        this.bytesOpportunistic = bytesOpportunistic;
        this.bytesRedundant = bytesRedundant;
        this.bytesDuplicateReceived = bytesDuplicateReceived;
        this.pingsSent = pingsSent;
        this.pingsAnswered = pingsAnswered;
        this.sinceLastAck = sinceLastAck;
        this.sinceLastReceive = sinceLastReceive;
        this.sinceLastTraffic = sinceLastTraffic;
        this.lanesOut = lanesOut;
        this.lanesIn = lanesIn;
        this.lanesRefused = lanesRefused;
        this.lanes = List.copyOf(lanes);
        this.injection = injection;
        this.recordSplits = recordSplits;
        this.recordSplitRejectedOverheadLimit = recordSplitRejectedOverheadLimit;
        if (accounts.isEmpty()) this.accounts = java.util.Map.of();
        else this.accounts = java.util.Collections.unmodifiableMap(accounts);
        if (localAccounts.isEmpty()) this.localAccounts = java.util.Map.of();
        else this.localAccounts = java.util.Collections.unmodifiableMap(localAccounts);
        this.clippedBytes = clippedBytes;
    }

    /** PipeSnapshot is the sole permitted implementation of PipeStats. */
    public static PipeStats withCarrierSample(PipeStats stats, CarrierSample sample) {
        if (sample == null) return stats;
        PipeSnapshot s = (PipeSnapshot) stats;
        return new PipeSnapshot(s.pipe, s.member, s.recordMode, s.local, s.fateGroup, s.label, s.carrier, s.variant,
                s.outbound, s.inbound, s.attachedFor, s.epoch, s.hasReplaceBy, s.replaceBy, s.peerAttached, s.holdLocal,
                s.holdPeer, s.holdSettled, s.suspectCount, s.failureCount, s.failure, s.sendPriority, s.sendPrioritySource,
                s.standby, s.standbySource, s.receivePriority, s.receiveStandby, s.requestSeq, s.peerRequest, s.weight,
                s.hasProbationUntil, s.probationUntil, s.inProbation, s.revalidating, s.eligible, s.writable, s.saturated,
                s.rttSource, s.smoothedRtt, s.minRtt, s.rttvar, s.latestRtt, s.sinceLastRtt, s.oneWayDelay, s.outLive,
                s.deliveryRate, s.queuedBytes, s.queueDelay, s.bytesInFlight, s.bytesSent, s.bytesReceived, s.bytesAcked,
                s.recordsSent, s.recordsReceived, s.bytesReinjected, s.bytesLost, s.recordsLost, sample,
                s.bytesOpportunistic, s.bytesRedundant, s.bytesDuplicateReceived, s.pingsSent, s.pingsAnswered,
                s.sinceLastAck, s.sinceLastReceive, s.sinceLastTraffic, s.lanesOut, s.lanesIn, s.lanesRefused, s.lanes,
                s.injection, s.recordSplits, s.recordSplitRejectedOverheadLimit, s.accounts, s.localAccounts,
                s.clippedBytes);
    }

    @Override public PipeId pipe() { return pipe; }
    @Override public Optional<MemberId> member() { return Optional.ofNullable(member); }
    @Override public RecordMode recordMode() { return recordMode; }
    @Override public boolean local() { return local; }
    @Override public long fateGroup() { return fateGroup; }
    @Override public String label() { return label; }
    @Override public CarrierKind carrier() { return carrier; }
    @Override public String variant() { return variant; }
    @Override public PipeState.Outbound outbound() { return outbound; }
    @Override public PipeState.Inbound inbound() { return inbound; }
    @Override public Duration attachedFor() { return attachedFor; }
    @Override public OptionalLong epoch() { return epoch >= 0 ? OptionalLong.of(epoch) : OptionalLong.empty(); }
    @Override public OptionalLong replaceBy() { return hasReplaceBy ? OptionalLong.of(replaceBy) : OptionalLong.empty(); }
    @Override public boolean peerAttached() { return peerAttached; }
    @Override public boolean holdLocal() { return holdLocal; }
    @Override public boolean holdPeer() { return holdPeer; }
    @Override public boolean holdSettled() { return holdSettled; }
    @Override public long suspectCount() { return suspectCount; }
    @Override public long failureCount() { return failureCount; }
    @Override public Failure failure() { return failure; }
    @Override public long sendPriority() { return sendPriority; }
    @Override public SettingSource sendPrioritySource() { return sendPrioritySource; }
    @Override public boolean standby() { return standby; }
    @Override public SettingSource standbySource() { return standbySource; }
    @Override public long receivePriority() { return receivePriority; }
    @Override public boolean receiveStandby() { return receiveStandby; }
    @Override public long requestSeq() { return requestSeq; }
    @Override public PeerRequest peerRequest() { return peerRequest; }
    @Override public long weight() { return weight; }
    @Override public OptionalLong probationUntil() { return hasProbationUntil ? OptionalLong.of(probationUntil) : OptionalLong.empty(); }
    @Override public boolean inProbation() { return inProbation; }
    @Override public boolean revalidating() { return revalidating; }
    @Override public boolean eligible() { return eligible; }
    @Override public boolean writable() { return writable; }
    @Override public boolean saturated() { return saturated; }
    @Override public RttSource rttSource() { return rttSource; }
    @Override public Duration smoothedRtt() { return smoothedRtt; }
    @Override public Duration minRtt() { return minRtt; }
    @Override public Duration rttvar() { return rttvar; }
    @Override public Duration latestRtt() { return latestRtt; }
    @Override public Duration sinceLastRtt() { return sinceLastRtt; }
    @Override public Duration oneWayDelay() { return oneWayDelay; }
    @Override public OptionalLong deliveryRate() { return outLive ? OptionalLong.of(deliveryRate) : OptionalLong.empty(); }
    @Override public OptionalLong queuedBytes() { return queuedBytes >= 0 ? OptionalLong.of(queuedBytes) : OptionalLong.empty(); }
    @Override public Duration queueDelay() { return queueDelay; }
    @Override public OptionalLong bytesInFlight() { return outLive ? OptionalLong.of(bytesInFlight) : OptionalLong.empty(); }
    @Override public long bytesSent() { return bytesSent; }
    @Override public long bytesReceived() { return bytesReceived; }
    @Override public OptionalLong bytesAcked() { return outLive ? OptionalLong.of(bytesAcked) : OptionalLong.empty(); }
    @Override public long recordsSent() { return recordsSent; }
    @Override public long recordsReceived() { return recordsReceived; }
    @Override public long bytesReinjected() { return bytesReinjected; }
    @Override public OptionalLong bytesLost() { return outLive ? OptionalLong.of(bytesLost) : OptionalLong.empty(); }
    @Override public OptionalLong recordsLost() { return outLive ? OptionalLong.of(recordsLost) : OptionalLong.empty(); }
    @Override public Optional<CarrierSample> carrierSample() { return Optional.ofNullable(carrierSample); }
    @Override public long bytesOpportunistic() { return bytesOpportunistic; }
    @Override public long bytesRedundant() { return bytesRedundant; }
    @Override public long bytesDuplicateReceived() { return bytesDuplicateReceived; }
    @Override public long pingsSent() { return pingsSent; }
    @Override public long pingsAnswered() { return pingsAnswered; }
    @Override public Duration sinceLastAck() { return sinceLastAck; }
    @Override public Duration sinceLastReceive() { return sinceLastReceive; }
    @Override public Duration sinceLastTraffic() { return sinceLastTraffic; }
    @Override public long lanesOut() { return lanesOut; }
    @Override public long lanesIn() { return lanesIn; }
    @Override public long lanesRefused() { return lanesRefused; }
    @Override public List<LaneStats> lanes() { return lanes; }
    @Override public InjectionStats injection() { return injection; }
    @Override public long recordSplits() { return recordSplits; }
    @Override public long recordSplitRejectedOverheadLimit() { return recordSplitRejectedOverheadLimit; }
    @Override public java.util.Map<String, io.zmux.shaping.AccountStats> accounts() { return accounts; }
    @Override public java.util.Map<String, io.zmux.shaping.AccountStats> localAccounts() { return localAccounts; }
    @Override public long clippedBytes() { return clippedBytes; }

    // Retain the snapshot's value semantics, including the declaration order.
    @Override public boolean equals(Object other) {
        if (other == this) return true;
        if (!(other instanceof PipeSnapshot s)) return false;
        return Objects.equals(pipe, s.pipe)
                && Objects.equals(member, s.member)
                && recordMode == s.recordMode
                && local == s.local
                && fateGroup == s.fateGroup
                && Objects.equals(label, s.label)
                && carrier == s.carrier
                && Objects.equals(variant, s.variant)
                && outbound == s.outbound
                && inbound == s.inbound
                && Objects.equals(attachedFor, s.attachedFor)
                && epoch == s.epoch
                && hasReplaceBy == s.hasReplaceBy
                && replaceBy == s.replaceBy
                && peerAttached == s.peerAttached
                && holdLocal == s.holdLocal
                && holdPeer == s.holdPeer
                && holdSettled == s.holdSettled
                && suspectCount == s.suspectCount
                && failureCount == s.failureCount
                && Objects.equals(failure, s.failure)
                && sendPriority == s.sendPriority
                && sendPrioritySource == s.sendPrioritySource
                && standby == s.standby
                && standbySource == s.standbySource
                && receivePriority == s.receivePriority
                && receiveStandby == s.receiveStandby
                && requestSeq == s.requestSeq
                && Objects.equals(peerRequest, s.peerRequest)
                && weight == s.weight
                && hasProbationUntil == s.hasProbationUntil
                && probationUntil == s.probationUntil
                && inProbation == s.inProbation
                && revalidating == s.revalidating
                && eligible == s.eligible
                && writable == s.writable
                && saturated == s.saturated
                && rttSource == s.rttSource
                && Objects.equals(smoothedRtt, s.smoothedRtt)
                && Objects.equals(minRtt, s.minRtt)
                && Objects.equals(rttvar, s.rttvar)
                && Objects.equals(latestRtt, s.latestRtt)
                && Objects.equals(sinceLastRtt, s.sinceLastRtt)
                && Objects.equals(oneWayDelay, s.oneWayDelay)
                && outLive == s.outLive
                && deliveryRate == s.deliveryRate
                && queuedBytes == s.queuedBytes
                && Objects.equals(queueDelay, s.queueDelay)
                && bytesInFlight == s.bytesInFlight
                && bytesSent == s.bytesSent
                && bytesReceived == s.bytesReceived
                && bytesAcked == s.bytesAcked
                && recordsSent == s.recordsSent
                && recordsReceived == s.recordsReceived
                && bytesReinjected == s.bytesReinjected
                && bytesLost == s.bytesLost
                && recordsLost == s.recordsLost
                && Objects.equals(carrierSample, s.carrierSample)
                && bytesOpportunistic == s.bytesOpportunistic
                && bytesRedundant == s.bytesRedundant
                && bytesDuplicateReceived == s.bytesDuplicateReceived
                && pingsSent == s.pingsSent
                && pingsAnswered == s.pingsAnswered
                && Objects.equals(sinceLastAck, s.sinceLastAck)
                && Objects.equals(sinceLastReceive, s.sinceLastReceive)
                && Objects.equals(sinceLastTraffic, s.sinceLastTraffic)
                && lanesOut == s.lanesOut
                && lanesIn == s.lanesIn
                && lanesRefused == s.lanesRefused
                && Objects.equals(lanes, s.lanes)
                && Objects.equals(injection, s.injection)
                && recordSplits == s.recordSplits
                && recordSplitRejectedOverheadLimit == s.recordSplitRejectedOverheadLimit
                && Objects.equals(accounts, s.accounts)
                && Objects.equals(localAccounts, s.localAccounts)
                && clippedBytes == s.clippedBytes;
    }

    @Override public int hashCode() {
        int hash = 0;
        hash = 31 * hash + Objects.hashCode(pipe);
        hash = 31 * hash + Objects.hashCode(member);
        hash = 31 * hash + Objects.hashCode(recordMode);
        hash = 31 * hash + Boolean.hashCode(local);
        hash = 31 * hash + Long.hashCode(fateGroup);
        hash = 31 * hash + Objects.hashCode(label);
        hash = 31 * hash + Objects.hashCode(carrier);
        hash = 31 * hash + Objects.hashCode(variant);
        hash = 31 * hash + Objects.hashCode(outbound);
        hash = 31 * hash + Objects.hashCode(inbound);
        hash = 31 * hash + Objects.hashCode(attachedFor);
        hash = 31 * hash + epoch().hashCode();
        hash = 31 * hash + replaceBy().hashCode();
        hash = 31 * hash + Boolean.hashCode(peerAttached);
        hash = 31 * hash + Boolean.hashCode(holdLocal);
        hash = 31 * hash + Boolean.hashCode(holdPeer);
        hash = 31 * hash + Boolean.hashCode(holdSettled);
        hash = 31 * hash + Long.hashCode(suspectCount);
        hash = 31 * hash + Long.hashCode(failureCount);
        hash = 31 * hash + Objects.hashCode(failure);
        hash = 31 * hash + Long.hashCode(sendPriority);
        hash = 31 * hash + Objects.hashCode(sendPrioritySource);
        hash = 31 * hash + Boolean.hashCode(standby);
        hash = 31 * hash + Objects.hashCode(standbySource);
        hash = 31 * hash + Long.hashCode(receivePriority);
        hash = 31 * hash + Boolean.hashCode(receiveStandby);
        hash = 31 * hash + Long.hashCode(requestSeq);
        hash = 31 * hash + Objects.hashCode(peerRequest);
        hash = 31 * hash + Long.hashCode(weight);
        hash = 31 * hash + probationUntil().hashCode();
        hash = 31 * hash + Boolean.hashCode(inProbation);
        hash = 31 * hash + Boolean.hashCode(revalidating);
        hash = 31 * hash + Boolean.hashCode(eligible);
        hash = 31 * hash + Boolean.hashCode(writable);
        hash = 31 * hash + Boolean.hashCode(saturated);
        hash = 31 * hash + Objects.hashCode(rttSource);
        hash = 31 * hash + Objects.hashCode(smoothedRtt);
        hash = 31 * hash + Objects.hashCode(minRtt);
        hash = 31 * hash + Objects.hashCode(rttvar);
        hash = 31 * hash + Objects.hashCode(latestRtt);
        hash = 31 * hash + Objects.hashCode(sinceLastRtt);
        hash = 31 * hash + Objects.hashCode(oneWayDelay);
        hash = 31 * hash + deliveryRate().hashCode();
        hash = 31 * hash + queuedBytes().hashCode();
        hash = 31 * hash + Objects.hashCode(queueDelay);
        hash = 31 * hash + bytesInFlight().hashCode();
        hash = 31 * hash + Long.hashCode(bytesSent);
        hash = 31 * hash + Long.hashCode(bytesReceived);
        hash = 31 * hash + bytesAcked().hashCode();
        hash = 31 * hash + Long.hashCode(recordsSent);
        hash = 31 * hash + Long.hashCode(recordsReceived);
        hash = 31 * hash + Long.hashCode(bytesReinjected);
        hash = 31 * hash + bytesLost().hashCode();
        hash = 31 * hash + recordsLost().hashCode();
        hash = 31 * hash + Objects.hashCode(carrierSample);
        hash = 31 * hash + Long.hashCode(bytesOpportunistic);
        hash = 31 * hash + Long.hashCode(bytesRedundant);
        hash = 31 * hash + Long.hashCode(bytesDuplicateReceived);
        hash = 31 * hash + Long.hashCode(pingsSent);
        hash = 31 * hash + Long.hashCode(pingsAnswered);
        hash = 31 * hash + Objects.hashCode(sinceLastAck);
        hash = 31 * hash + Objects.hashCode(sinceLastReceive);
        hash = 31 * hash + Objects.hashCode(sinceLastTraffic);
        hash = 31 * hash + Long.hashCode(lanesOut);
        hash = 31 * hash + Long.hashCode(lanesIn);
        hash = 31 * hash + Long.hashCode(lanesRefused);
        hash = 31 * hash + Objects.hashCode(lanes);
        hash = 31 * hash + Objects.hashCode(injection);
        hash = 31 * hash + Long.hashCode(recordSplits);
        hash = 31 * hash + Long.hashCode(recordSplitRejectedOverheadLimit);
        hash = 31 * hash + Objects.hashCode(accounts);
        hash = 31 * hash + Objects.hashCode(localAccounts);
        return 31 * hash + Long.hashCode(clippedBytes);
    }

    @Override public String toString() {
        return "PipeStats[pipe=" + pipe
                + ", member=" + member()
                + ", recordMode=" + recordMode
                + ", local=" + local
                + ", fateGroup=" + fateGroup
                + ", label=" + label
                + ", carrier=" + carrier
                + ", variant=" + variant
                + ", outbound=" + outbound
                + ", inbound=" + inbound
                + ", attachedFor=" + attachedFor
                + ", epoch=" + epoch()
                + ", replaceBy=" + replaceBy()
                + ", peerAttached=" + peerAttached
                + ", holdLocal=" + holdLocal
                + ", holdPeer=" + holdPeer
                + ", holdSettled=" + holdSettled
                + ", suspectCount=" + suspectCount
                + ", failureCount=" + failureCount
                + ", failure=" + failure
                + ", sendPriority=" + sendPriority
                + ", sendPrioritySource=" + sendPrioritySource
                + ", standby=" + standby
                + ", standbySource=" + standbySource
                + ", receivePriority=" + receivePriority
                + ", receiveStandby=" + receiveStandby
                + ", requestSeq=" + requestSeq
                + ", peerRequest=" + peerRequest
                + ", weight=" + weight
                + ", probationUntil=" + probationUntil()
                + ", inProbation=" + inProbation
                + ", revalidating=" + revalidating
                + ", eligible=" + eligible
                + ", writable=" + writable
                + ", saturated=" + saturated
                + ", rttSource=" + rttSource
                + ", smoothedRtt=" + smoothedRtt
                + ", minRtt=" + minRtt
                + ", rttvar=" + rttvar
                + ", latestRtt=" + latestRtt
                + ", sinceLastRtt=" + sinceLastRtt
                + ", oneWayDelay=" + oneWayDelay
                + ", deliveryRate=" + deliveryRate()
                + ", queuedBytes=" + queuedBytes()
                + ", queueDelay=" + queueDelay
                + ", bytesInFlight=" + bytesInFlight()
                + ", bytesSent=" + bytesSent
                + ", bytesReceived=" + bytesReceived
                + ", bytesAcked=" + bytesAcked()
                + ", recordsSent=" + recordsSent
                + ", recordsReceived=" + recordsReceived
                + ", bytesReinjected=" + bytesReinjected
                + ", bytesLost=" + bytesLost()
                + ", recordsLost=" + recordsLost()
                + ", carrierSample=" + carrierSample()
                + ", bytesOpportunistic=" + bytesOpportunistic
                + ", bytesRedundant=" + bytesRedundant
                + ", bytesDuplicateReceived=" + bytesDuplicateReceived
                + ", pingsSent=" + pingsSent
                + ", pingsAnswered=" + pingsAnswered
                + ", sinceLastAck=" + sinceLastAck
                + ", sinceLastReceive=" + sinceLastReceive
                + ", sinceLastTraffic=" + sinceLastTraffic
                + ", lanesOut=" + lanesOut
                + ", lanesIn=" + lanesIn
                + ", lanesRefused=" + lanesRefused
                + ", lanes=" + lanes
                + ", injection=" + injection
                + ", recordSplits=" + recordSplits
                + ", recordSplitRejectedOverheadLimit=" + recordSplitRejectedOverheadLimit
                + ", accounts=" + accounts
                + ", localAccounts=" + localAccounts
                + ", clippedBytes=" + clippedBytes + "]";
    }
}
