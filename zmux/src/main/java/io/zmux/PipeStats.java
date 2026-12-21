package io.zmux;

import io.zmux.shaping.InjectionStats;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * A snapshot of one attachment. Pipe fields are taken on the session's loop, and the
 * carrier observation is read from the shared connection cache. A field that
 * can be absent is null (objects and durations) or an empty {@link OptionalLong} (counts,
 * positions, IDs, rates and points in time). Rates are bytes per second; {@link #deliveryRate()} is a sender
 * estimate, not guaranteed bandwidth. Points in time are {@link System#nanoTime()} values. The
 * pipe's addresses are carrier metadata, not statistics.
 *
 * <p>Loss bytes are sent bytes still unacknowledged when a pipe fails; lost records
 * are estimated using the mean record size. Carrier samples can be shared by pipes on
 * the same native connection. A missing count means the transport did not report it.
 * A zero count is a measurement. Samples are cached in the {@code System.nanoTime()}
 * time domain. A stats read can request a background refresh and returns the existing
 * sample immediately. Rates are in bytes per second.
 */
public abstract sealed class PipeStats permits io.zmux.internal.diag.PipeSnapshot {
    /** Only the library's snapshot implementation can extend this class. */
    protected PipeStats() {}

    /** The pipe ID. */
    public abstract PipeId pipe();

    /** The member owning the pipe; empty without one. */
    public abstract java.util.Optional<MemberId> member();

    /** Who protects the carrier's records ({@link RecordMode#UNMANAGED} for a first pipe without the secure carrier). */
    public abstract RecordMode recordMode();

    /** This endpoint joined the attachment (the dialer, for the bootstrap pipe). */
    public abstract boolean local();

    /** Its fate group, 0 for none. */
    public abstract long fateGroup();

    /** The label the application gave its carrier, or null. */
    public abstract String label();

    /** Its carrier's kind, or null when the adapter declares none. */
    public abstract CarrierKind carrier();

    /** The host's name of the carrier transform the pipe runs, as its pipe input declares
     *     it ({@link io.zmux.carrier.PipeIo#withVariant}); "" without one. */
    public abstract String variant();

    /** The outbound direction's state, or null without one. */
    public abstract PipeState.Outbound outbound();

    /** The inbound direction's state, or null without one. */
    public abstract PipeState.Inbound inbound();

    /** Gauge: time since the attachment was made. */
    public abstract Duration attachedFor();

    /** The epoch used when joining; 0 for pipe 0, otherwise empty before an epoch is known. */
    public abstract OptionalLong epoch();

    /** The epoch policy's replacement deadline, empty without a representable deadline. */
    public abstract OptionalLong replaceBy();

    /** The peer has attached it; always true for pipe 0
     *     and for pipes the peer joined. */
    public abstract boolean peerAttached();

    /** Whether the local endpoint holds this attachment. */
    public abstract boolean holdLocal();

    /** Whether the peer holds this attachment. */
    public abstract boolean holdPeer();

    /** Whether this endpoint's hold has settled ({@link ZmuxPipe#waitHeld()}); false without a local hold. */
    public abstract boolean holdSettled();

    /** Times the outbound pipe became suspect. */
    public abstract long suspectCount();

    /** 0 or 1: whether the attachment failed. */
    public abstract long failureCount();

    /** Why it failed, or null. */
    public abstract Failure failure();

    /** The outbound direction's effective priority (lower preferred). */
    public abstract long sendPriority();

    /** Where it comes from. */
    public abstract SettingSource sendPrioritySource();

    /** The outbound direction's effective standby flag. */
    public abstract boolean standby();

    /** Where it comes from. */
    public abstract SettingSource standbySource();

    /** The priority requested of the peer for its outbound direction. */
    public abstract long receivePriority();

    /** The standby flag requested of the peer. */
    public abstract boolean receiveStandby();

    /** The sequence number of the last PIPE_STATUS request sent. */
    public abstract long requestSeq();

    /** The peer's latest priority and standby request for the outbound direction, or null
     *     before one. A hold changes only the holders in {@link #heldBy()}. */
    public abstract PeerRequest peerRequest();

    /** Gauge: the outbound direction's weight. */
    public abstract long weight();

    /** The end of the outbound pipe's probation; empty outside probation or when it never ends. */
    public abstract OptionalLong probationUntil();

    /** Whether the outbound pipe is in probation now. */
    public abstract boolean inProbation();

    /** Awaiting revalidation. */
    public abstract boolean revalidating();

    /** Eligible under tier gating now. */
    public abstract boolean eligible();

    /** The outbound carrier takes bytes now. */
    public abstract boolean writable();

    /** The outbound pipe's tier is saturated. */
    public abstract boolean saturated();

    /** Where smoothedRtt and rttvar come from; null before the first sample. */
    public abstract RttSource rttSource();

    /** Estimate of the outbound pipe; null before the first sample. */
    public abstract Duration smoothedRtt();

    /** The carrier's minimum where it reports one, else the 300 s minimum of the samples. */
    public abstract Duration minRtt();

    /** The RTT variation estimate. */
    public abstract Duration rttvar();

    /** The most recent RTT sample of this pipe; null before the first. */
    public abstract Duration latestRtt();

    /** Gauge: the age of that sample on the session clock; null when latestRtt is. */
    public abstract Duration sinceLastRtt();

    /** Estimate; null without acknowledgements. */
    public abstract Duration oneWayDelay();

    /** R_p; empty without acknowledgements. */
    public abstract OptionalLong deliveryRate();

    /** Gauge: bytes the outbound carrier holds unsent, the adapter's unsent count over the lanes;
     *     empty where the adapter reports none ({@link io.zmux.carrier.PipeWriter#unsent()}). It is the carrier's part
     *     of Q_p only; the bytes of a write call in progress are not reported separately. */
    public abstract OptionalLong queuedBytes();

    /** Estimate: queuedBytes / R_p; null when either is absent. */
    public abstract Duration queueDelay();

    /** Gauge: bytes sent and not acknowledged; empty without acknowledgements. */
    public abstract OptionalLong bytesInFlight();

    /** The outbound position over all lanes. */
    public abstract long bytesSent();

    /** The inbound position over all lanes. */
    public abstract long bytesReceived();

    /** The acknowledged outbound position; empty without acknowledgements. */
    public abstract OptionalLong bytesAcked();

    /** Records written. */
    public abstract long recordsSent();

    /** Records completely received. */
    public abstract long recordsReceived();

    /** Stream bytes sent again elsewhere because this pipe failed or became suspect. */
    public abstract long bytesReinjected();

    /** The outbound bytes sent and not acknowledged when the pipe failed, over all lanes (0 before a
     *     failure); empty without acknowledgements. Unlike bytesReinjected (stream payload sent again elsewhere) it
     *     counts this pipe's carrier bytes, frame overhead included. */
    public abstract OptionalLong bytesLost();

    /** BytesLost in records, estimated as bytesLost &times; recordsSent / bytesSent rounded up; empty
     *     without acknowledgements. */
    public abstract OptionalLong recordsLost();

    /** The cached observation of the outbound connection, empty before the first observation
     *     or when there is no identifiable outbound carrier. */
    public abstract Optional<CarrierSample> carrierSample();

    /** Opportunistic copies sent on the outbound pipe. */
    public abstract long bytesOpportunistic();

    /** Redundant copies sent on the outbound pipe. */
    public abstract long bytesRedundant();

    /** Duplicate stream bytes received on the inbound pipe. */
    public abstract long bytesDuplicateReceived();

    /** PIPE_PING frames sent. */
    public abstract long pingsSent();

    /** Of these, those answered by an acknowledgement. */
    public abstract long pingsAnswered();

    /** Gauge: time since the acknowledged position last advanced; null without an
     *     outbound direction or acknowledgements. */
    public abstract Duration sinceLastAck();

    /** Gauge: time since the inbound pipe last completed a record; null without one. */
    public abstract Duration sinceLastReceive();

    /** Gauge: time since a record carrying a traffic frame (STREAM, RESET_STREAM,
     *     RESET_STREAM_AT, STOP_SENDING or DATAGRAM) was sent or completely received on the pipe, or
     *     since it became live; null while neither direction is live. */
    public abstract Duration sinceLastTraffic();

    /** Gauge: the lanes of the outbound direction, lane 0 included. */
    public abstract long lanesOut();

    /** Gauge: the lanes of the inbound direction, lane 0 included. */
    public abstract long lanesIn();

    /** Own lanes of the outbound direction the peer refused. */
    public abstract long lanesRefused();

    /** Per lane, for a pipe with lanes; empty without. */
    public abstract List<LaneStats> lanes();

    /** Cumulative outbound cover request outcomes. */
    public abstract InjectionStats injection();

    /** Record splits applied on this attachment. */
    public abstract long recordSplits();

    /** Record splits refused by the overhead limit. */
    public abstract long recordSplitRejectedOverheadLimit();

    /** The readings of the pipe accounts of the outbound attachment, by name. */
    public abstract java.util.Map<String, io.zmux.shaping.AccountStats> accounts();

    /** The same of the local pipe accounts. */
    public abstract java.util.Map<String, io.zmux.shaping.AccountStats> localAccounts();

    /** Optional bytes of this pipe that a plan asked for and its charge did not pay. */
    public abstract long clippedBytes();

    /** The endpoints holding the attachment at the snapshot. */
    public final java.util.EnumSet<HoldSource> heldBy() { return HoldSource.sources(holdLocal(), holdPeer()); }

    /** Whether either endpoint holds the attachment. */
    public final boolean held() { return holdLocal() || holdPeer(); }

    /** Who set an effective pipe setting. */
    public enum SettingSource { DEFAULT, LOCAL, PEER }

    /** Where an RTT estimate comes from. */
    public enum RttSource { ACK, KERNEL, PING, CREDIT_LOOP }

    /** The peer's request for the outbound direction (PIPE_STATUS). */
    public record PeerRequest(long priority, boolean standby) {}

    /**
     * Why an attachment failed.
     *
     * @param code the transport error code (ZMUX_PIPE_FAILED, ZMUX_PIPE_RESOURCE_LIMIT, ...)
     * @param cause the local cause, or null
     */
    public record Failure(long code, Throwable cause) {}

    /**
     * The positions of one lane; each is empty for a direction the lane does not have.
     *
     * @param lane its number
     * @param positionSent bytes written on the outbound lane, its first record included
     * @param positionAcked the position the peer acknowledged on it, empty without acknowledgements
     * @param positionReceived the position of the inbound lane
     */
    public record LaneStats(long lane, OptionalLong positionSent, OptionalLong positionAcked, OptionalLong positionReceived) {}
}
