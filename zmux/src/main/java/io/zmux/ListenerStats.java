package io.zmux;

/**
 * The counts of a listener since it was made. The unit is the pipe input handed to the listener:
 * a carrier, a lane, or the two carriers of a split pipe once paired, which are one input (a half that is never
 * paired is an input of its own). Each input whose outcome is known counts exactly once, when that outcome is
 * decided, in one of the first five fields, so that {@code sessions + joins + rejected + refused + timedOut} is the
 * number of inputs handed to the listener whose outcome is known; {@code setupFailures} counts connections that
 * never became a pipe input. Read without a lock; two counts are not a consistent snapshot.
 *
 * @param sessions established sessions handed to {@link ZmuxListener#accept()}, a split bootstrap once
 * @param joins joins accepted into existing sessions, and lanes accepted into their pipes
 * @param setupFailures connections never made a pipe input: a failed or cancelled TLS or QUIC handshake (with an
 *     admission: {@link AdmissionStats#handshakeFailed()} instead), a failed HTTP or WebSocket upgrade, a carrier lost
 *     before the listener's parameters went out on it (adapters with their own
 *     accept loops report them through {@link io.zmux.adapter.ListenerAdapter#countSetupFailure()}), and an
 *     {@link InboundTransform} that failed without a refusal
 * @param rejected invalid inputs, unknown, unauthenticated or replayed joins, lanes that name no pipe, refusals of an
 *     {@link InboundTransform} and new sessions that the host's configuration choice refused; an admission's decisions are counted in {@code admission} only
 * @param refused inputs refused at a limit: of the listener ({@link ListenerLimits#maxPending()} with none stalled to make
 *     room, {@link ListenerLimits#maxPendingPerSource()}, the accept backlog, the memory budget), of the session
 *     (a join closed with ZMUX_PIPE_RESOURCE_LIMIT, and the oldest Unconfirmed carrier evicted by a newer one beyond
 *     {@link CapacityLimits#pendingPeerJoins()}), new sessions after the listener was shut down, and every
 *     carrier after it was closed
 * @param timedOut inputs that outlast a deadline of their setup by the listener's clock, whatever error their carrier
 *     reports: an outer handshake (TLS, QUIC, an HTTP upgrade) past its limit (with an admission:
 *     {@link AdmissionStats#handshakeFailed()} instead), no first record in time, an inbound transform or a new
 *     session's handshake past its deadline, a join past its join timeout, and split halves whose other half did not
 *     arrive in time
 * @param admission the outcomes of the listener's admission
 * @param peakPending the most slots of {@link ListenerLimits#maxPending()} held simultaneously over the
 *     listener's lifetime, including slots held by stalled carriers
 */
public record ListenerStats(long sessions, long joins, long setupFailures, long rejected, long refused, long timedOut,
                            AdmissionStats admission, int peakPending) {}
