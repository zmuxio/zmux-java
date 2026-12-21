package io.zmux;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The bounds of a {@link ZmuxListener} that {@link ZmuxListener#setLimits} changes while it runs,
 * immutable; {@link #defaults()} or {@link #builder()}. {@link ListenerConfig#limits()} gives
 * the initial values, and {@link ZmuxListener#limits()} gives the live values.
 *
 * <p>The other settings of a {@link ListenerConfig} are fixed for the listener's life: the
 * backlog (the capacity of the accept queue), the instance ID, the callbacks and the session configuration. The bounds of a session itself are
 * its {@link ZmuxConfig}, chosen when it starts and kept from then on.
 *
 * <p>A carrier takes {@link #handshakeTimeout()}, {@link #firstRecordTimeout()} and {@link #pendingJoinTimeout()}
 * when it arrives: changed values apply to carriers that arrive later.
 */
public final class ListenerLimits {
    /**
     * The default {@link ListenerLimits#firstRecordTimeout()}, 2 s; also what {@link io.zmux.adapter.Lanes#handleLane} gives a lane carrier to
     * deliver its header, which is its first record (the session it belongs to is not known before it is read).
     */
    public static final Duration DEFAULT_FIRST_RECORD_TIMEOUT = Duration.ofSeconds(2);

    /** {@link #maxPending()} unlimited. */
    private static final int NO_MAX_PENDING = -1;
    /** {@link #sourcePrefixV4()} and {@link #sourcePrefixV6()} unset. */
    private static final int UNSET_PREFIX = -1;
    /** The IPv4 source prefix when none is set: the address on its own. */
    public static final int DEFAULT_SOURCE_PREFIX_V4 = 32;
    /** The IPv6 source prefix when none is set. */
    public static final int DEFAULT_SOURCE_PREFIX_V6 = 64;
    private static final ListenerLimits DEFAULTS = builder().build();

    private final int maxPending; // NO_MAX_PENDING: unlimited
    private final int maxPendingPerSource;
    private final int maxSuspended;
    private final Duration firstRecordTimeout, pendingJoinTimeout;
    private final Duration handshakeTimeout; // null: none
    private final long sessionReceiveGrowthLimit;
    private final int sourcePrefixV4, sourcePrefixV6; // UNSET_PREFIX: the default

    private ListenerLimits(Builder b) {
        maxPending = b.maxPending; maxPendingPerSource = b.maxPendingPerSource;
        maxSuspended = b.maxSuspended; firstRecordTimeout = b.firstRecordTimeout;
        handshakeTimeout = b.handshakeTimeout; pendingJoinTimeout = b.pendingJoinTimeout;
        sessionReceiveGrowthLimit = b.sessionReceiveGrowthLimit;
        sourcePrefixV4 = b.sourcePrefixV4; sourcePrefixV6 = b.sourcePrefixV6;
    }

    public static ListenerLimits defaults() { return DEFAULTS; }

    public static Builder builder() { return new Builder(); }

    /** A builder starting from these limits. */
    public Builder toBuilder() {
        Builder b = new Builder();
        b.maxPending = maxPending; b.maxPendingPerSource = maxPendingPerSource;
        b.maxSuspended = maxSuspended; b.firstRecordTimeout = firstRecordTimeout;
        b.handshakeTimeout = handshakeTimeout; b.pendingJoinTimeout = pendingJoinTimeout;
        b.sessionReceiveGrowthLimit = sessionReceiveGrowthLimit;
        b.sourcePrefixV4 = sourcePrefixV4; b.sourcePrefixV6 = sourcePrefixV6;
        return b;
    }

    /** These limits with an unset source prefix filled in with its default length. */
    ListenerLimits withDefaultPrefixes() {
        if (sourcePrefixV4 != UNSET_PREFIX && sourcePrefixV6 != UNSET_PREFIX) return this;
        return toBuilder().sourcePrefixV4(sourcePrefixV4().orElse(DEFAULT_SOURCE_PREFIX_V4))
                .sourcePrefixV6(sourcePrefixV6().orElse(DEFAULT_SOURCE_PREFIX_V6)).build();
    }

    /**
     * The bound of the listener's carriers before a session, from arrival through the outer
     * handshake, the admission, the inbound transform, a split half's wait for its pair, the
     * classification, a join's verification and the exchange of a new session's transport
     * parameters, and through a stall; default 1024, empty ({@link Builder#noMaxPending()}) is
     * unlimited. A carrier holds its slot as long as its slot of {@link #maxPendingPerSource()}.
     * When every slot is taken, a new carrier closes the oldest stalled carrier; with none
     * stalled it is closed at once, without a byte ({@link ListenerStats#refused()}). Stalled
     * carriers hold at most half of it (rounded down); a further stall is closed at once
     * ({@link AdmissionStats#stallOverflow()}).
     */
    public OptionalInt maxPending() { return maxPending == NO_MAX_PENDING ? OptionalInt.empty() : OptionalInt.of(maxPending); }
    /**
     * Carriers of one source (as {@link ListenerLimits#sourcePrefixV4()} and {@link ListenerLimits#sourcePrefixV6()}
     * aggregate it) before a session, over the same stages as {@link #maxPending()}; default 8.
     */
    public int maxPendingPerSource() { return maxPendingPerSource; }
    /** Suspended session bound; zero permits none. */
    public int maxSuspended() { return maxSuspended; }
    /** How long a new carrier may take to send its first record; default {@link ListenerLimits#DEFAULT_FIRST_RECORD_TIMEOUT}. */
    public Duration firstRecordTimeout() { return firstRecordTimeout; }
    /**
     * The bound of each handshake of an inbound carrier: its outer handshake and a secure carrier's, both from its
     * arrival, a split half's wait for its partner, and a new session's parameter exchange, from the moment the
     * carrier could carry its first record; default {@link ZmuxConfig#DEFAULT_HANDSHAKE_TIMEOUT}, empty
     * ({@link Builder#noHandshakeTimeout()}) is none. {@link io.zmux.Timeouts#handshakeTimeout()} bounds outgoing sessions only.
     */
    public Optional<Duration> handshakeTimeout() { return Optional.ofNullable(handshakeTimeout); }
    /**
     * How long a join may take that names a session whose parameters went out but which {@link ZmuxListener#accept()}
     * cannot return yet, from its first record to its end; default {@link ZmuxConfig#DEFAULT_JOIN_TIMEOUT}. A join of
     * a published session takes that session's {@link io.zmux.Timeouts#joinTimeout()}.
     */
    public Duration pendingJoinTimeout() { return pendingJoinTimeout; }

    /**
     * Physical bytes a session can add to its receive-window reservation above the amount reserved
     * at bootstrap. Zero (the default) uses a quarter of the current listener budget, or unlimited
     * growth with an unlimited budget. A negative value removes the per-session cap. The shared
     * budget still applies. Changes affect new reservations for existing sessions as well.
     */
    public long sessionReceiveGrowthLimit() { return sessionReceiveGrowthLimit; }

    /**
     * The leading bits of an IPv4 source address that name its client, 0 to 32; empty: {@link
     * #DEFAULT_SOURCE_PREFIX_V4} (32, the address on its own). An IPv4-mapped IPv6 address counts
     * as IPv4, the port is ignored, and 0 counts every IPv4 source as one. This is the one
     * aggregation of everything the listener keeps per source: the {@link #maxPendingPerSource()}
     * slots, the count of a source's stalled carriers and the stall duration. A shorter prefix
     * groups more clients into one share, which tightens the bound against one network and also
     * lets its clients crowd each other out; the defaults suit public listeners. After {@link
     * ZmuxListener#setLimits}, new carriers count under the new prefix at once, while a carrier
     * already held keeps the source it was counted under until it leaves.
     */
    public OptionalInt sourcePrefixV4() { return sourcePrefixV4 == UNSET_PREFIX ? OptionalInt.empty() : OptionalInt.of(sourcePrefixV4); }
    /** The leading bits of an IPv6 source address that name its client, 0 to 128; empty: {@link #DEFAULT_SOURCE_PREFIX_V6} (64). As {@link #sourcePrefixV4()}. */
    public OptionalInt sourcePrefixV6() { return sourcePrefixV6 == UNSET_PREFIX ? OptionalInt.empty() : OptionalInt.of(sourcePrefixV6); }

    @Override
    public boolean equals(Object o) {
        return o instanceof ListenerLimits l && maxPending == l.maxPending && maxPendingPerSource == l.maxPendingPerSource
                && maxSuspended == l.maxSuspended
                && firstRecordTimeout.equals(l.firstRecordTimeout)
                && Objects.equals(handshakeTimeout, l.handshakeTimeout) && pendingJoinTimeout.equals(l.pendingJoinTimeout)
                && sessionReceiveGrowthLimit == l.sessionReceiveGrowthLimit
                && sourcePrefixV4 == l.sourcePrefixV4 && sourcePrefixV6 == l.sourcePrefixV6;
    }

    @Override
    public int hashCode() { return Objects.hash(maxPending, maxPendingPerSource, maxSuspended, firstRecordTimeout, handshakeTimeout, pendingJoinTimeout, sessionReceiveGrowthLimit, sourcePrefixV4, sourcePrefixV6); }

    @Override
    public String toString() {
        return "ListenerLimits[maxPending=" + (maxPending == NO_MAX_PENDING ? "unlimited" : maxPending) + ", maxPendingPerSource=" + maxPendingPerSource
                + ", maxSuspended=" + maxSuspended + ", firstRecordTimeout=" + firstRecordTimeout
                + ", handshakeTimeout=" + (handshakeTimeout == null ? "none" : handshakeTimeout) + ", pendingJoinTimeout=" + pendingJoinTimeout
                + ", sessionReceiveGrowthLimit=" + sessionReceiveGrowthLimit
                + ", sourcePrefixV4=" + (sourcePrefixV4 == UNSET_PREFIX ? "default" : sourcePrefixV4)
                + ", sourcePrefixV6=" + (sourcePrefixV6 == UNSET_PREFIX ? "default" : sourcePrefixV6) + "]";
    }

    /** Builds {@link ListenerLimits}; every setter validates its value, the only validation of these bounds. */
    public static final class Builder {
        private int maxPending = 1024;
        private int maxPendingPerSource = 8;
        private int maxSuspended = 1024;
        private Duration firstRecordTimeout = ListenerLimits.DEFAULT_FIRST_RECORD_TIMEOUT;
        private Duration handshakeTimeout = ZmuxConfig.DEFAULT_HANDSHAKE_TIMEOUT, pendingJoinTimeout = ZmuxConfig.DEFAULT_JOIN_TIMEOUT;
        private long sessionReceiveGrowthLimit;
        private int sourcePrefixV4 = UNSET_PREFIX, sourcePrefixV6 = UNSET_PREFIX;

        private Builder() {}

        /** The bound of the listener's carriers before a session ({@link ListenerLimits#maxPending()}), default 1024; at least 1. */
        public Builder maxPending(int n) {
            if (n < 1) throw ZmuxConfig.invalid("listener.limits.maxPending", n, "at least 1");
            maxPending = n; return this;
        }

        /** No bound of the listener's carriers before a session; the per-source bound still applies. */
        public Builder noMaxPending() { maxPending = NO_MAX_PENDING; return this; }

        /** Carriers of one source before a session, default 8; at least 2. */
        public Builder maxPendingPerSource(int n) {
            if (n < 2) throw ZmuxConfig.invalid("listener.limits.maxPendingPerSource", n, "at least 2");
            maxPendingPerSource = n; return this;
        }

        /** The suspended session bound, default 1024; zero permits none. */
        public Builder maxSuspended(int n) {
            if (n < 0) throw ZmuxConfig.invalid("listener.limits.maxSuspended", n, "at least 0");
            maxSuspended = n; return this;
        }

        /** How long a new carrier may take to send its first record, default {@link ListenerLimits#DEFAULT_FIRST_RECORD_TIMEOUT}; positive. */
        public Builder firstRecordTimeout(Duration d) {
            if (d.isNegative() || d.isZero()) throw ZmuxConfig.invalid("listener.limits.firstRecordTimeout", d, "a positive duration");
            firstRecordTimeout = d; return this;
        }

        /** The inbound handshake timeout ({@link ListenerLimits#handshakeTimeout()}), default {@link ZmuxConfig#DEFAULT_HANDSHAKE_TIMEOUT}; positive. */
        public Builder handshakeTimeout(Duration d) {
            if (d.isNegative() || d.isZero()) throw ZmuxConfig.invalid("listener.limits.handshakeTimeout", d, "a positive duration");
            handshakeTimeout = d; return this;
        }

        /** No inbound handshake timeout. */
        public Builder noHandshakeTimeout() { handshakeTimeout = null; return this; }

        /**
         * The bound of a join to a session not published yet ({@link ListenerLimits#pendingJoinTimeout()}), default
         * {@link ZmuxConfig#DEFAULT_JOIN_TIMEOUT}; positive, at most {@link ZmuxConfig#MAX_JOIN_TIMEOUT}.
         */
        public Builder pendingJoinTimeout(Duration d) {
            if (d.isNegative() || d.isZero()) throw ZmuxConfig.invalid("listener.limits.pendingJoinTimeout", d, "a positive duration");
            if (d.compareTo(ZmuxConfig.MAX_JOIN_TIMEOUT) > 0) throw ZmuxConfig.invalid("listener.limits.pendingJoinTimeout", d, "a positive duration up to " + ZmuxConfig.MAX_JOIN_TIMEOUT);
            pendingJoinTimeout = d; return this;
        }

        /** The per-session limit on additional receive-window backing ({@link ListenerLimits#sessionReceiveGrowthLimit()}). */
        public Builder sessionReceiveGrowthLimit(long bytes) { sessionReceiveGrowthLimit = bytes; return this; }

        /** The IPv4 source prefix ({@link ListenerLimits#sourcePrefixV4()}), unset by default (32); from 0 to 32. */
        public Builder sourcePrefixV4(int bits) {
            if (bits < 0 || bits > 32) throw ZmuxConfig.invalid("listener.limits.sourcePrefixV4", bits, "0..32");
            sourcePrefixV4 = bits; return this;
        }

        /** The IPv6 source prefix ({@link ListenerLimits#sourcePrefixV6()}), unset by default (64); from 0 to 128. */
        public Builder sourcePrefixV6(int bits) {
            if (bits < 0 || bits > 128) throw ZmuxConfig.invalid("listener.limits.sourcePrefixV6", bits, "0..128");
            sourcePrefixV6 = bits; return this;
        }

        public ListenerLimits build() { return new ListenerLimits(this); }
    }
}
