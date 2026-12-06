package io.zmux;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * The bounds of a {@link ZmuxListener} that {@link ZmuxListener#setLimits} changes while it runs,
 * immutable; {@link #defaults()} or {@link #builder()}. Each value means what the {@link
 * ListenerConfig} accessor of the same name means; {@link ListenerConfig#limits()} gives the
 * initial values, the listener holds the live ones ({@link ZmuxListener#limits()}).
 *
 * <p>The other settings of a {@link ListenerConfig} are fixed for the listener's life: the
 * backlog (the capacity of the accept queue), the instance ID, the callbacks and the session configuration, whose handshake
 * timeout bounds the carriers. The
 * bounds of a session itself are its {@link ZmuxConfig}: {@link ListenerConfig.SessionConfigs},
 * called for every new session, returns the one current at the time; an established session keeps
 * the configuration it started with.
 */
public final class ListenerLimits {
    /** {@link #maxPending()} unlimited. */
    private static final int NO_MAX_PENDING = -1;
    /** {@link #memoryBudget()} unlimited. */
    private static final long NO_BUDGET = -1;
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
    private final Duration firstRecordTimeout;
    private final long memoryBudget; // NO_BUDGET: unlimited
    private final int sourcePrefixV4, sourcePrefixV6; // UNSET_PREFIX: the default

    private ListenerLimits(Builder b) {
        maxPending = b.maxPending; maxPendingPerSource = b.maxPendingPerSource;
        maxSuspended = b.maxSuspended; firstRecordTimeout = b.firstRecordTimeout; memoryBudget = b.memoryBudget;
        sourcePrefixV4 = b.sourcePrefixV4; sourcePrefixV6 = b.sourcePrefixV6;
    }

    public static ListenerLimits defaults() { return DEFAULTS; }

    public static Builder builder() { return new Builder(); }

    /** A builder starting from these limits. */
    public Builder toBuilder() {
        Builder b = new Builder();
        b.maxPending = maxPending; b.maxPendingPerSource = maxPendingPerSource;
        b.maxSuspended = maxSuspended; b.firstRecordTimeout = firstRecordTimeout; b.memoryBudget = memoryBudget;
        b.sourcePrefixV4 = sourcePrefixV4; b.sourcePrefixV6 = sourcePrefixV6;
        return b;
    }

    /** These limits with an unset source prefix filled in with its default length. */
    ListenerLimits withDefaultPrefixes() {
        if (sourcePrefixV4 != UNSET_PREFIX && sourcePrefixV6 != UNSET_PREFIX) return this;
        return toBuilder().sourcePrefixV4(sourcePrefixV4().orElse(DEFAULT_SOURCE_PREFIX_V4))
                .sourcePrefixV6(sourcePrefixV6().orElse(DEFAULT_SOURCE_PREFIX_V6)).build();
    }

    /** {@link ListenerConfig#maxPending()}; empty: unlimited. */
    public OptionalInt maxPending() { return maxPending == NO_MAX_PENDING ? OptionalInt.empty() : OptionalInt.of(maxPending); }
    /** {@link ListenerConfig#maxPendingPerSource()}. */
    public int maxPendingPerSource() { return maxPendingPerSource; }
    /** {@link ListenerConfig#maxSuspended()}. */
    public int maxSuspended() { return maxSuspended; }
    /** {@link ListenerConfig#firstRecordTimeout()}. */
    public Duration firstRecordTimeout() { return firstRecordTimeout; }
    /** {@link ListenerConfig#memoryBudget()}; empty: unlimited. */
    public OptionalLong memoryBudget() { return memoryBudget == NO_BUDGET ? OptionalLong.empty() : OptionalLong.of(memoryBudget); }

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
                && firstRecordTimeout.equals(l.firstRecordTimeout) && memoryBudget == l.memoryBudget
                && sourcePrefixV4 == l.sourcePrefixV4 && sourcePrefixV6 == l.sourcePrefixV6;
    }

    @Override
    public int hashCode() { return Objects.hash(maxPending, maxPendingPerSource, maxSuspended, firstRecordTimeout, memoryBudget, sourcePrefixV4, sourcePrefixV6); }

    @Override
    public String toString() {
        return "ListenerLimits[maxPending=" + (maxPending == NO_MAX_PENDING ? "unlimited" : maxPending) + ", maxPendingPerSource=" + maxPendingPerSource
                + ", maxSuspended=" + maxSuspended + ", firstRecordTimeout=" + firstRecordTimeout
                + ", memoryBudget=" + (memoryBudget == NO_BUDGET ? "unlimited" : memoryBudget)
                + ", sourcePrefixV4=" + (sourcePrefixV4 == UNSET_PREFIX ? "default" : sourcePrefixV4)
                + ", sourcePrefixV6=" + (sourcePrefixV6 == UNSET_PREFIX ? "default" : sourcePrefixV6) + "]";
    }

    /** Builds {@link ListenerLimits}; every setter validates its value, the only validation of these bounds. */
    public static final class Builder {
        private int maxPending = 1024;
        private int maxPendingPerSource = 8;
        private int maxSuspended = 1024;
        private Duration firstRecordTimeout = ListenerConfig.DEFAULT_FIRST_RECORD_TIMEOUT;
        private long memoryBudget = 1L << 30;
        private int sourcePrefixV4 = UNSET_PREFIX, sourcePrefixV6 = UNSET_PREFIX;

        private Builder() {}

        /** The bound of the listener's carriers before a session ({@link ListenerConfig#maxPending()}), default 1024; at least 1. */
        public Builder maxPending(int n) {
            if (n < 1) throw new IllegalArgumentException("maxPending below 1");
            maxPending = n; return this;
        }

        /** No bound of the listener's carriers before a session; the per-source bound still applies. */
        public Builder noMaxPending() { maxPending = NO_MAX_PENDING; return this; }

        /** Carriers of one source before a session, default 8; at least 2. */
        public Builder maxPendingPerSource(int n) {
            if (n < 2) throw new IllegalArgumentException("maxPendingPerSource below 2");
            maxPendingPerSource = n; return this;
        }

        /** The suspended session bound, default 1024; zero permits none. */
        public Builder maxSuspended(int n) {
            if (n < 0) throw new IllegalArgumentException("negative maxSuspended");
            maxSuspended = n; return this;
        }

        /** How long a new carrier may take to send its first record, default {@link ListenerConfig#DEFAULT_FIRST_RECORD_TIMEOUT}; positive. */
        public Builder firstRecordTimeout(Duration d) {
            if (d.isNegative() || d.isZero()) throw new IllegalArgumentException("firstRecordTimeout must be positive");
            firstRecordTimeout = d; return this;
        }

        /** The listener's memory budget ({@link ListenerConfig#memoryBudget()}), default 1 GiB; not negative. */
        public Builder memoryBudget(long n) {
            if (n < 0) throw new IllegalArgumentException("negative memoryBudget");
            memoryBudget = n; return this;
        }

        /** An unlimited memory budget. */
        public Builder noMemoryBudget() { memoryBudget = NO_BUDGET; return this; }

        /** The IPv4 source prefix ({@link ListenerLimits#sourcePrefixV4()}), unset by default (32); from 0 to 32. */
        public Builder sourcePrefixV4(int bits) {
            if (bits < 0 || bits > 32) throw new IllegalArgumentException("sourcePrefixV4 outside 0 to 32");
            sourcePrefixV4 = bits; return this;
        }

        /** The IPv6 source prefix ({@link ListenerLimits#sourcePrefixV6()}), unset by default (64); from 0 to 128. */
        public Builder sourcePrefixV6(int bits) {
            if (bits < 0 || bits > 128) throw new IllegalArgumentException("sourcePrefixV6 outside 0 to 128");
            sourcePrefixV6 = bits; return this;
        }

        public ListenerLimits build() { return new ListenerLimits(this); }
    }
}
