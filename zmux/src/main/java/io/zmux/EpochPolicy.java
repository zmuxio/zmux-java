package io.zmux;

import io.zmux.internal.core.CoreConfig;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;

/** Immutable epoch rotation settings for a session. */
public final class EpochPolicy {
    final Duration period;
    final long joins;
    final boolean afterFirstPipe;
    final boolean afterResume;

    private EpochPolicy(Builder b) {
        period = b.period;
        joins = b.joins;
        afterFirstPipe = b.afterFirstPipe;
        afterResume = b.afterResume;
    }

    /** The time in Stable after which a multipath session advances its epoch; empty: never by time. */
    public Optional<Duration> period() { return Optional.ofNullable(period); }

    /** The joins in one epoch after which a multipath session advances it; empty: never by count. */
    public OptionalLong joins() { return joins < 0 ? OptionalLong.empty() : OptionalLong.of(joins); }

    /** Whether a session whose secret comes from a TLS exporter or a pre-shared key advances once when its first Sealed or Bound pipe exists. */
    public boolean afterFirstPipe() { return afterFirstPipe; }

    /** Whether a multipath session advances once after leaving a suspension, back in Stable. */
    public boolean afterResume() { return afterResume; }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var builder = new Builder();
        builder.period = period;
        builder.joins = joins;
        builder.afterFirstPipe = afterFirstPipe;
        builder.afterResume = afterResume;
        return builder;
    }

    /** Builds immutable {@link EpochPolicy} values. */
    public static final class Builder {
        private Duration period = Duration.ofNanos(CoreConfig.Epochs.DEFAULT.period());
        private long joins = CoreConfig.Epochs.DEFAULT.joins();
        private boolean afterFirstPipe = true;
        private boolean afterResume = true;

        private Builder() {}

        /**
         * The time in Stable after which a multipath session advances its epoch (see
         * {@link ZmuxSession.Security#advanceEpoch}), positive, default one hour. A carrier then lives at
         * most twice as long before a new join replaces it.
         */
        public Builder period(Duration d) { period = ZmuxConfig.positive(d, "period"); return this; }

        /** No epoch advance by time. */
        public Builder noPeriod() { period = null; return this; }

        /** The joins in one epoch after which a multipath session advances it, at least 1, default 65536. */
        public Builder joins(long n) {
            if (n < 1) throw new IllegalArgumentException("joins below 1");
            joins = n; return this;
        }

        /** No epoch advance by the count of joins. */
        public Builder noJoins() { joins = -1; return this; }

        /**
         * Whether a session whose secret comes from a TLS exporter or a pre-shared key, rather than from
         * an Establish on its first pipe, advances its epoch once as soon as its first Sealed or Bound
         * pipe exists; true (the default).
         */
        public Builder afterFirstPipe(boolean on) {
            afterFirstPipe = on; return this;
        }

        /** Whether a multipath session advances its epoch once after leaving a suspension, back in Stable; true (the default). */
        public Builder afterResume(boolean on) {
            afterResume = on; return this;
        }

        public EpochPolicy build() { return new EpochPolicy(this); }
    }
}
