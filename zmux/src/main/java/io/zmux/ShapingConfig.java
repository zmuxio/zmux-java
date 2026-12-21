package io.zmux;

import java.util.Objects;

/** Immutable shaping settings for a session. */
public final class ShapingConfig {
    final io.zmux.shaping.ShapingLimits limits;
    final java.util.function.Supplier<io.zmux.shaping.ShapingBudget> budget;
    final io.zmux.shaping.ShaperFactory shaper;
    final io.zmux.carrier.HandshakeShaper handshakeShaper;

    private ShapingConfig(Builder b) {
        limits = b.limits;
        budget = b.budget;
        shaper = b.shaper;
        handshakeShaper = b.handshakeShaper;
    }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.limits = limits;
        b.budget = budget;
        b.shaper = shaper;
        b.handshakeShaper = handshakeShaper;
        return b;
    }

    /** Builds immutable {@link ShapingConfig} values. */
    public static final class Builder {
        private io.zmux.shaping.ShapingLimits limits = io.zmux.shaping.ShapingLimits.defaults();
        private java.util.function.Supplier<io.zmux.shaping.ShapingBudget> budget;
        private io.zmux.shaping.ShaperFactory shaper;
        private io.zmux.carrier.HandshakeShaper handshakeShaper;

        private Builder() {}

        /** Plans the Hello, Reply and Confirm of this session's joins; null: none. */
        public Builder handshakeShaper(io.zmux.carrier.HandshakeShaper shaper) { handshakeShaper = shaper; return this; }

        /** The application's bounds on shaping (default: {@link io.zmux.shaping.ShapingLimits#defaults()}). */
        public Builder limits(io.zmux.shaping.ShapingLimits limits) { this.limits = Objects.requireNonNull(limits); return this; }

        /**
         * Gives the direction's shaping budget once per session. With no supplier, an enabled shaper uses its
         * {@link io.zmux.shaping.ShaperFactory#budget} for the direction the session's role sends (a client up, a
         * server down), else Lightweight with no cover account. The budget cannot widen {@link #limits}. A supplier must return a budget.
         */
        public Builder budget(java.util.function.Supplier<io.zmux.shaping.ShapingBudget> budget) { this.budget = budget; return this; }

        /**
         * The shaper factory every session of this configuration starts with, so that each
         * outbound pipe, including those of listener-accepted sessions and joined pipes, is
         * shaped from its first record; the factory is called once per pipe when the pipe sends
         * its first record. {@link ZmuxSession.Shaping#setShaper} replaces it. Null (the default): none.
         */
        public Builder shaper(io.zmux.shaping.ShaperFactory factory) { shaper = factory; return this; }

        public ShapingConfig build() { return new ShapingConfig(this); }
    }
}
