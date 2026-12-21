package io.zmux;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/** Immutable timeouts settings for a session. */
public final class Timeouts {
    final Duration handshakeTimeout;
    final Duration maxIdleTimeout;
    final boolean handshakeTimeoutSet;
    final Duration joinTimeout;

    private Timeouts(Builder b) {
        handshakeTimeout = b.handshakeTimeout;
        maxIdleTimeout = b.maxIdleTimeout;
        handshakeTimeoutSet = b.handshakeTimeoutSet;
        joinTimeout = b.joinTimeout;
    }

    /** The handshake timeout of outgoing sessions; empty: none. {@link ListenerLimits#handshakeTimeout()} bounds inbound ones. */
    public Optional<Duration> handshakeTimeout() { return Optional.ofNullable(handshakeTimeout); }

    /** The advertised idle timeout; empty: none. */
    public Optional<Duration> maxIdleTimeout() { return Optional.ofNullable(maxIdleTimeout); }

    /** The deadline of every join and of {@link ZmuxSession#addPipe} (independent of the handshake timeout). */
    public Duration joinTimeout() { return joinTimeout; }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.handshakeTimeout = handshakeTimeout;
        b.maxIdleTimeout = maxIdleTimeout;
        b.handshakeTimeoutSet = handshakeTimeoutSet;
        b.joinTimeout = joinTimeout;
        return b;
    }

    /** Builds immutable {@link Timeouts} values. */
    public static final class Builder {
        private Duration handshakeTimeout = ZmuxConfig.DEFAULT_HANDSHAKE_TIMEOUT;
        private Duration maxIdleTimeout = ZmuxConfig.DEFAULT_MAX_IDLE_TIMEOUT;
        private boolean handshakeTimeoutSet;
        private Duration joinTimeout = ZmuxConfig.DEFAULT_JOIN_TIMEOUT;

        private Builder() {}

        /**
         * How long an outgoing session may take to establish, default 10 s, any non-negative duration. A configuration
         * a listener accepts sessions with leaves it unset: {@link ListenerLimits#handshakeTimeout()} bounds those.
         */
        public Builder handshakeTimeout(Duration d) {
            handshakeTimeout = ZmuxConfig.nonNegative(d, "timeouts.handshakeTimeout"); handshakeTimeoutSet = true; return this;
        }

        /** No handshake timeout of outgoing sessions; a listener's configuration leaves this unset too. */
        public Builder noHandshakeTimeout() { handshakeTimeout = null; handshakeTimeoutSet = true; return this; }

        /**
         * The advertised idle timeout, default 30 s, at least 1 ms (the unit of the transport
         * parameter, a fraction rounded up).
         */
        public Builder maxIdleTimeout(Duration d) { maxIdleTimeout = Liveness.atLeast(d, Duration.ofMillis(1), "timeouts.maxIdleTimeout"); return this; }

        /** No idle timeout; none is announced. */
        public Builder noMaxIdleTimeout() { maxIdleTimeout = null; return this; }

        /**
         * The deadline of every join, of a lane's confirmation and of {@link ZmuxSession#addPipe},
         * default 10 s, a positive duration of at most the maximum join deadline of 60 s, on
         * which the retention of session epochs rests; there is no setting without one. It is
         * independent of the handshake timeout, which bounds establishment only.
         */
        public Builder joinTimeout(Duration d) {
            if (Objects.requireNonNull(d, "joinTimeout").isNegative() || d.isZero()) throw ZmuxConfig.invalid("timeouts.joinTimeout", d, "a positive duration");
            if (d.compareTo(ZmuxConfig.MAX_JOIN_TIMEOUT) > 0) throw ZmuxConfig.invalid("timeouts.joinTimeout", d, "a positive duration up to " + ZmuxConfig.MAX_JOIN_TIMEOUT);
            joinTimeout = d; return this;
        }

        public Timeouts build() { return new Timeouts(this); }
    }
}
