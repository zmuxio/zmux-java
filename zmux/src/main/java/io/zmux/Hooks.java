package io.zmux;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/** Immutable hooks settings for a session. */
public final class Hooks {
    final Tracer tracer;
    final java.util.function.LongPredicate allowWindowGrowth;
    final BeforeActive beforeActive;
    final Duration beforeActiveTimeout;
    final InboundJoinHook inboundJoin;
    final LogSink logger;

    private Hooks(Builder b) {
        tracer = b.tracer;
        allowWindowGrowth = b.allowWindowGrowth;
        beforeActive = b.beforeActive;
        beforeActiveTimeout = b.beforeActiveTimeout;
        inboundJoin = b.inboundJoin;
        logger = b.logger;
    }

    /** The acceptor's activation hook; empty: none. */
    public Optional<BeforeActive> beforeActive() { return Optional.ofNullable(beforeActive); }

    /** The bound of one activation call; empty: unbounded. */
    public Optional<Duration> beforeActiveTimeout() { return Optional.ofNullable(beforeActiveTimeout); }

    /** The receiver of inbound Join results; empty: none. */
    public Optional<InboundJoinHook> inboundJoin() { return Optional.ofNullable(inboundJoin); }

    /** The logger of warnings the application would otherwise not see; empty: nothing is logged. */
    public Optional<LogSink> logger() { return Optional.ofNullable(logger); }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.tracer = tracer;
        b.allowWindowGrowth = allowWindowGrowth;
        b.beforeActive = beforeActive;
        b.beforeActiveTimeout = beforeActiveTimeout;
        b.inboundJoin = inboundJoin;
        b.logger = logger;
        return b;
    }

    /** Builds immutable {@link Hooks} values. */
    public static final class Builder {
        private Tracer tracer;
        private java.util.function.LongPredicate allowWindowGrowth;
        private BeforeActive beforeActive;
        private Duration beforeActiveTimeout = ZmuxConfig.DEFAULT_BEFORE_ACTIVE_TIMEOUT;
        private InboundJoinHook inboundJoin;
        private LogSink logger;

        private Builder() {}

        /** The acceptor's activation hook (see {@link BeforeActive}); null (the default): none, no hold. */
        public Builder beforeActive(BeforeActive hook) { beforeActive = hook; return this; }

        /**
         * Bounds one {@link BeforeActive} call: its cancellation fires when the bound passes, and the pipe still
         * waits for the return. Zero selects {@link ZmuxConfig#DEFAULT_BEFORE_ACTIVE_TIMEOUT}; a negative duration is unbounded.
         */
        public Builder beforeActiveTimeout(Duration d) {
            Objects.requireNonNull(d, "beforeActiveTimeout");
            beforeActiveTimeout = d.isNegative() ? null : d.isZero() ? ZmuxConfig.DEFAULT_BEFORE_ACTIVE_TIMEOUT : d;
            return this;
        }

        /** Receives the terminal result of each authorized inbound Join; null (the default): none. */
        public Builder inboundJoin(InboundJoinHook hook) { inboundJoin = hook; return this; }

        /**
         * The logger of what the application would otherwise not see: the removal of the last
         * pipe of a direction while streams are open, a resumable session suspending with nothing
         * to supply a carrier, and failures inside host callbacks that zmux contains. It is called
         * outside every lock and must not block. Null (the default): nothing is logged.
         */
        public Builder logger(LogSink l) { logger = l; return this; }

        /**
         * The event hook: ordered asynchronous notifications naming the session. Each session's backlog holds
         * 256 events, fixed; see {@link Tracer}.
         */
        public Builder tracer(Tracer t) {
            tracer = t; return this;
        }

        /** Called off-loop with the proposed connection-window increase in bytes. */
        public Builder allowConnectionWindowIncrease(java.util.function.LongPredicate predicate) {
            allowWindowGrowth = predicate; return this;
        }

        public Hooks build() { return new Hooks(this); }
    }
}
