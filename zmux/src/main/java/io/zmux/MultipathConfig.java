package io.zmux;

import io.zmux.control.SessionController;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * Immutable multipath settings for a session.
 *
 * <p>To accept authenticated joins or resume a suspended session, start the server on a
 * {@link ZmuxListener} configured with these settings. Match the first carrier's
 * authentication on both peers. A configured {@link PipeAuth} can use a pre-shared key,
 * an exporter from an end-to-end TLS handshake, or both. A secure first carrier supplies
 * its own join secret through Establish. When using a deferred key, set it through
 * {@link ZmuxSession.Security#setJoinSecret(byte[])}. Declare the first carrier end to end
 * only after verifying its peer. Pending authentication is reported by
 * {@link JoinPendingException}. A configuration that requires join keys but lacks a
 * secret source fails before sending data.
 *
 * <p>When the last carrier disappears, a session configured with a resume timeout can
 * wait for an authenticated replacement. Watch for {@link SessionEvent.SessionSuspended}
 * and {@link SessionEvent.SessionResumed}. Use one recovery owner per session. Either dial
 * and call {@link ZmuxSession#addPipe} within the resume window, or register replacement
 * routes with a {@link io.zmux.control.SessionController}. The listener holds the suspended
 * session while it waits for a join.
 */
public final class MultipathConfig {
    final long maxLanes;
    final int joinEarlyHello;
    final PipeAuth pipeAuth;
    final Duration resumeTimeout;
    final SessionPolicy policy;

    private MultipathConfig(Builder b) {
        maxLanes = b.maxLanes;
        joinEarlyHello = b.joinEarlyHello;
        pipeAuth = b.pipeAuth;
        resumeTimeout = b.resumeTimeout;
        policy = b.policy.limits(b.limits.build()).build();
    }

    /** Lanes accepted on each inbound pipe; 1: none. */
    public long maxLanes() { return maxLanes; }

    /** The secret sources of joins; empty: none (a secure first pipe is its own source). */
    public Optional<PipeAuth> pipeAuth() { return Optional.ofNullable(pipeAuth); }

    /** The size of a Hello's first batch while no other pipe is usable; empty: off. */
    public OptionalInt joinEarlyHello() { return joinEarlyHello == 0 ? OptionalInt.empty() : OptionalInt.of(joinEarlyHello); }

    /** The resume grace period; empty: resume off. */
    public Optional<Duration> resumeTimeout() { return Optional.ofNullable(resumeTimeout); }

    public long revision() { return policy.revision(); }
    public AuthorizeJoin authorizeJoin() { return policy.authorizeJoin(); }
    public Duration stabilityHold() { return policy.stabilityHold(); }
    public java.util.Map<String, Directions> topology() { return policy.topology(); }
    public int steadyAttachments() { return policy.limits().steadyAttachments(); }
    public int joinHeadroom() { return policy.limits().joinHeadroom(); }
    public int localCarriers() { return policy.limits().localCarriers(); }
    public int pendingPeerJoins() { return policy.limits().pendingPeerJoins(); }
    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.maxLanes = maxLanes;
        b.joinEarlyHello = joinEarlyHello;
        b.pipeAuth = pipeAuth;
        b.resumeTimeout = resumeTimeout;
        b.policy = policy.toBuilder();
        b.limits = policy.limits().toBuilder();
        return b;
    }

    /** Builds immutable {@link MultipathConfig} values. */
    public static final class Builder {
        private long maxLanes = ZmuxConfig.DEFAULT_MAX_LANES;
        private int joinEarlyHello = ZmuxConfig.DEFAULT_JOIN_EARLY_HELLO;
        private PipeAuth pipeAuth;
        private Duration resumeTimeout;
        private SessionPolicy.Builder policy = SessionPolicy.builder();
        private CapacityLimits.Builder limits = CapacityLimits.builder();

        private Builder() {}

        /** The size of a Hello's first batch while no other pipe is usable, default 8 KiB, at least 1. */
        public Builder joinEarlyHello(int bytes) {
            if (bytes < 1) throw ZmuxConfig.invalid("multipath.joinEarlyHello", bytes, "at least 1");
            joinEarlyHello = bytes; return this;
        }

        /** No first batch in a Hello. */
        public Builder noJoinEarlyHello() { joinEarlyHello = 0; return this; }

        /** Lanes accepted on each inbound pipe, default 258, at least 1; 1: no lanes toward this endpoint. */
        public Builder maxLanes(long n) {
            if (n < 1) throw ZmuxConfig.invalid("multipath.maxLanes", n, "at least 1");
            maxLanes = n; return this;
        }

        /**
         * The secret sources of joins. Multipath and resume need one, unless the first pipe is on
         * the secure carrier, whose Establish is the source: then a pre-shared key or the exporter
         * here is rejected when the session starts, and {@link PipeAuth.Builder#endToEnd(boolean)} alone is
         * accepted without effect. Null (the default): none.
         */
        public Builder pipeAuth(PipeAuth auth) { pipeAuth = auth; return this; }

        /**
         * Enables resume with this grace period, at least 1 ms (sent in milliseconds, a fraction
         * rounded up); not calling it leaves resume off. Resume needs a secret source and, for a
         * server, a listener. A client can recover through a {@link SessionController}.
         */
        public Builder resumeTimeout(Duration d) {
            resumeTimeout = Liveness.atLeast(d, Duration.ofMillis(1), "multipath.resumeTimeout"); return this;
        }

        public Builder revision(long value) { policy.revision(value); return this; }
        public Builder authorizeJoin(AuthorizeJoin value) { policy.initialAuthorizer(value); return this; }
        public Builder stabilityHold(Duration value) { policy.stabilityHold(value); return this; }
        public Builder topology(java.util.Map<String, Directions> value) { policy.topology(value); return this; }
        public Builder steadyAttachments(int value) { limits.steadyAttachments(value); return this; }
        public Builder joinHeadroom(int value) { limits.joinHeadroom(value); return this; }
        public Builder localCarriers(int value) { limits.localCarriers(value); return this; }
        public Builder pendingPeerJoins(int value) { limits.pendingPeerJoins(value); return this; }
        public MultipathConfig build() { return new MultipathConfig(this); }
    }
}
