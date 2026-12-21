package io.zmux;

import java.util.List;
import java.util.Objects;

/** Immutable runtime settings for a session. */
public final class RuntimeConfig {
    final List<String> protocols;
    final EventLoops eventLoops;
    final ClockDomain clockDomain;
    final AccountingPolicy accounting;

    private RuntimeConfig(Builder b) {
        protocols = b.protocols;
        eventLoops = b.eventLoops;
        clockDomain = b.clockDomain;
        accounting = b.accounting;
    }

    /** The session's resolved monotonic clock domain. */
    public ClockDomain clockDomain() { return clockDomain == null ? ClockDomain.system() : clockDomain; }

    /** The ALPN identifiers, in preference order. */
    public List<String> protocols() {
        return protocols;
    }

    public EventLoops eventLoops() {
        return eventLoops;
    }

    /** Throws when the event loops no longer take carriers. */
    void checkOpen() { eventLoops.group().checkOpen(); }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.protocols = protocols;
        b.eventLoops = eventLoops;
        b.clockDomain = clockDomain;
        b.accounting = accounting;
        return b;
    }

    /** Builds immutable {@link RuntimeConfig} values. */
    public static final class Builder {
        private List<String> protocols = List.of(ZmuxConfig.DEFAULT_ALPN);
        private EventLoops eventLoops = EventLoops.shared();
        private ClockDomain clockDomain;
        private AccountingPolicy accounting = AccountingPolicy.OFF;

        private Builder() {}

        public Builder accounting(AccountingPolicy policy) {
            accounting = java.util.Objects.requireNonNull(policy);
            return this;
        }

        /** Uses the supplied time base for the session's protocol and controller timers and its listener's deadlines. */
        public Builder clockDomain(ClockDomain domain) {
            clockDomain = java.util.Objects.requireNonNull(domain);
            return this;
        }

        /** The ALPN identifiers in preference order (default qmux-02). */
        public Builder protocols(List<String> ids) {
            if (ids.isEmpty()) throw new IllegalArgumentException("runtime.protocols has 0 entries. Supply at least one ALPN identifier.");
            protocols = List.copyOf(ids);
            return this;
        }

        public Builder eventLoops(EventLoops loops) { eventLoops = Objects.requireNonNull(loops); return this; }

        public RuntimeConfig build() { return new RuntimeConfig(this); }
    }
}
