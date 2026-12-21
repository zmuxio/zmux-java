package io.zmux;

import io.zmux.internal.core.CoreConfig;
import java.time.Duration;
import java.util.OptionalLong;

/**
 * Immutable windows settings for a session.
 *
 * <p>The session send buffer bounds queued, unsent stream data across sending directions.
 * Lowering a limit preserves writes already accepted. Handing bytes to a pipe frees queue
 * space while the backing remains charged until it is released. The session statistics
 * distinguish unsent bytes from bytes retained for acknowledgement.
 */
public final class Windows {
    final long initialStreamReceiveWindow;
    final long initialConnectionReceiveWindow;
    final long maxStreamReceiveWindow;
    final long maxConnectionReceiveWindow;
    final Duration latencyBudget;
    final long sendBuffer;

    private Windows(Builder b) {
        initialStreamReceiveWindow = b.initialStreamReceiveWindow;
        initialConnectionReceiveWindow = b.initialConnectionReceiveWindow;
        maxStreamReceiveWindow = b.maxStreamReceiveWindow;
        maxConnectionReceiveWindow = b.maxConnectionReceiveWindow;
        latencyBudget = b.latencyBudget;
        sendBuffer = b.sendBuffer;
    }

    public long initialStreamReceiveWindow() { return initialStreamReceiveWindow; }

    /** The fixed cap of stream window auto-tuning; empty: automatic. */
    public OptionalLong maxStreamReceiveWindow() { return maxStreamReceiveWindow == 0 ? OptionalLong.empty() : OptionalLong.of(maxStreamReceiveWindow); }

    /** The window auto-tuner's latency budget. */
    public Duration latencyBudget() { return latencyBudget; }

    public long initialConnectionReceiveWindow() { return initialConnectionReceiveWindow; }

    /** The fixed cap of connection window auto-tuning; empty: automatic. */
    public OptionalLong maxConnectionReceiveWindow() { return maxConnectionReceiveWindow == 0 ? OptionalLong.empty() : OptionalLong.of(maxConnectionReceiveWindow); }

    public long sendBuffer() { return sendBuffer; }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.initialStreamReceiveWindow = initialStreamReceiveWindow;
        b.initialConnectionReceiveWindow = initialConnectionReceiveWindow;
        b.maxStreamReceiveWindow = maxStreamReceiveWindow;
        b.maxConnectionReceiveWindow = maxConnectionReceiveWindow;
        b.latencyBudget = latencyBudget;
        b.sendBuffer = sendBuffer;
        return b;
    }

    /** Builds immutable {@link Windows} values. */
    public static final class Builder {
        private long initialStreamReceiveWindow = ZmuxConfig.DEFAULT_INITIAL_STREAM_RECEIVE_WINDOW;
        private long initialConnectionReceiveWindow = ZmuxConfig.DEFAULT_INITIAL_CONNECTION_RECEIVE_WINDOW;
        private long maxStreamReceiveWindow;
        private long maxConnectionReceiveWindow;
        private Duration latencyBudget = Duration.ofNanos(CoreConfig.DEFAULT_LATENCY_BUDGET);
        private long sendBuffer = ZmuxConfig.DEFAULT_SEND_BUFFER;

        private Builder() {}

        /** The initial stream receive window, default 256 KiB, at least 1. */
        public Builder initialStreamReceiveWindow(long n) {
            if (n < 1) throw ZmuxConfig.invalid("windows.initialStreamReceiveWindow", n, "at least 1");
            initialStreamReceiveWindow = n; return this;
        }

        /**
         * A fixed cap of stream window auto-tuning, at least 1; not calling it: automatic, at least
         * 64 MiB and beyond that within the memory budget.
         */
        public Builder maxStreamReceiveWindow(long n) {
            if (n < 1) throw ZmuxConfig.invalid("windows.maxStreamReceiveWindow", n, "at least 1");
            maxStreamReceiveWindow = n; return this;
        }

        /** The latency budget B of window auto-tuning, default 100 us, non-negative. */
        public Builder latencyBudget(Duration d) { latencyBudget = ZmuxConfig.nonNegative(d, "windows.latencyBudget"); return this; }

        /** The initial connection receive window, default 1 MiB, at least 1. */
        public Builder initialConnectionReceiveWindow(long n) {
            if (n < 1) throw ZmuxConfig.invalid("windows.initialConnectionReceiveWindow", n, "at least 1");
            initialConnectionReceiveWindow = n; return this;
        }

        /**
         * A fixed cap of connection window auto-tuning, at least 1; not calling it: automatic, at
         * least 96 MiB and beyond that within the memory budget.
         */
        public Builder maxConnectionReceiveWindow(long n) {
            if (n < 1) throw ZmuxConfig.invalid("windows.maxConnectionReceiveWindow", n, "at least 1");
            maxConnectionReceiveWindow = n; return this;
        }

        /**
         * Unsent bytes shared by sending directions, default 4 MiB, at least 1.
         * Each direction has a 64 KiB floor subject to its explicit limit and physical backing.
         */
        public Builder sendBuffer(long n) {
            if (n < 1) throw ZmuxConfig.invalid("windows.sendBuffer", n, "at least 1");
            sendBuffer = n; return this;
        }

        public Windows build() { return new Windows(this); }
    }
}
