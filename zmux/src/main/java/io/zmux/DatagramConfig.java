package io.zmux;

import io.zmux.internal.core.CoreConfig;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Immutable datagram settings for a session.
 *
 * <p>Enable datagrams on both session configurations. The receive allowance counts
 * session, stream and unopened-flow queues and pending limiter decisions. When a new
 * arrival needs room, the largest queue gives up its oldest datagram. A stream also has
 * its own item and payload bounds. The send allowance counts queued payload, unsent
 * capsules, and copies and native submissions that have yet to settle.
 * Datagram copy drops distinguish budget, path and independence constraints.
 *
 * <p>Queue delay applies to both sending and receiving. A queue under sustained delay
 * can discard stale datagrams as they are dequeued. A limiter charges the whole payload
 * before queueing it. A refused datagram is counted as dropped, and a grant is refunded
 * if the datagram never enters the queue.
 */
public final class DatagramConfig {
    final DatagramCopyPolicy copyPolicy;
    final int dedupWindow;
    final DatagramSendOptions defaults;
    final int sendQueue;
    final int receiveQueue;
    final int streamQueue;
    final long receiveBytes;
    final long sendBytes;
    final long streamReceiveBytes;
    final long queueDelay;
    final io.zmux.helper.Limiter sendLimiter;
    final io.zmux.helper.Limiter receiveLimiter;

    private DatagramConfig(Builder b) {
        copyPolicy = b.copyPolicy;
        dedupWindow = b.dedupWindow;
        defaults = b.defaults;
        sendQueue = b.sendQueue;
        receiveQueue = b.receiveQueue;
        streamQueue = b.streamQueue;
        receiveBytes = b.receiveBytes;
        sendBytes = b.sendBytes;
        streamReceiveBytes = b.streamReceiveBytes;
        queueDelay = b.queueDelay;
        sendLimiter = b.sendLimiter;
        receiveLimiter = b.receiveLimiter;
    }

    public int sendQueue() { return sendQueue; }

    public DatagramCopyPolicy copyPolicy() { return copyPolicy; }
    public int dedupWindow() { return dedupWindow; }
    public DatagramSendOptions defaults() { return defaults; }

    public int receiveQueue() { return receiveQueue; }

    /** The packets queued per stream and direction; empty: no per-stream entry bound. */
    public java.util.OptionalInt streamQueue() {
        return streamQueue < 0 ? java.util.OptionalInt.empty() : java.util.OptionalInt.of(streamQueue);
    }

    public long receiveBytes() { return receiveBytes; }

    /** {@link DatagramConfig.Builder#sendBytes}. */
    public long sendBytes() { return sendBytes; }

    /** The payload bytes queued per stream and direction; empty: no byte bound. */
    public OptionalLong streamReceiveBytes() { return streamReceiveBytes < 0 ? OptionalLong.empty() : OptionalLong.of(streamReceiveBytes); }

    /** The target queueing delay of every datagram queue; empty: no delay bound. */
    public Optional<Duration> queueDelay() { return queueDelay == 0 ? Optional.empty() : Optional.of(Duration.ofNanos(queueDelay)); }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.copyPolicy = copyPolicy;
        b.dedupWindow = dedupWindow;
        b.defaults = defaults;
        b.sendQueue = sendQueue;
        b.receiveQueue = receiveQueue;
        b.streamQueue = streamQueue;
        b.receiveBytes = receiveBytes;
        b.sendBytes = sendBytes;
        b.streamReceiveBytes = streamReceiveBytes;
        b.queueDelay = queueDelay;
        b.sendLimiter = sendLimiter;
        b.receiveLimiter = receiveLimiter;
        return b;
    }

    /** Builds immutable {@link DatagramConfig} values. */
    public static final class Builder {
        private DatagramCopyPolicy copyPolicy = DatagramCopyPolicy.DEFAULT;
        private int dedupWindow = CoreConfig.DEFAULT_DATAGRAM_WINDOW;
        private DatagramSendOptions defaults = DatagramSendOptions.INHERIT;
        private int sendQueue = CoreConfig.DEFAULT_SEND_DATAGRAMS;
        private int receiveQueue = CoreConfig.DEFAULT_RECEIVE_DATAGRAMS;
        private int streamQueue = CoreConfig.DEFAULT_STREAM_DATAGRAMS;
        private long receiveBytes = CoreConfig.DEFAULT_DATAGRAM_RECEIVE_BYTES;
        private long sendBytes = CoreConfig.DEFAULT_DATAGRAM_SEND_BYTES;
        private long streamReceiveBytes = io.zmux.internal.core.CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES;
        private long queueDelay = io.zmux.internal.core.CoreConfig.DEFAULT_DATAGRAM_QUEUE_DELAY;
        private io.zmux.helper.Limiter sendLimiter;
        private io.zmux.helper.Limiter receiveLimiter;

        private Builder() {}

        /** Queued outgoing datagrams, default 64, at least 1. */
        public Builder sendQueue(int n) { sendQueue = ZmuxConfig.positive(n, "datagram.sendQueue"); return this; }

        /** Queued incoming session datagrams, default 128, at least 1. */
        public Builder receiveQueue(int n) { receiveQueue = ZmuxConfig.positive(n, "datagram.receiveQueue"); return this; }

        /**
         * Queued packets per stream and direction, default {@link ZmuxConfig#DEFAULT_DATAGRAM_STREAM_QUEUE} (also selected by
         * 0): incoming datagrams, and outgoing datagrams with a packet stream's queued capsules. For no per-stream
         * entry bound call {@link #noStreamQueue()}.
         *
         * @throws IllegalArgumentException if n is negative
         */
        public Builder streamQueue(int n) {
            if (n < 0) throw ZmuxConfig.invalid("datagram.streamQueue", n, "at least 0");
            streamQueue = n == 0 ? CoreConfig.DEFAULT_STREAM_DATAGRAMS : n;
            return this;
        }

        /**
         * No per-stream entry bound. Session payload and send queue limits still apply.
         */
        public Builder noStreamQueue() { streamQueue = -1; return this; }

        /**
         * Total incoming payload bytes across session, unopened stream, stream and limiter
         * queues, default 1 MiB. Overflow evicts the oldest entry of the largest queue.
         */
        public Builder receiveBytes(long n) {
            if (n < 1) throw ZmuxConfig.invalid("datagram.receiveBytes", n, "at least 1");
            receiveBytes = n; return this;
        }

        /**
         * The payload bytes the session holds for sending, default {@link ZmuxConfig#DEFAULT_DATAGRAM_SEND_BYTES} (1 MiB):
         * session and stream queues, unsent capsules, extra copies waiting for dispatch and native submissions
         * whose carrier outcome is not settled yet. A session datagram that cannot fit beside protected items
         * is refused without eviction. A packet stream admits even then, after evicting all eligible entries.
         * A copy that does not fit is not
         * made (counted as a copy degraded by budget); a single datagram larger than the bound is kept alone. It is
         * a memory bound and has no unlimited setting.
         *
         * @throws IllegalArgumentException if n is below 1
         */
        public Builder sendBytes(long n) {
            if (n < 1) throw ZmuxConfig.invalid("datagram.sendBytes", n, "at least 1");
            sendBytes = n; return this;
        }

        /**
         * Queued payload bytes per stream and direction, default {@link ZmuxConfig#DEFAULT_DATAGRAM_STREAM_BYTES},
         * at least 1: the one per-stream budget of incoming datagrams, and of outgoing ones together
         * with a packet stream's capsules not yet written. A packet that would exceed this bound or
         * {@link #streamQueue()} drops the oldest droppable packets of that stream (queued
         * datagrams and queued try capsules) until both hold, each counted as dropped; a single
         * packet larger than the bound is kept alone. The default is 512 KiB, also selected by 0; for no byte bound
         * call {@link #noStreamReceiveBytes()}.
         *
         * @throws IllegalArgumentException if n is negative
         */
        public Builder streamReceiveBytes(long n) {
            if (n < 0) throw ZmuxConfig.invalid("datagram.streamReceiveBytes", n, "at least 0");
            streamReceiveBytes = n == 0 ? CoreConfig.DEFAULT_DATAGRAM_STREAM_BYTES : n;
            return this;
        }

        /**
         * Removes the per-stream byte bound. The session byte limits still apply in both directions.
         */
        public Builder noStreamReceiveBytes() { streamReceiveBytes = -1; return this; }

        /**
         * The target queueing delay of every datagram queue (the send queue, the session receive queue and each
         * stream's), default 20 ms, positive: once the datagrams leaving a queue have waited longer than it for
         * 100 ms, CoDel (RFC 8289) drops some of them as they leave, more the longer the standing delay lasts, each
         * counted as dropped; a datagram alone in its queue is never dropped for its delay. The count and byte
         * bounds stay as memory bounds. A packet forwarder sets it near the delay its traffic tolerates (20 to 50 ms
         * for interactive traffic).
         */
        public Builder queueDelay(Duration d) {
            queueDelay = ZmuxConfig.nanos(ZmuxConfig.positive(d, "datagram.queueDelay")); return this;
        }

        /** No delay bound on the datagram queues: only their count and byte bounds apply. */
        public Builder noQueueDelay() { queueDelay = 0; return this; }

        /** Hard local bounds for optional outbound copies. */
        public Builder copyPolicy(DatagramCopyPolicy policy) {
            copyPolicy = Objects.requireNonNull(policy);
            return this;
        }

        /** Length of the per-direction receive deduplication window, 64 through 16384. */
        public Builder dedupWindow(int packets) {
            if (packets < 64 || packets > 16384) throw ZmuxConfig.invalid("datagram.dedupWindow", packets, "64..16384");
            dedupWindow = packets;
            return this;
        }

        /** Defaults for locally sent datagrams. */
        public Builder defaults(DatagramSendOptions options) {
            defaults = Objects.requireNonNull(options);
            return this;
        }

        /** The datagram limiters ({@link io.zmux.helper.DatagramLimiter}); null (the default): none. */
        public Builder limiter(io.zmux.helper.DatagramLimiter l) {
            sendLimiter = l == null ? null : l.send(); receiveLimiter = l == null ? null : l.receive(); return this;
        }

        public DatagramConfig build() { return new DatagramConfig(this); }
    }
}
