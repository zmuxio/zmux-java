package io.zmux.helper;

import io.zmux.DatagramSendOptions;
import io.zmux.internal.loop.SpliceClock;

import io.zmux.internal.wire.Capsule;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.concurrent.CompletionStage;
import io.zmux.helper.PacketStream.SendPolicy;
import java.util.Objects;
import java.util.Optional;

/**
 * Relay policy of {@link io.zmux.helper.Splice#splice} and {@link io.zmux.helper.Splice#splicePackets}, built with {@link #builder()};
 * {@link #DEFAULT} sets nothing.
 */
public final class SpliceOptions {
    /** The default chunk, 64 KiB. */
    public static final int DEFAULT_CHUNK = 65536;

    /** No limiter, no abort handle and the default chunk. */
    public static final SpliceOptions DEFAULT = builder().build();

    private final int chunk, maxPacketPayload, maxOpaqueValue;
    private final Limiter aToB, bToA;
    private final SpliceAbort abort;
    private final DatagramSendOptions packetsAToB, packetsBToA;
    private final SendPolicy aToBPackets, bToAPackets;

    private final SpliceHooks hooksAToB, hooksBToA;
    private final SpliceLimits limits;
    private final SpliceMirror mirrorAToB, mirrorBToA;
    private final String aTag, bTag;
    private final SpliceClock clock;
    final BiConsumer<SpliceUnit.Direction, SpliceController.Event> events;
    /** The completion progress observer of both directions; null: none. */
    final Consumer<SpliceProgress> progress;
    /** Test instrumentation: per-unit work a direction performs, and each source read result it processes. */
    enum Work { BOUNDARY_READ, HOOK_VIEW, HOOK_DISPATCH, TIMER, SOURCE_READ }
    final BiConsumer<SpliceUnit.Direction, Work> probe;
    /** Test instrumentation: receives each direction's {@link SpliceProbe} reader once, when the direction starts. */
    final BiConsumer<SpliceUnit.Direction, Supplier<CompletionStage<SpliceProbe>>> inspect;

    private SpliceOptions(Builder b) {
        maxPacketPayload = b.maxPacketPayload;
        maxOpaqueValue = b.maxOpaqueValue;
        chunk = b.chunk; aToB = b.aToB; bToA = b.bToA; abort = b.abort;
        packetsAToB = b.packetsAToB; packetsBToA = b.packetsBToA;
        aToBPackets = b.aToBPackets;
        bToAPackets = b.bToAPackets;
        hooksAToB = b.hooksAToB;
        hooksBToA = b.hooksBToA;
        limits = b.limits == null ? SpliceLimits.defaults(chunk, maxPacketPayload, maxOpaqueValue) : b.limits;
        mirrorAToB = b.mirrorAToB;
        mirrorBToA = b.mirrorBToA;
        aTag = b.aTag;
        bTag = b.bTag;
        clock = b.clock;
        events = b.events;
        progress = b.progress;
        probe = b.probe;
        inspect = b.inspect;
    }

    public static Builder builder() { return new Builder(); }

    public int maxPacketPayload() { return maxPacketPayload; }
    public int maxOpaqueValue() { return maxOpaqueValue; }

    /** The maximum reliable byte block. */
    public int chunk() { return chunk; }

    /** The limiter of the direction from a to b; empty: none. */
    public Optional<Limiter> aToB() { return Optional.ofNullable(aToB); }

    /** The limiter of the direction from b to a; empty: none. */
    public Optional<Limiter> bToA() { return Optional.ofNullable(bToA); }

    /** The handle that may end the splice with an application code; empty: none. */
    public Optional<SpliceAbort> abort() { return Optional.ofNullable(abort); }

    public DatagramSendOptions packetsAToB() { return packetsAToB; }
    public DatagramSendOptions packetsBToA() { return packetsBToA; }

    /** The packet relay's send policy from a to b. */
    public SendPolicy aToBPackets() { return aToBPackets; }

    /** The packet relay's send policy from b to a. */
    public SendPolicy bToAPackets() { return bToAPackets; }

    public SpliceHooks hooksAToB() { return hooksAToB; }
    public SpliceHooks hooksBToA() { return hooksBToA; }
    public SpliceLimits limits() { return limits; }
    public Optional<SpliceMirror> mirrorAToB() { return Optional.ofNullable(mirrorAToB); }
    public Optional<SpliceMirror> mirrorBToA() { return Optional.ofNullable(mirrorBToA); }
    public String aTag() { return aTag; }
    public String bTag() { return bTag; }
    SpliceClock clock() { return clock; }

    /** Builds {@link SpliceOptions}; every setting not called keeps its default. */
    public static final class Builder {
        private int chunk = DEFAULT_CHUNK;
        private int maxPacketPayload = Capsule.DEFAULT_MAX_DATAGRAM_PAYLOAD;
        private int maxOpaqueValue = Capsule.MAX_OPAQUE_VALUE;

        /** Sets the largest DATAGRAM payload and opaque capsule Value, independently of record boundaries. */
        public Builder packetLimits(int payload, int opaque) {
            if (payload <= 0 || opaque <= 0) throw new IllegalArgumentException("invalid packet limits");
            maxPacketPayload = payload;
            maxOpaqueValue = opaque;
            return this;
        }
        private Limiter aToB, bToA;
        private SpliceAbort abort;
        private DatagramSendOptions packetsAToB = DatagramSendOptions.INHERIT;
        private DatagramSendOptions packetsBToA = DatagramSendOptions.INHERIT;
        private SendPolicy aToBPackets = SendPolicy.PREFER_DATAGRAM, bToAPackets = SendPolicy.PREFER_DATAGRAM;

        private SpliceHooks hooksAToB = SpliceHooks.NONE, hooksBToA = SpliceHooks.NONE;
        private SpliceLimits limits;
        private SpliceMirror mirrorAToB, mirrorBToA;
        private String aTag = "", bTag = "";
        private SpliceClock clock;
        private BiConsumer<SpliceUnit.Direction, SpliceController.Event> events;
        private Consumer<SpliceProgress> progress;

        /**
         * Receives each direction's cumulative completion progress ({@link SpliceProgress}), in
         * order per direction, on that direction's callback context outside the session owners;
         * the directions do not wait on each other. A notification follows every nonzero
         * increment, and each direction ends with exactly one notification marked last, carrying
         * its result values, before the splice completes. Setting it selects no other relay path
         * and changes no copy counter. An observer that throws is detached for that direction
         * (forwarding goes on); an {@link Error} is rethrown to the splice's caller once the splice
         * ended. The observer should only update local counters: one that blocks holds back its
         * own direction, and it must not wait for its splice.
         */
        public Builder progress(Consumer<SpliceProgress> observer) {
            progress = Objects.requireNonNull(observer);
            return this;
        }

        /** Receives ordered control events on a callback context outside the session owners. */
        public Builder events(BiConsumer<SpliceUnit.Direction, SpliceController.Event> observer) {
            events = Objects.requireNonNull(observer);
            return this;
        }

        private Builder() {}

        /** The most bytes a direction holds between reading and writing, at least 1; default {@link #DEFAULT_CHUNK}. */
        public Builder chunk(int n) {
            if (n < 1) throw new IllegalArgumentException("chunk must be positive");
            chunk = n;
            return this;
        }

        /** The limiter from a to b, charged at the first complete carrier handoff. */
        public Builder aToB(Limiter l) { aToB = Objects.requireNonNull(l, "l"); return this; }

        /** The limiter from b to a, charged at the first complete carrier handoff. */
        public Builder bToA(Limiter l) { bToA = Objects.requireNonNull(l, "l"); return this; }

        /** The handle that may end the splice with an application code; one handle may serve several splices. */
        public Builder abort(SpliceAbort a) { abort = Objects.requireNonNull(a, "a"); return this; }

        /** Sets the local-hop datagram send options for packets flowing from a to b. */
        public Builder packetsAToB(DatagramSendOptions options) {
            packetsAToB = Objects.requireNonNull(options);
            return this;
        }

        /** Sets the local-hop datagram send options for packets flowing from b to a. */
        public Builder packetsBToA(DatagramSendOptions options) {
            packetsBToA = Objects.requireNonNull(options);
            return this;
        }

        /** Sets the packet relay's send policy from a to b. Defaults to {@link SendPolicy#PREFER_DATAGRAM}. */
        public Builder aToBPackets(SendPolicy policy) {
            aToBPackets = Objects.requireNonNull(policy);
            return this;
        }

        /** Sets the packet relay's send policy from b to a. Defaults to {@link SendPolicy#PREFER_DATAGRAM}. */
        public Builder bToAPackets(SendPolicy policy) {
            bToAPackets = Objects.requireNonNull(policy);
            return this;
        }

        public Builder hooksAToB(SpliceHooks hooks) { hooksAToB = Objects.requireNonNull(hooks); return this; }
        public Builder hooksBToA(SpliceHooks hooks) { hooksBToA = Objects.requireNonNull(hooks); return this; }
        public Builder limits(SpliceLimits limits) { this.limits = Objects.requireNonNull(limits); return this; }
        public Builder mirrorAToB(SpliceMirror mirror) { mirrorAToB = Objects.requireNonNull(mirror); return this; }
        public Builder mirrorBToA(SpliceMirror mirror) { mirrorBToA = Objects.requireNonNull(mirror); return this; }

        /** Sets application-provided labels for the two legs. */
        public Builder tags(String a, String b) {
            aTag = Objects.requireNonNull(a);
            bTag = Objects.requireNonNull(b);
            return this;
        }

        private BiConsumer<SpliceUnit.Direction, Work> probe;
        Builder probe(BiConsumer<SpliceUnit.Direction, Work> observer) {
            probe = observer;
            return this;
        }

        private BiConsumer<SpliceUnit.Direction, Supplier<CompletionStage<SpliceProbe>>> inspect;
        Builder inspect(BiConsumer<SpliceUnit.Direction, Supplier<CompletionStage<SpliceProbe>>> observer) {
            inspect = observer;
            return this;
        }

        Builder clock(SpliceClock clock) { this.clock = Objects.requireNonNull(clock); return this; }

        public SpliceOptions build() { return new SpliceOptions(this); }
    }
}
