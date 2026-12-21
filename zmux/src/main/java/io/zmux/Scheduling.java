package io.zmux;

import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.PathScheduler;
import io.zmux.internal.loop.PickerBridge;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Immutable scheduling settings for a session. */
public final class Scheduling {
    final Liveness liveness;
    final boolean peerQuality;
    final Duration rttEvidenceValidity;
    final Duration minRttEvidenceValidity;
    final Duration queueDelayWindow;
    final Duration peerQualityMaxAge;
    final Scheduler scheduler;
    final Duration probation;
    final int spreadChunk;
    final Duration overflowDelay;
    final boolean redundancy;

    private Scheduling(Builder b) {
        liveness = b.liveness;
        peerQuality = b.peerQuality;
        rttEvidenceValidity = b.rttEvidenceValidity;
        minRttEvidenceValidity = b.minRttEvidenceValidity;
        queueDelayWindow = b.queueDelayWindow;
        peerQualityMaxAge = b.peerQualityMaxAge;
        scheduler = b.scheduler;
        probation = b.probation;
        spreadChunk = b.spreadChunk;
        overflowDelay = b.overflowDelay;
        redundancy = b.redundancy;
    }

    /** The liveness settings of sessions of this configuration. */
    public Liveness liveness() { return liveness; }

    public Scheduler scheduler() { return scheduler; }

    /** The base of a new pipe's probation, {@link Duration#ZERO} turning it off; empty: derived from the path (automatic). */
    public Optional<Duration> probation() { return Optional.ofNullable(probation); }

    public int spreadChunk() { return spreadChunk; }

    public Duration overflowDelay() { return overflowDelay; }

    /** Whether urgent data and the first chunk after an idle period are sent redundantly. */
    public boolean redundancy() { return redundancy; }

    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.liveness = liveness;
        b.peerQuality = peerQuality;
        b.rttEvidenceValidity = rttEvidenceValidity;
        b.minRttEvidenceValidity = minRttEvidenceValidity;
        b.queueDelayWindow = queueDelayWindow;
        b.peerQualityMaxAge = peerQualityMaxAge;
        b.scheduler = scheduler;
        b.probation = probation;
        b.spreadChunk = spreadChunk;
        b.overflowDelay = overflowDelay;
        b.redundancy = redundancy;
        return b;
    }

    /** Builds immutable {@link Scheduling} values. */
    public static final class Builder {
        private Liveness liveness = Liveness.defaults();
        private boolean peerQuality;
        private Duration rttEvidenceValidity;
        private Duration minRttEvidenceValidity;
        private Duration queueDelayWindow;
        private Duration peerQualityMaxAge;
        private Scheduler scheduler = Scheduler.AFFINITY;
        private Duration probation;
        private int spreadChunk = CoreConfig.DEFAULT_SPREAD_CHUNK;
        private Duration overflowDelay = Duration.ofNanos(CoreConfig.DEFAULT_OVERFLOW_DELAY);
        private boolean redundancy = true;

        private Builder() {}

        /**
         * Offers peer-reported receive quality for sessions that negotiate PIPE_ACK. While it is in use each side reports
         * what it delivered and, where its carrier has native counters, what that carrier lost; the counters are then
         * sampled in the background at most once a second, without the application reading any statistics.
         */
        public Builder peerQuality(boolean enabled) {
            peerQuality = enabled;
            return this;
        }

        /** Window for relative downlink timing. Zero selects 30 seconds. */
        public Builder queueDelayWindow(Duration window) {
            queueDelayWindow = ZmuxConfig.nonNegative(window, "scheduling.queueDelayWindow");
            return this;
        }

        /** Validity of reported delivery and loss, each measured from the reconstructed end of its own interval. Zero selects 60 seconds. */
        public Builder peerQualityMaxAge(Duration age) {
            peerQualityMaxAge = ZmuxConfig.nonNegative(age, "scheduling.peerQualityMaxAge");
            return this;
        }

        /** Sets how long current protocol RTT evidence is valid. The default is 30 seconds. */
        public Builder rttEvidenceValidity(Duration validity) {
            ZmuxConfig.nonNegative(validity, "scheduling.rttEvidenceValidity");
            rttEvidenceValidity = validity;
            return this;
        }

        /** Sets how long minimum protocol RTT evidence is valid. The default is 300 seconds. */
        public Builder minRttEvidenceValidity(Duration validity) {
            ZmuxConfig.nonNegative(validity, "scheduling.minRttEvidenceValidity");
            minRttEvidenceValidity = validity;
            return this;
        }

        /**
         * The liveness settings: keep-alive, failure suspicion and probes (default
         * {@link Liveness#defaults()}).
         */
        public Builder liveness(Liveness l) { liveness = Objects.requireNonNull(l, "liveness"); return this; }

        /** The scheduling policy (default {@link Scheduler#AFFINITY}). */
        public Builder scheduler(Scheduler s) { scheduler = Objects.requireNonNull(s); return this; }

        /** The base of a new pipe's probation, positive; not calling it: derived. */
        public Builder probation(Duration d) { probation = ZmuxConfig.positive(d, "scheduling.probation"); return this; }

        /** Probation off. */
        public Builder noProbation() { probation = Duration.ZERO; return this; }

        /** The placement quantum of the spreading policies in bytes, at least 1. */
        public Builder spreadChunk(int n) {
            if (n < 1) throw ZmuxConfig.invalid("scheduling.spreadChunk", n, "at least 1");
            spreadChunk = n; return this;
        }

        /** How long saturation must persist before spilling into a lower-preference tier (default 1 s). */
        public Builder overflowDelay(Duration d) { overflowDelay = ZmuxConfig.nonNegative(d, "scheduling.overflowDelay"); return this; }

        /** Urgent data and the first chunk after an idle period sent redundantly (default true). */
        public Builder redundancy(boolean on) { redundancy = on; return this; }

        public Scheduling build() { return new Scheduling(this); }
    }

    static CoreConfig.Policy policy(Scheduler s) {
        return s instanceof Scheduler.Builtin b ? CoreConfig.Policy.valueOf(b.name()) : CoreConfig.Policy.CUSTOM;
    }
    static PickerBridge.Picker picker(Scheduler s) {
        if (!(s instanceof Scheduler.Custom(Scheduler.Picker custom))) return null;
        return (requests, pipes) -> {
            int n = requests.size();
            Scheduler.Request[] req = new Scheduler.Request[n];
            for (int i = 0; i < n; i++) {
                PathScheduler.PickFrame f = requests.get(i);
                req[i] = new Scheduler.Request(f.stream(), f.len(), f.eligibleTier(), f.hasTier(), f.hasLastPipe() ? PipeId.of(f.lastPipe()) : null,
                        f.urgency());
            }
            Scheduler.Pipe[] view = new Scheduler.Pipe[pipes.size()];
            for (int i = 0; i < view.length; i++) {
                PathScheduler.PickPipe p = pipes.get(i);
                view[i] = new Scheduler.Pipe(PipeId.of(p.pipe()), p.state().toPublic(), Duration.ofNanos(p.srtt()), Duration.ofNanos(p.rttvar()),
                        p.rate(), p.unsent(), p.inFlight(), p.priority(), p.weight(), p.writable(), p.standby(),
                        p.saturated(), p.probation(), p.eligible(), p.shaped(), p.shapingWeight());
            }
            List<Scheduler.Answer> answers = custom.pick(List.of(req), List.of(view));
            if (answers == null) return List.of();
            PathScheduler.PickAnswer[] mapped = new PathScheduler.PickAnswer[Math.min(answers.size(), n)];
            for (int i = 0; i < mapped.length; i++) {
                Scheduler.Answer a = answers.get(i);
                mapped[i] = a == null ? null : new PathScheduler.PickAnswer(a.pipeIndex(), a.bytes(), a.waitForInput());
            }
            return java.util.Arrays.asList(mapped);
        };
    }
}
