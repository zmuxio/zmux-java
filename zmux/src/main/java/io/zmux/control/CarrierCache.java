package io.zmux.control;
import io.zmux.internal.json.SnapshotJson;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.Backoff;
import io.zmux.Cancellation;
import io.zmux.CarrierKind;
import io.zmux.ClockDomain;
import io.zmux.HttpTarget;

import io.zmux.internal.core.Time;
import io.zmux.internal.spi.RetryTiming;
import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** Scoring history and retry state shared by carrier choices. Channels and pools use the same candidate key. */
public final class CarrierCache {
    private static final Instant UNSET = Instant.parse("0001-01-01T00:00:00Z");
    private static final Duration SHORT_WINDOW = Duration.ofMinutes(10);
    private static final double RATE_REFERENCE = 1_250_000;

    /**
     * Scoring, retry and snapshot bounds for one carrier cache. {@code maxImportBytes} and {@code maxImportEntries} bound imported documents ({@link Integer#MAX_VALUE} is
     * unlimited). {@code maxEntries} bounds resident entries: the least recently used unpinned entries are evicted
     * ({@link Integer#MAX_VALUE} is unlimited). Entries with an in-flight attempt, recovery demand or a healthy
     * member are pinned and never evicted, so the count can exceed the bound by at most the pinned entries.
     * {@code maxAge} removes an entry whose newest evidence is at least that old, and {@code minWeight} one whose
     * decayed outcome weight is below it without fresh performance evidence, when a report or import applies
     * retention. Pinned, cooling and peer-retry entries are always kept. {@link Duration#ZERO} and {@code 0}
     * disable the rules.
     *
     * @param halfLife scoring history half-life, default 6 h
     * @param dropWindow initial observation window, default 60 s
     * @param performanceWindow default lifetime of performance samples, 60 s
     * @param healthReset continuous full-direction health needed to clear cooldown, default 10 min
     * @param backoff retry delay, doubling from 1 s to 6 h with up to 20% downward jitter by default
     * @param shortDropResilient off by default. Uses 30 s to 30 min with ±20% jitter and a 10 min
     *                           floor after three short drops in 10 min
     */
    public record Config(Duration halfLife, Duration dropWindow, Duration performanceWindow, Duration healthReset,
                         Backoff backoff, int maxImportBytes, int maxImportEntries, boolean shortDropResilient,
                         int maxEntries, Duration maxAge, double minWeight,
                         UnaryOperator<Duration> quantizeRtt) {
        /** Default resident entry bound. */
        public static final int DEFAULT_MAX_ENTRIES = 4096;
        private static final Backoff SHORT_DROP_BACKOFF = new Backoff(Duration.ofSeconds(30), Duration.ofMinutes(30),
                Backoff.DEFAULT_JITTER, Backoff.DEFAULT_JITTER);
        public static final Config DEFAULT = new Config(Duration.ofHours(6), Duration.ofSeconds(60),
                Duration.ofSeconds(60), Duration.ofMinutes(10), Backoff.defaults().withRange(Backoff.DEFAULT_MIN, Duration.ofHours(6)),
                16 << 20, 65536, false, DEFAULT_MAX_ENTRIES, Duration.ZERO, 0, null);

        /** Replaces the scoring and retry backoff. */
        public Config withBackoff(Backoff backoff) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Replaces the late-drop frequency window. */
        public Config withDropWindow(Duration dropWindow) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Replaces the healthy interval that resets cooldown. */
        public Config withHealthReset(Duration healthReset) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Bounds imported documents; {@link Integer#MAX_VALUE} is unlimited. */
        public Config withImportBounds(int maxImportBytes, int maxImportEntries) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Bounds resident entries; {@code maxEntries} must be positive. */
        public Config withMaxEntries(int maxEntries) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Removes entries whose newest evidence is at least {@code maxAge} old; {@link Duration#ZERO} disables it. */
        public Config withMaxAge(Duration maxAge) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Removes entries whose decayed outcome weight is below {@code minWeight}; {@code 0} disables it. */
        public Config withMinWeight(double minWeight) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /**
         * Maps a carrier's RTT before it enters the score, for example into buckets so jitter does not flip the
         * preferred carrier; null scores the measured RTT. Stored and exported evidence stays as measured. The function
         * must be pure and return a positive duration for a positive input; a non-positive result scores the measured RTT.
         */
        public Config withQuantizeRtt(UnaryOperator<Duration> quantizeRtt) {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, backoff, maxImportBytes,
                    maxImportEntries, shortDropResilient, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        /** Keeps every resident entry. */
        public Config withUnlimitedEntries() { return withMaxEntries(Integer.MAX_VALUE); }

        /** Selects the deployment profile that raises the nominal wait after repeated short drops. */
        public Config withShortDropResilience() {
            return new Config(halfLife, dropWindow, performanceWindow, healthReset, SHORT_DROP_BACKOFF,
                    maxImportBytes, maxImportEntries, true, maxEntries, maxAge, minWeight, quantizeRtt);
        }

        public Config {
            for (Duration d : List.of(halfLife, dropWindow, performanceWindow, healthReset)) {
                if (d.isZero() || d.isNegative() || d.compareTo(Duration.ofDays(36500)) > 0)
                    throw new IllegalArgumentException("carrier cache durations must be positive and at most a century");
            }
            Objects.requireNonNull(backoff);
            if (shortDropResilient && !backoff.equals(SHORT_DROP_BACKOFF))
                throw new IllegalArgumentException("cannot override the short-drop-resilient backoff");
            if (maxImportBytes <= 0 || maxImportEntries <= 0) throw new IllegalArgumentException("invalid snapshot bounds");
            if (maxEntries <= 0) throw new IllegalArgumentException("maxEntries must be positive");
            if (Objects.requireNonNull(maxAge).isNegative()) throw new IllegalArgumentException("maxAge must not be negative");
            if (!(minWeight >= 0) || Double.isInfinite(minWeight)) throw new IllegalArgumentException("minWeight must be finite and non-negative");
        }
    }

    /** The kind of evidence contributed by an observation. */
    public enum Outcome { USABLE, FAILED, REJECTED, SURVIVED, SHORT_DROP, LATE_DROP, LIFETIME, PERFORMANCE, RECOVERED }

    /**
     * Original observation time, healthy interval, RTT and rate in bytes per second. Null RTT and zero rate indicate absent performance
     * evidence. A positive validFor is how long the RTT and rate stay evidence; zero takes the performance window.
     */
    public record Observation(Instant at, Duration duration, Duration rtt, long rate, Duration validFor, MeasurementSource source) {
        public static final Observation NOW = new Observation(null, Duration.ZERO, null, 0, Duration.ZERO, MeasurementSource.HOST_REPORT);

        /** This observation at the given original time; null is the time of the report. */
        public Observation withAt(Instant at) { return new Observation(at, duration, rtt, rate, validFor, source); }
        /** This observation with the given healthy interval. */
        public Observation withDuration(Duration duration) { return new Observation(at, duration, rtt, rate, validFor, source); }
        /** This observation with the given RTT; null is absent. */
        public Observation withRtt(Duration rtt) { return new Observation(at, duration, rtt, rate, validFor, source); }
        /** This observation with the given rate in bytes per second; zero is absent. */
        public Observation withRate(long rate) { return new Observation(at, duration, rtt, rate, validFor, source); }
        /** This observation with the given validity of its performance readings. */
        public Observation withValidFor(Duration validFor) { return new Observation(at, duration, rtt, rate, validFor, source); }
        /** This observation from the given measurement source. */
        public Observation withSource(MeasurementSource source) { return new Observation(at, duration, rtt, rate, validFor, source); }

        public Observation {
            if (Objects.requireNonNull(validFor).isNegative() || Objects.requireNonNull(duration).isNegative() || (rtt != null && rtt.isNegative()) || rate < 0)
                throw new IllegalArgumentException("negative observation");
        }
    }

    /** The origin of a performance observation. */
    public enum MeasurementSource { PROTOCOL, HOST_REPORT }

    /**
     * Latest observed value with its original age, effective validity and provenance where known. Absent once the age
     * reaches the validity: an expired sample is neither scored nor reported.
     */
    public record Measurement(double value, Duration age, Duration validFor, Optional<MeasurementSource> source) {}

    /** The carrier's scoring evidence and remaining retry delay at lookup. */
    public record Score(double score, double reliability, long attempts, double weight, double successWeight, Duration age,
                        Optional<Duration> cooling, Duration nominalBackoff, long cooldownLevel,
                        double handshake, double stability, Optional<Measurement> rttSeconds, Optional<Measurement> rateBytesPerSecond) {}

    /**
     * Internal reason a start opportunity did not invoke an opener. Counters and reports use the spec's closed names,
     * mapped by {@link SessionControl.Blocking#of}.
     */
    enum Suppression { ALREADY_IN_FLIGHT, RECOVERY_WAIT, COOLING, PEER_RETRY, REFUSAL_BACKOFF, DIAL_AFTER, COVERAGE, UNAUTHORIZED, DEADLINE, STALE, CANDIDATE_AVOIDED }

    /** Why a fault committed a local cooldown. */
    public enum CooldownReason { ATTEMPT, REJECTED, SHORT_DROP, LATE_DROP }

    /**
     * An ordered local cooldown commit. Timestamps are readings of the cache's clock domain. Later releases can add
     * variants; a {@code switch} over events should have a {@code default} branch.
     */
    public sealed interface CooldownEvent permits CooldownStarted, CooldownReset, CooldownRetracted, CarrierEvicted {
        Key key();
    }

    /** The committed local retry schedule for one fault episode. */
    public record CooldownStarted(Key key, long episode, long level, CooldownReason reason, long startedAt,
                                  Duration nominalWait, Duration sampledWait, long retryAt) implements CooldownEvent {}

    /**
     * Cooldown cleared by a host reset, continuous full-direction health or survival of a member
     * that joined at or after the latest fault. A zero episode indicates imported state.
     */
    public record CooldownReset(Key key, long episode, long resetAt) implements CooldownEvent {}

    /**
     * A provisional cooldown round was withdrawn: when its session's outage began (an onset drop) or when the
     * session reconnected. The level and retry time are the restored state; the retry time is null when no wait
     * remains.
     */
    public record CooldownRetracted(Key key, long episode, long level, Long retryAt, long retractedAt) implements CooldownEvent {}

    /**
     * A cooling entry was evicted by the resident bound: its cooldown is dropped silently. The level and retry time
     * are its state before eviction; the retry time is null when no wait remained.
     */
    public record CarrierEvicted(Key key, long evictedAt, long level, Long retryAt) implements CooldownEvent {}

    /**
     * Resident entries, how many of them are pinned, entries removed by the resident bound or the retention rules and imported rows
     * skipped because the bound would evict them at once.
     */
    public record Stats(int entries, int pinned, long evictions, long importTruncated) {}

    /** Process-local counters and current local cooldown, excluding hard restrictions. */
    public record RetryMetrics(long attemptedStarts, long faults, Duration recoveryNominal, Duration recoverySampled, Long recoveryRetryAt,
                               Map<SessionControl.Blocking, Long> suppressions, Optional<Duration> elapsed, Duration remaining) {
        public RetryMetrics { suppressions = Map.copyOf(suppressions); }
    }

    /** Why an imported snapshot could not be read. */
    public enum SnapshotError { FORMAT, VALUE, LIMIT }

    /** A snapshot failed validation and was discarded. */
    public static final class InvalidSnapshotException extends IllegalArgumentException {
        @java.io.Serial private static final long serialVersionUID = 1L;
        private final SnapshotError reason;
        InvalidSnapshotException(SnapshotError reason, String message) { super(message); this.reason = reason; }
        public SnapshotError reason() { return reason; }
    }

    /** Opaque host key, carrier kind and variant used by the shared cache. */
    public record Key(String key, CarrierKind kind, String variant) {
        public Key {
            Objects.requireNonNull(key);
            Objects.requireNonNull(kind);
            if (variant == null) variant = "";
        }
    }

    private enum Metric {
        SUCCESS("success"), FAILURE("failure"), SURVIVED("survived"), SHORT("short_drop"),
        LATE("late_drop"), LIFETIME("late_seconds");
        final String wire;
        Metric(String wire) { this.wire = wire; }
    }
    private static final Metric[] METRICS = Metric.values();

    /** Wall time orders snapshot updates. The monotonic anchor preserves age through clock changes. */
    private record Anchor(Instant at, long nano, long initialAge) {
        static final Anchor EMPTY = new Anchor(UNSET, 0, 0);

        long age(long now) {
            return at.equals(UNSET) ? 0 : Time.add(initialAge, Math.max(0, now - nano));
        }

        boolean newerThan(Anchor other) { return at.isAfter(other.at); }

        Anchor reanchor(long now, long elapsed) {
            return at.equals(UNSET) ? EMPTY : new Anchor(at, now, Time.add(initialAge, elapsed));
        }
    }

    private static final class History {
        private Anchor anchor = Anchor.EMPTY;
        private long attempts;
        private final EnumMap<Metric, Double> values = new EnumMap<>(Metric.class);
        double get(Metric metric) { return values.getOrDefault(metric, 0.0); }
        void add(Metric metric, double value) { values.merge(metric, value, Double::sum); }

        void advance(Anchor next, double factor) {
            if (factor != 1) values.replaceAll((metric, value) -> value * factor);
            anchor = next;
        }
    }

    private static final class Cooling {
        private Anchor anchor = Anchor.EMPTY;
        private long nominal, level, episode;
        private long until;
        // The start of the latest committed fault in this process (after a health reset, the later of it and the
        // retry it drew); NEVER without one.
        private long faultAt = Time.NEVER;
        // The current round is a protocol refusal backoff. Process-local; never exported.
        private boolean refused;
        private final ArrayList<Anchor> shortDrops = new ArrayList<>(3);

        Cooling copy() {
            var c = new Cooling();
            c.anchor = anchor;
            c.nominal = nominal;
            c.level = level;
            c.episode = episode;
            c.until = until;
            c.faultAt = faultAt;
            c.refused = refused;
            c.shortDrops.addAll(shortDrops);
            return c;
        }
    }

    /**
     * One session's failures committed while it had no usable pipe, and the member drops that led into that
     * state. History and the recovery cadence take them at once; ordinary cooldown never rises during the outage:
     * the onset drops' rounds are withdrawn when it begins and later rounds are deferred. {@link #connected}
     * retracts everything during an outage; {@link #finish} commits the deferred rounds. Only the session owner
     * calls the instance methods.
     */
    static final class Outage {
        private final CarrierCache cache;
        // Guarded by the cache monitor.
        private final java.util.LinkedHashMap<Key, Undo> keys = new java.util.LinkedHashMap<>();
        // Written under the cache monitor; a finished journal never becomes active again, so a failure
        // observed after the binding ended is committed as an ordinary fault.
        private volatile boolean active, finished;
        // Set under the cache monitor when a success retracted the journal: an advance of a failure it covered that
        // is still drawing is discarded at its commit.
        private boolean retracted;

        Outage(CarrierCache cache) { this.cache = cache; }

        /** The journal an attempt failure committed now belongs to, or null outside an outage. */
        Outage forAttempt() { return active && !finished ? this : null; }

        /** Records the session's coverage. A pipe that carries again ends an outage as a success. */
        void observe(boolean connected) {
            if (connected) {
                if (active) connected();
                return;
            }
            boolean began = false;
            synchronized (cache) {
                if (!finished && !active) {
                    active = began = true;
                    cache.suspend(this);
                }
            }
            if (began) cache.signalChange();
        }

        /** Ends the journal without a success: each key's deferred round is committed as one ordinary fault. */
        void finish() {
            boolean commit;
            synchronized (cache) {
                commit = active;
                active = false;
                finished = true;
                if (commit) cache.commitDeferred(this);
                keys.clear();
            }
            if (commit) cache.signalChange();
        }

        /** A confirmed attempt or a member gain: retract during an outage, otherwise settle earlier drops. */
        void connected() {
            boolean retract;
            synchronized (cache) {
                retract = active;
                active = false;
                if (retract) {
                    retracted = true;
                    cache.retract(this);
                }
                keys.clear();
            }
            if (retract) cache.signalChange();
        }

        /** Carries the journal to a successor binding on the same cache. */
        void adopt(Outage previous) {
            if (previous.cache != cache) {
                previous.finish();
                return;
            }
            synchronized (cache) {
                keys.putAll(previous.keys);
                previous.keys.clear();
                active = previous.active;
                previous.active = false;
                previous.finished = true;
            }
        }

        /** This journal, or null once finished. Callers hold the cache monitor. */
        Outage live() { return finished ? null : this; }

        /** The key's undo record for {@code entry}; a record of an evicted predecessor is discarded. */
        private Undo undo(Key key, Entry entry) {
            var u = keys.get(key);
            if (u != null && u.entry == entry) return u;
            var fresh = new Undo(entry);
            keys.put(key, fresh);
            return fresh;
        }
    }

    /** History weights are decayed to the anchor. Cooling and recovery restore only if still ours. */
    private static final class Undo {
        /** The entry this journal touched; settlement skips a re-created key. */
        final Entry entry;
        Undo(Entry entry) { this.entry = entry; }
        long anchor = Time.NEVER, attempts;
        double failure, shortDrop, lateDrop;
        Cooling cooling;
        long episode;
        boolean recovered;
        final ArrayList<Outcome> rounds = new ArrayList<>(), deferred = new ArrayList<>(1);

        /** Keeps one deferred round per key, the most severe: a rejection wins over other faults. */
        void defer(Outcome outcome) {
            if (deferred.isEmpty()) deferred.add(outcome);
            else if (outcome == Outcome.REJECTED) deferred.set(0, outcome);
        }
        long recoveryNominal, recoverySampled, recoveryAt, lastNominal, lastSampled, lastAt = Time.NEVER;
    }

    private void retract(Outage outage) {
        long nano = clock.getAsLong();
        Anchor now = new Anchor(now(), nano, 0);
        for (var row : outage.keys.entrySet()) {
            Key key = row.getKey();
            Undo u = row.getValue();
            Entry e = entries.get(key);
            if (e == null || e != u.entry) continue;
            if (u.anchor != Time.NEVER) {
                double factor = decay(Math.max(0, nano - u.anchor));
                e.history.advance(now, decay(e.history.anchor.age(nano)));
                subtract(e.history, Metric.FAILURE, u.failure * factor);
                subtract(e.history, Metric.SHORT, u.shortDrop * factor);
                subtract(e.history, Metric.LATE, u.lateDrop * factor);
                e.history.attempts -= Math.min(e.history.attempts, u.attempts);
            }
            if (u.cooling != null && u.episode != 0 && e.cooling.episode == u.episode) restore(key, e, u, nano);
            // Restore only while the key still holds exactly the sequence this journal produced.
            if (u.recovered && e.recoveryNominal == u.lastNominal
                    && e.recoverySampled == u.lastSampled && e.recoveryAt == u.lastAt) {
                e.recoveryNominal = u.recoveryNominal;
                e.recoverySampled = u.recoverySampled;
                e.recoveryAt = u.recoveryAt;
            }
        }
    }

    private void restore(Key key, Entry e, Undo u, long nano) {
        var restored = u.cooling;
        e.cooling = restored;
        armHealth(key, e);
        publish(new CooldownRetracted(key, u.episode, restored.level, restored.until > nano ? restored.until : null, nano));
    }

    /** The outage began: withdraw the rounds that its onset drops committed, deferring them. */
    private void suspend(Outage outage) {
        long nano = clock.getAsLong();
        for (var row : outage.keys.entrySet()) {
            Undo u = row.getValue();
            Entry e = entries.get(row.getKey());
            if (u.cooling != null && u.episode != 0 && e != null && e == u.entry && e.cooling.episode == u.episode) {
                restore(row.getKey(), e, u, nano);
                for (var outcome : u.rounds) u.defer(outcome);
            }
            u.cooling = null;
            u.rounds.clear();
        }
    }

    private void commitDeferred(Outage outage) {
        Anchor now = new Anchor(now(), clock.getAsLong(), 0);
        for (var row : outage.keys.entrySet()) {
            Entry e = entries.get(row.getKey());
            if (e == null || e != row.getValue().entry) continue;
            for (var outcome : row.getValue().deferred) cool(row.getKey(), e, now, outcome, null, null);
        }
    }

    private static void subtract(History history, Metric metric, double value) {
        history.values.put(metric, Math.max(0, history.get(metric) - value));
    }

    private record Performance(Anchor anchor, double value, long validity, MeasurementSource source) {
        static final Performance EMPTY = new Performance(Anchor.EMPTY, 0, 0, null);

        Performance reanchor(long now, long elapsed) {
            return new Performance(anchor.reanchor(now, elapsed), value, validity, source);
        }
    }

    private record HealthySince(long time) {}

    private static final class Entry {
        private final java.util.IdentityHashMap<Object, HealthySince> healthy = new java.util.IdentityHashMap<>();
        private long healthDeadline = Time.NEVER;
        private Runnable cancelHealth;
        private History history = new History();
        private Cooling cooling = new Cooling();
        // The peer's retry-after: process-local and kept beside, never inside, the cooling sequence, so that no
        // replacement of the sequence (reset, retraction, import) can drop it.
        private long peerUntil;
        private Performance rtt = Performance.EMPTY, rate = Performance.EMPTY;
        private String url = "";
        private long attemptedStarts, faults;
        private final java.util.Set<Object> recoveryOwners = new java.util.HashSet<>();
        private long recoveryNominal, recoverySampled, recoveryAt;

        /**
         * The recovery gate for a session whose latest useful start is {@code cutoff}. The cap applies only to a
         * wait drawn before the cutoff, so the session gets one start at the cutoff and later failures keep the
         * cadence.
         */
        long recoveryGate(long cutoff) {
            long drawn = Time.sub(recoveryAt, recoverySampled);
            return cutoff < recoveryAt && drawn < cutoff ? cutoff : recoveryAt;
        }

        private void resetRecovery() {
            recoveryNominal = recoverySampled = recoveryAt = 0;
        }
        private final EnumMap<SessionControl.Blocking, Long> suppressions = new EnumMap<>(SessionControl.Blocking.class);
        // The start opportunity last counted per demand owner and slot, counted once per opportunity. Owners are
        // weakly held: an ended demand owner's records go with it.
        private final java.util.WeakHashMap<Object, java.util.Map<Long, Long>> counted = new java.util.WeakHashMap<>();

        /** Records the opportunity as counted; false when it was already. */
        private boolean firstCount(StartOpportunity opportunity) {
            var slots = counted.computeIfAbsent(opportunity.owner(), owner -> new java.util.HashMap<>());
            Long epoch = slots.put(opportunity.slot(), opportunity.epoch());
            return epoch == null || epoch != opportunity.epoch();
        }

        private void suppress(SessionControl.Blocking reason) { suppressions.compute(reason, (key, count) -> count == null ? 1 : increment(count)); }
    }

    private final Config config;
    private final ClockDomain domain;
    private final Supplier<Instant> wallClock;
    private final LongSupplier clock;
    /** Uniform draws in [0, 1]. */
    private final java.util.function.DoubleSupplier random;
    private final io.zmux.internal.loop.SerialCallbacks sampler = new io.zmux.internal.loop.SerialCallbacks();
    /** The recovery cadence's nominal sequence: 1, 2, 4 ... 60 s. */
    static final Backoff RECOVERY_BACKOFF = Backoff.defaults().withRange(Duration.ofSeconds(1), Duration.ofSeconds(60));
    private final HashMap<Key, Entry> entries = new HashMap<>();
    private final Map<io.zmux.carrier.CarrierFaultException.Episode, java.util.Set<Key>> physicalFaults = new java.util.WeakHashMap<>();
    // Pinning state: written only by the setters below, which relink the entry.
    private final HashMap<Key, Attempt> inFlight = new HashMap<>();
    /** Unpinned resident keys, least recently used first. */
    private final java.util.LinkedHashSet<Key> evictable = new java.util.LinkedHashSet<>();
    private long evictions, importTruncated;
    private final java.util.concurrent.CopyOnWriteArrayList<Runnable> changeListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final java.util.concurrent.CopyOnWriteArrayList<CooldownListener> cooldownListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final java.util.concurrent.atomic.AtomicLong droppedCooldownEvents = new java.util.concurrent.atomic.AtomicLong();
    private Instant wallFloor = UNSET;
    private long lastEpisode;

    final class Attempt implements AutoCloseable {
        private final Key candidate;
        private final boolean recovery;
        private final HostGates host;
        private final long cutoff;
        private boolean started, closed;
        // The failing owner can replan as soon as the attempt ends, before its asynchronous
        // cadence draw commits. Other owners still see the previously committed deadline.
        private Object unsettledOwner;
        private long blockedUntil;

        private Attempt(Key candidate, boolean recovery, HostGates host, long cutoff) {
            this.candidate = candidate;
            this.recovery = recovery;
            this.host = host;
            this.cutoff = cutoff;
        }

        boolean start() { return startReason() == null; }

        Suppression startReason() { return startReason(false, false); }

        /** The session's Join refusal backoff and the attempt's deadline join the gates at opener entry. */
        Suppression startReason(boolean refusal, boolean expired) {
            synchronized (CarrierCache.this) {
                var entry = entries.get(candidate);
                long now = clock.getAsLong();
                if (closed || started) return Suppression.STALE;
                use(candidate, entry);
                long after = host.dialAfter();
                // The same fixed order as at reservation; the in-flight token is this attempt's own.
                var reason = gate(candidate, entry, now, recovery, cutoff, after, host.degradedUntil(),
                        refusal ? Time.NEVER : host.refusalUntil(), false).reason();
                if (reason == null && expired) reason = Suppression.DEADLINE;
                if (reason == Suppression.DIAL_AFTER) blockedUntil = after;
                if (reason != null) return reason;
                entry.attemptedStarts = increment(entry.attemptedStarts);
                started = true;
                return null;
            }
        }

        long blockedUntil() {
            synchronized (CarrierCache.this) { return blockedUntil; }
        }

        long recoveryCutoff() { return cutoff; }

        boolean started() {
            synchronized (CarrierCache.this) {
                return started;
            }
        }

        void report(Outcome outcome, long at, boolean cooldown) { report(outcome, at, cooldown, null); }

        void report(Outcome outcome, long at, boolean cooldown, Outage outage) { report(outcome, at, cooldown, outage, null); }

        /** {@code peerRetry}: the authenticated peer retry the same failure carried, committed with it; null for none. */
        void report(Outcome outcome, long at, boolean cooldown, Outage outage, Duration peerRetry) {
            update(candidate, outcome, Observation.NOW.withAt(ACCESS.wallTime(domain, at)),
                    null, cooldown && outcome == Outcome.FAILED, true, outage, peerRetry);
        }

        void cooldownOnly(Outage outage, Duration peerRetry) {
            synchronized (CarrierCache.this) {
                var anchor = new Anchor(now(), clock.getAsLong(), 0);
                Entry entry = entry(candidate);
                use(candidate, entry);
                cool(candidate, entry, anchor, Outcome.FAILED, null, outage);
                if (peerRetry != null) retryAfter(entry, peerRetry);
                evict(candidate);
            }
            signalChange();
        }

        CompletableFuture<Void> terminal(boolean confirmed, boolean candidateFailure, long at) {
            return terminal(confirmed, candidateFailure, at, null);
        }

        CompletableFuture<Void> terminal(boolean confirmed, boolean candidateFailure, long at, Outage outage) {
            return terminal(confirmed, candidateFailure, at, outage, null);
        }

        CompletableFuture<Void> terminal(boolean confirmed, boolean candidateFailure, long at, Outage outage, Object owner) {
            Entry drawnFor;
            synchronized (CarrierCache.this) {
                if (!started || closed) return CompletableFuture.completedFuture(null);
                Entry entry = entries.get(candidate);
                if (confirmed) entry.resetRecovery();
                if (!recovery || !candidateFailure || confirmed || entry.recoveryOwners.isEmpty()) {
                    return CompletableFuture.completedFuture(null);
                }
                unsettledOwner = owner;
                drawnFor = entry;
            }
            // RecoveryCadence, one commit: the fraction is drawn first, off the lock; the advance (nominal, sampled
            // wait, retry time and the outage journal's undo record) is written in one critical section after the
            // recheck, so no observer sees a nominal without its wait. A failed recheck discards the fraction.
            var settled = new CompletableFuture<Void>();
            sampler.execute(() -> {
                double u = fraction();
                boolean advanced = false;
                synchronized (CarrierCache.this) {
                    Entry entry = entries.get(candidate);
                    unsettledOwner = null;
                    // The recheck: the same key, demand remains, and the failure was not retracted meanwhile.
                    if (entry == drawnFor && !entry.recoveryOwners.isEmpty() && (outage == null || !outage.retracted)) {
                        advanceRecovery(entry, at, u, outage);
                        advanced = true;
                    }
                }
                settled.complete(null);
                if (advanced) signalChange();
            });
            return settled;
        }

        /** The one advance of a key's recovery cadence; callers hold the cache monitor. */
        private void advanceRecovery(Entry entry, long at, double u, Outage outage) {
            long nominal = ACCESS.nextNominal(RECOVERY_BACKOFF, entry.recoveryNominal);
            long sampled = ACCESS.fullJitter(RECOVERY_BACKOFF, nominal, u);
            if (outage != null && outage.live() != null) {
                var undo = outage.undo(candidate, entry);
                if (!undo.recovered) {
                    undo.recovered = true;
                    undo.recoveryNominal = entry.recoveryNominal;
                    undo.recoverySampled = entry.recoverySampled;
                    undo.recoveryAt = entry.recoveryAt;
                }
                undo.lastNominal = nominal;
                undo.lastSampled = sampled;
                undo.lastAt = Time.add(at, sampled);
            }
            entry.recoveryNominal = nominal;
            entry.recoverySampled = sampled;
            entry.recoveryAt = Time.add(at, sampled);
        }

        @Override public void close() {
            synchronized (CarrierCache.this) {
                if (closed) return;
                closed = true;
                inFlight.remove(candidate, this);
                var entry = entries.get(candidate);
                if (entry != null) use(candidate, entry);
                evict(candidate);
            }
            signalChange();
        }
    }

    /** The resident entry for a key, created at the most recently used end. Callers hold the monitor. */
    private Entry entry(Key key) {
        var e = entries.get(key);
        if (e != null) return e;
        var created = new Entry();
        entries.put(key, created);
        evictable.add(key);
        return created;
    }

    private boolean pinned(Key key, Entry e) {
        return inFlight.containsKey(key) || !e.recoveryOwners.isEmpty() || !e.healthy.isEmpty();
    }

    /** Keeps the evictable order equal to the unpinned entries without moving an unpinned one. */
    private void relink(Key key, Entry e) {
        if (pinned(key, e)) evictable.remove(key);
        else evictable.add(key);
    }

    /** An operation named the key: an unpinned entry moves to the most recently used end. */
    private void use(Key key, Entry e) {
        evictable.remove(key);
        if (!pinned(key, e)) evictable.add(key);
    }

    private void addOwner(Key key, Entry e, Object owner) {
        e.recoveryOwners.add(owner);
        relink(key, e);
    }

    private boolean removeOwner(Key key, Entry e, Object owner) {
        boolean removed = e.recoveryOwners.remove(owner);
        relink(key, e);
        return removed;
    }

    private void addHealthy(Key key, Entry e, Object member, long since) {
        e.healthy.putIfAbsent(member, new HealthySince(since));
        relink(key, e);
    }

    private void removeHealthy(Key key, Entry e, Object member) {
        e.healthy.remove(member);
        relink(key, e);
    }

    /**
     * Evicts least recently used unpinned entries until the bound holds. The key the operation named is never
     * evicted by it. Callers hold the monitor.
     */
    private void evict(Key named) {
        while (entries.size() > config.maxEntries() && !evictable.isEmpty()) {
            Key oldest = Seq.first(evictable);
            if (oldest.equals(named)) return;
            remove(oldest);
        }
    }

    /** Whether the optional {@code maxAge} and {@code minWeight} rules keep the entry. */
    private boolean keep(Key key, Entry e, long now) {
        if (pinned(key, e) || e.cooling.until > now || e.peerUntil > now) return true;
        long maxAge = Time.nanos(config.maxAge());
        if (maxAge > 0) {
            boolean young = false;
            for (Anchor a : List.of(e.history.anchor, e.cooling.anchor, e.rtt.anchor, e.rate.anchor)) {
                if (!a.at.equals(UNSET) && a.age(now) < maxAge) {
                    young = true;
                    break;
                }
            }
            if (!young) return false;
        }
        History h = e.history;
        double weight = (h.get(Metric.SUCCESS) + h.get(Metric.FAILURE) + h.get(Metric.SURVIVED) + h.get(Metric.SHORT)
                + h.get(Metric.LATE)) * decay(h.anchor.age(now));
        return weight >= config.minWeight() || fresh(e.rtt, now) || fresh(e.rate, now);
    }

    /** Removes entries the retention rules no longer keep through the single removal path. */
    private void prune(long now) {
        if (config.maxAge().isZero() && config.minWeight() == 0) return;
        var doomed = new ArrayList<Key>();
        for (var row : entries.entrySet()) if (!keep(row.getKey(), row.getValue(), now)) doomed.add(row.getKey());
        for (Key key : doomed) remove(key);
    }

    /** The only removal path. */
    private void remove(Key key) {
        Entry e = entries.remove(key);
        evictable.remove(key);
        if (e.cancelHealth != null) e.cancelHealth.run();
        e.cancelHealth = null;
        e.healthDeadline = Time.NEVER;
        evictions = increment(evictions);
        long now = clock.getAsLong();
        if (e.cooling.level > 0 || e.cooling.until > now) {
            publish(new CarrierEvicted(key, now, e.cooling.level, e.cooling.until > now ? e.cooling.until : null));
        }
    }

    /** Resident entries, pinned entries and the removal counters. */
    public synchronized Stats stats() {
        return new Stats(entries.size(), entries.size() - evictable.size(), evictions, importTruncated);
    }

    /** Test hook: the evictable order holds exactly the unpinned resident entries. */
    synchronized boolean pinInvariant() {
        for (var row : entries.entrySet()) {
            if (evictable.contains(row.getKey()) == pinned(row.getKey(), row.getValue())) return false;
        }
        return evictable.size() <= entries.size() && entries.keySet().containsAll(evictable);
    }

    Runnable observeChanges(Runnable listener) {
        changeListeners.add(listener);
        return () -> changeListeners.remove(listener);
    }

    private void signalChange() { changeListeners.forEach(Runnable::run); }

    record Reservation(Attempt attempt, Suppression blocked) {}

    /**
     * A session's own timed gates for one candidate, in the cache's clock domain, 0 for none: the host's dial-after
     * ({@code dial_after}) and, for an ordinary start, the end of a needed direction's degradation, checked with
     * ordinary cooldown ({@code cooling}). Recovery ignores the degradation here; it only ranks.
     */
    @FunctionalInterface
    interface HostGates {
        long dialAfter();

        default long degradedUntil() { return 0; }

        default long refusalUntil() { return 0; }
    }

    /** {@code cutoff} is the session's latest useful recovery start; it caps the shared cadence wait. */
    synchronized Reservation acquire(String key, CarrierKind kind, String variant, boolean recovery, HostGates host,
                                     long cutoff) {
        Key candidate = key(key, kind, variant);
        var entry = entry(candidate);
        use(candidate, entry);
        long now = clock.getAsLong();
        var blocked = gate(candidate, entry, now, recovery, cutoff, host.dialAfter(), host.degradedUntil(),
                host.refusalUntil(), true).reason();
        if (blocked != null) {
            evict(candidate);
            return new Reservation(null, blocked);
        }
        var attempt = new Attempt(candidate, recovery, host, cutoff);
        // The acquiring caller owns the attempt after the reservation is returned.
        try {
            inFlight.put(candidate, attempt);
            relink(candidate, entry);
            evict(candidate);
            return new Reservation(attempt, null);
        } catch (RuntimeException | Error failure) {
            attempt.close();
            throw failure;
        }
    }

    /**
     * The timed start gates of a key and its in-flight token, checked in their fixed order: the recovery
     * time gate ({@code recovery_wait}) or ordinary cooldown and, for an ordinary start, the session's direction
     * degradation ({@code cooling}), the latest peer retry
     * ({@code peer_retry}), a protocol Join refusal backoff ({@code refusal_backoff}), the host's dial-after
     * ({@code dial_after}), then the token ({@code in_flight}). The reason is the first that fails; the next possible
     * start is the latest time over every timed gate that fails, null when none does.
     */
    record Gate(Suppression reason, Long next) {
        static final Gate OPEN = new Gate(null, null);
    }

    private Gate gate(Key key, Entry entry, long now, boolean recovery, long cutoff, long dialAfter, long degradedUntil,
                      long refusalUntil, boolean token) {
        Suppression reason = null;
        long next = Long.MIN_VALUE;
        if (entry != null) {
            var cooling = entry.cooling;
            long wait = recovery ? entry.recoveryGate(cutoff) : cooling.refused ? 0 : cooling.until;
            if (now < wait) {
                reason = recovery ? Suppression.RECOVERY_WAIT : Suppression.COOLING;
                next = wait;
            }
        }
        if (!recovery && now < degradedUntil) {
            if (reason == null) reason = Suppression.COOLING;
            next = Math.max(next, degradedUntil);
        }
        if (entry != null) {
            var cooling = entry.cooling;
            if (now < entry.peerUntil) {
                if (reason == null) reason = Suppression.PEER_RETRY;
                next = Math.max(next, entry.peerUntil);
            }
            if (!recovery && cooling.refused && now < cooling.until) {
                if (reason == null) reason = Suppression.REFUSAL_BACKOFF;
                next = Math.max(next, cooling.until);
            }
        }
        if (now < refusalUntil) {
            if (reason == null) reason = Suppression.REFUSAL_BACKOFF;
            next = Math.max(next, refusalUntil);
        }
        if (now < dialAfter) {
            if (reason == null) reason = Suppression.DIAL_AFTER;
            next = Math.max(next, dialAfter);
        }
        if (reason == null && token && inFlight.containsKey(key)) return new Gate(Suppression.ALREADY_IN_FLIGHT, null);
        return reason == null ? Gate.OPEN
                : new Gate(reason, next == Time.NEVER ? null : next);
    }

    /**
     * The gates of a start not yet reserving: {@code dialAfter} is the host's time for the candidate (0: none);
     * {@code token} includes the key's in-flight token.
     */
    synchronized Gate gate(String key, CarrierKind kind, String variant, boolean recovery, long cutoff, long dialAfter,
                           long degradedUntil, boolean token) {
        return gate(key, kind, variant, recovery, cutoff, dialAfter, degradedUntil, 0, token);
    }

    synchronized Gate gate(String key, CarrierKind kind, String variant, boolean recovery, long cutoff, long dialAfter,
                           long degradedUntil, long refusalUntil, boolean token) {
        Key id = key(key, kind, variant);
        var entry = entries.get(id);
        if (entry != null) use(id, entry);
        return gate(id, entry, clock.getAsLong(), recovery, cutoff, dialAfter, degradedUntil, refusalUntil, token);
    }

    /** The first failing gate without a host dial-after, the in-flight token included; null when the key may start. */
    synchronized Suppression admission(String key, CarrierKind kind, String variant, boolean recovery) {
        return admission(key, kind, variant, recovery, Time.NEVER);
    }

    synchronized Suppression admission(String key, CarrierKind kind, String variant, boolean recovery, long cutoff) {
        return gate(key, kind, variant, recovery, cutoff, 0, 0, true).reason();
    }

    /** Whether the key holds the shared token, and whether its holder has not yet started its opener. */
    record KeyState(boolean inFlight, boolean reserved) {}

    synchronized KeyState keyState(String key, CarrierKind kind, String variant) {
        var holder = inFlight.get(key(key, kind, variant));
        return new KeyState(holder != null, holder != null && !holder.started);
    }

    synchronized boolean recoveryDue(Key key) {
        var entry = entries.get(key);
        return entry == null || clock.getAsLong() >= entry.recoveryAt;
    }

    /**
     * One start opportunity of a demand owner: the owner's identity (a takeover hands it on), its plan epoch, and a
     * slot telling apart the starts of one opportunity that wait at once (the further starts of an affinity quota
     * behind its attempt); 0 otherwise.
     */
    record StartOpportunity(Object owner, long epoch, long slot) {
        StartOpportunity { Objects.requireNonNull(owner); }
    }

    /**
     * Counts a blocked start once per (key, demand owner, opportunity): the one place of the once-per-opportunity
     * rule; callers report every blocked start and never deduplicate. A recovery start ({@code
     * recovery} names its demand owner) counts only while that demand holds the key and its start is due: the later
     * of the effective recovery time gate at {@code cutoff} and {@code stagger}, the race stagger its transaction
     * applies (0 for none). Waiting for either is a scheduled delay, no suppression.
     */
    synchronized void suppressStart(Key id, StartOpportunity opportunity, SessionControl.Blocking reason, Object recovery,
                                    long cutoff, long stagger) {
        var entry = entry(id);
        try {
            if (recovery != null) {
                var holder = inFlight.get(id);
                if (!entry.recoveryOwners.contains(recovery) || (holder != null && holder.unsettledOwner == recovery)
                        || reason == SessionControl.Blocking.RECOVERY_WAIT
                        || clock.getAsLong() < Math.max(entry.recoveryGate(cutoff), stagger)) return;
            }
            if (entry.firstCount(opportunity)) entry.suppress(reason);
        } finally {
            use(id, entry);
            evict(id);
        }
    }

    /** The owner's opportunity on the key ended: its next blocked start there counts again. */
    synchronized void endOpportunity(Key id, Object owner) {
        var entry = entries.get(id);
        if (entry != null) entry.counted.remove(owner);
    }

    /**
     * Observes future commits. The listener runs off the committing thread, one event at a time in commit order. A
     * listener {@value CooldownListener#BUFFER} events behind misses new ones until it catches up; a listener that
     * throws is removed. Closing the registration stops delivery.
     */
    public Cancellation.Registration onCooldownEvent(java.util.function.Consumer<? super CooldownEvent> listener) {
        var l = new CooldownListener(Objects.requireNonNull(listener, "listener"), cooldownListeners);
        cooldownListeners.add(l);
        return l::close;
    }

    /** Number of event deliveries dropped for listeners that fell behind their buffers. */
    public long droppedCooldownEvents() { return droppedCooldownEvents.get(); }

    /** Returns current counters and wait for the candidate's shared cache key. */
    public synchronized RetryMetrics retryMetrics(String key, CarrierKind kind, String variant) {
        var entry = entries.get(key(key, kind, variant));
        if (entry == null) return new RetryMetrics(0, 0, Duration.ZERO, Duration.ZERO, null, Map.of(), Optional.empty(), Duration.ZERO);
        var cooling = entry.cooling;
        long now = clock.getAsLong();
        return new RetryMetrics(entry.attemptedStarts, entry.faults, Duration.ofNanos(entry.recoveryNominal),
                Duration.ofNanos(entry.recoverySampled), entry.recoveryNominal == 0 ? null : entry.recoveryAt,
                entry.suppressions, cooling.nominal != 0 || cooling.level != 0
                        ? Optional.of(Duration.ofNanos(cooling.anchor.age(now))) : Optional.empty(),
                Duration.ofNanos(Math.max(0, Time.sub(cooling.until, now))));
    }

    private static long increment(long count) { return count == Long.MAX_VALUE ? count : count + 1; }

    private void publish(CooldownEvent event) {
        for (var l : cooldownListeners) if (!l.offer(event)) droppedCooldownEvents.updateAndGet(CarrierCache::increment);
    }

    /** One listener's bounded queue, drained by one short task at a time. */
    private static final class CooldownListener implements Runnable {
        static final int BUFFER = 256;
        private final java.util.function.Consumer<? super CooldownEvent> listener;
        private final java.util.Collection<CooldownListener> registry;
        private final java.util.concurrent.ArrayBlockingQueue<CooldownEvent> queue = new java.util.concurrent.ArrayBlockingQueue<>(BUFFER);
        private final java.util.concurrent.atomic.AtomicBoolean scheduled = new java.util.concurrent.atomic.AtomicBoolean();
        private volatile boolean closed;

        CooldownListener(java.util.function.Consumer<? super CooldownEvent> listener, java.util.Collection<CooldownListener> registry) {
            this.listener = listener;
            this.registry = registry;
        }

        /** Queues the event; false when the buffer is full. */
        boolean offer(CooldownEvent event) {
            if (closed) return true;
            if (!queue.offer(event)) return false;
            if (scheduled.compareAndSet(false, true)) io.zmux.internal.platform.ZmuxThreads.execute("zmux-cooldown-events", this);
            return true;
        }

        @Override public void run() {
            do {
                for (CooldownEvent e; !closed && (e = queue.poll()) != null; ) {
                    try {
                        listener.accept(e);
                    } catch (Throwable failure) {
                        close();
                        if (failure instanceof Error error) throw error;
                    }
                }
                scheduled.set(false);
            } while (!closed && !queue.isEmpty() && scheduled.compareAndSet(false, true));
        }

        void close() {
            closed = true;
            registry.remove(this);
            queue.clear();
        }
    }

    synchronized long recoveryDelay(String key, CarrierKind kind, String variant, long cutoff) {
        Entry entry = entries.get(key(key, kind, variant));
        return entry == null ? 0 : Math.max(0, Time.sub(Math.max(entry.recoveryGate(cutoff), entry.peerUntil),
                clock.getAsLong()));
    }

    /** The owners whose recovery demand holds the key's cadence. */
    synchronized int recoveryDemands(String key, CarrierKind kind, String variant) {
        var entry = entries.get(key(key, kind, variant));
        return entry == null ? 0 : entry.recoveryOwners.size();
    }

    synchronized void recoveryDemand(Key key, Object owner, boolean wanted) {
        var entry = wanted ? entry(key) : entries.get(key);
        if (entry == null) return;
        if (wanted) addOwner(key, entry, owner);
        else if (removeOwner(key, entry, owner) && entry.recoveryOwners.isEmpty()) entry.resetRecovery();
        use(key, entry);
        evict(key);
    }

    public CarrierCache() { this(Config.DEFAULT); }

    public CarrierCache(Config config) { this(config, ClockDomain.system()); }

    public CarrierCache(Config config, ClockDomain domain) {
        this(config, domain, () -> ACCESS.wallTime(domain), domain::now, () -> ThreadLocalRandom.current().nextDouble());
    }

    // Standalone cache tests supply sample times directly. Controller caches use their domain for both readings and timers.
    CarrierCache(Config config, Supplier<Instant> wallClock, LongSupplier clock, java.util.function.DoubleSupplier random) {
        this(config, ClockDomain.system(), wallClock, clock, random);
    }

    /** A cache whose backoff jitter draws from random: uniform values in [0, 1]. */
    public CarrierCache(Config config, ClockDomain domain, java.util.function.DoubleSupplier random) {
        this(config, domain, () -> ACCESS.wallTime(domain), domain::now, Objects.requireNonNull(random));
    }

    private CarrierCache(Config config, ClockDomain domain, Supplier<Instant> wallClock, LongSupplier clock,
                         java.util.function.DoubleSupplier random) {
        this.config = Objects.requireNonNull(config);
        this.domain = domain;
        this.wallClock = wallClock;
        this.clock = clock;
        this.random = random;
    }

    ClockDomain domain() { return domain; }

    public Config config() { return config; }

    private Instant now() {
        Instant reading = wallClock.get();
        if (reading.isAfter(wallFloor)) wallFloor = reading;
        return wallFloor;
    }

    private static Key key(String key, CarrierKind kind, String variant) {
        return new Key(key, kind, variant);
    }

    private static double seconds(Duration d) { return d.getSeconds() + d.getNano() / 1e9; }

    private static long wallAge(Instant at, Instant now) {
        return at.equals(UNSET) || at.isAfter(now) ? 0 : Time.nanos(Duration.between(at, now));
    }

    private double decay(long age) {
        return Math.pow(2, -(double) age / config.halfLife().toNanos());
    }

    /** A sample's own validity, else the performance window. */
    private long validity(Performance sample) {
        return sample.validity > 0 ? sample.validity : config.performanceWindow().toNanos();
    }

    /** A sample is evidence while its age is below its validity; at the boundary it is gone. */
    private boolean fresh(Performance sample, long now) {
        return !sample.anchor.at.equals(UNSET) && sample.anchor.age(now) < validity(sample);
    }

    private double performance(Performance sample, long now, double reference, boolean inverse, boolean rtt) {
        if (!fresh(sample, now)) return 1;
        double value = rtt ? scoreRtt(sample.value) : sample.value;
        return Num.clamp(inverse ? reference / Math.max(1e-9, value) : value / reference, .5, 2);
    }

    /** The RTT in seconds the score uses: the measured value mapped by the configured quantizer; a non-positive result keeps it. */
    private double scoreRtt(double seconds) {
        UnaryOperator<Duration> q = config.quantizeRtt();
        if (q == null) return seconds;
        Duration mapped = q.apply(Duration.ofNanos(Math.round(seconds * 1e9)));
        return mapped != null && mapped.compareTo(java.time.Duration.ZERO) > 0 ? seconds(mapped) : seconds;
    }

    private Optional<Measurement> measurement(Performance sample, long now) {
        if (!fresh(sample, now)) return Optional.empty();
        return Optional.of(new Measurement(sample.value, Duration.ofNanos(sample.anchor.age(now)), Duration.ofNanos(validity(sample)),
                Optional.ofNullable(sample.source)));
    }

    public Score score(String key, CarrierKind kind, String variant) {
        return scoreAt(key(key, kind, variant), clock.getAsLong());
    }

    synchronized Score scoreAt(Key key, long now) {
        var entry = entries.get(key);
        if (entry != null) use(key, entry);
        if (entry != null && !keep(key, entry, now)) entry = null;
        if (entry == null) return new Score(.125, .125, 0, 0, 0, Duration.ZERO, Optional.empty(), Duration.ZERO, 0, .5, .5, Optional.empty(), Optional.empty());
        History h = entry.history;
        long age = h.anchor.age(now);
        double factor = decay(age);
        double success = h.get(Metric.SUCCESS) * factor, failure = h.get(Metric.FAILURE) * factor;
        double survived = h.get(Metric.SURVIVED) * factor, shortDrop = h.get(Metric.SHORT) * factor;
        double dropWindow = seconds(config.dropWindow());
        double frequency = h.get(Metric.LATE) * factor / (dropWindow + h.get(Metric.LIFETIME) * factor);
        double stability = (1 + survived) / (2 + survived + shortDrop) / (1 + frequency * dropWindow);
        double handshake = (1 + success) / (2 + success + failure);
        double reliability = handshake * stability * stability;
        double value = reliability * Math.sqrt(performance(entry.rtt, now, .1, true, true) * performance(entry.rate, now, RATE_REFERENCE, false, false));
        long remaining = Math.max(0, Time.sub(entry.cooling.until, now));
        return new Score(value, reliability, h.attempts, success + failure, success, Duration.ofNanos(age),
                remaining > 0 ? Optional.of(Duration.ofNanos(remaining)) : Optional.empty(),
                Duration.ofNanos(entry.cooling.nominal), entry.cooling.level, handshake, stability, measurement(entry.rtt, now), measurement(entry.rate, now));
    }

    private static long remaining(Entry entry, long now) {
        return Math.max(0, Time.sub(Math.max(entry.cooling.until, entry.peerUntil), now));
    }

    public boolean backingOff(String key, CarrierKind kind) { return backingOff(key, kind, ""); }
    public boolean backingOff(String key, CarrierKind kind, String variant) { return retryDelay(key, kind, variant) != 0; }
    public boolean usable(String key, CarrierKind kind) { return usable(key, kind, ""); }
    public boolean usable(String key, CarrierKind kind, String variant) {
        Score score = score(key, kind, variant);
        return score.successWeight() > 0 && !backingOff(key, kind, variant);
    }

    synchronized long retryDelay(String key, CarrierKind kind, String variant) {
        Entry entry = entries.get(key(key, kind, variant));
        return entry == null ? 0 : remaining(entry, clock.getAsLong());
    }

    /**
     * The time from which a quota return hold counts: the later of the latest committed fault and the ordinary
     * retry time, {@code null} without either, or {@link Time#NEVER} while a retry time is still being drawn.
     */
    synchronized Long returnSince(Key key) {
        Entry entry = entries.get(key);
        if (entry == null) return null;
        if (entry.cooling.until == Time.NEVER) return Time.NEVER;
        long since = since(entry.cooling);
        return since == Long.MIN_VALUE ? null : since;
    }

    private static long since(Cooling c) {
        long since = c.faultAt == Time.NEVER ? Long.MIN_VALUE : c.faultAt;
        return c.until == 0 || c.until == Time.NEVER ? since : Math.max(since, c.until);
    }

    synchronized String url(String key, CarrierKind kind, String variant) {
        Entry entry = entries.get(key(key, kind, variant));
        return entry == null ? "" : entry.url;
    }

    void record(String key, CarrierKind kind, String variant, boolean ok, HttpTarget target) {
        String redirect = null;
        if (target != null) {
            if (ok) redirect = target.url().equals(target.base()) ? "" : target.url();
            else target.reset();
        }
        update(key(key, kind, variant), ok ? Outcome.USABLE : Outcome.FAILED, Observation.NOW, redirect, true);
    }

    public void report(String key, CarrierKind kind, String variant, Outcome outcome) {
        report(key, kind, variant, outcome, Observation.NOW);
    }

    /**
     * For SURVIVED the observation time (now by default) ends the window.
     * The member joined one configured drop window earlier.
     */
    public void report(String key, CarrierKind kind, String variant, Outcome outcome, Observation observation) {
        if (outcome == Outcome.SURVIVED) observation = observation.withDuration(config.dropWindow());
        update(key(key, kind, variant), outcome, observation, null, true);
    }

    // A takeover preserves the original window even across caches.
    void reportMember(Key key, Outcome outcome, Observation observation) {
        update(key, outcome, observation, null, true);
    }

    /** Scoring evidence without a cooldown round, for host-contract drivers. */
    void reportScore(Key key, Outcome outcome) { update(key, outcome, Observation.NOW, null, false); }

    void reportFault(String key, CarrierKind kind, String variant, Outcome outcome, Instant at,
                     io.zmux.carrier.CarrierFaultException.Episode episode, Outage outage) {
        synchronized (this) {
            Key id = key(key, kind, variant);
            boolean sample = episode == null || physicalFaults.computeIfAbsent(episode, ignored -> new java.util.HashSet<>()).add(id);
            commit(id, outcome, Observation.NOW.withAt(at), null, sample, null, outage);
            evict(id);
        }
        signalChange();
    }

    void retryAfter(String key, CarrierKind kind, String variant, Duration retry) {
        synchronized (this) {
            Key id = key(key, kind, variant);
            var entry = entry(id);
            use(id, entry);
            evict(id);
            retryAfter(entry, retry);
        }
        signalChange();
    }

    private void retryAfter(Entry entry, Duration retry) {
        entry.peerUntil = Math.max(entry.peerUntil, Time.add(clock.getAsLong(), Time.nanos(retry)));
    }

    private void update(Key key, Outcome outcome, Observation observation, String redirect, boolean startCooldown) {
        update(key, outcome, observation, redirect, startCooldown, false, null, null);
    }

    /** One commit: the outcome and, when it carried one, the peer's retry time; observers see both or neither. */
    private void update(Key key, Outcome outcome, Observation observation, String redirect, boolean startCooldown,
                        boolean ownerCommit, Outage outage, Duration peerRetry) {
        boolean needsDraw = startCooldown && switch (outcome) {
            case FAILED, REJECTED, SHORT_DROP, LATE_DROP -> true;
            default -> false;
        };
        var backoff = config.backoff();
        Double draw = null;
        if (needsDraw && !ownerCommit && (backoff.jitter() != 0 || backoff.upwardJitter() != 0)) {
            if (io.zmux.internal.loop.SerialCallbacks.onContext(sampler)) draw = 1.0;
            else {
                var sampled = new CompletableFuture<Double>();
                sampler.execute(() -> sampled.complete(fraction()));
                draw = sampled.join();
            }
        }
        synchronized (this) {
            commit(key, outcome, observation, redirect, startCooldown, draw, outage);
            if (peerRetry != null) retryAfter(entry(key), peerRetry);
            evict(key);
        }
        signalChange();
    }

    private double fraction() {
        try {
            double value = random.getAsDouble();
            return Double.isFinite(value) && value >= 0 && value <= 1 ? value : 1;
        } catch (RuntimeException | Error callbackFailure) {
            return 1;
        }
    }

    private long sample(long nominal, double down, double up) {
        return RetryTiming.sample(nominal, down, up, fraction());
    }

    private void commit(Key key, Outcome outcome, Observation observation, String redirect, boolean startCooldown, Double draw,
                        Outage outage) {
        Instant wall = now();
        long nano = clock.getAsLong();
        Instant at = observation.at == null ? wall : observation.at;
        if (at.isAfter(wall)) throw new IllegalArgumentException("future observation");
        Anchor now = new Anchor(wall, nano, 0);
        long observationAge = wallAge(at, wall);
        prune(nano);
        Entry e = entry(key);
        use(key, e);
        switch (outcome) {
            case USABLE, FAILED, REJECTED, SURVIVED, SHORT_DROP, LATE_DROP, LIFETIME -> e.history.advance(now, decay(e.history.anchor.age(nano)));
            case PERFORMANCE, RECOVERED -> { }
        }
        double w = decay(observationAge);
        if (outage != null) outage = outage.live();
        if (outage != null) journal(outage.undo(key, e), outcome, w, nano);
        switch (outcome) {
            case USABLE -> {
                if (e.history.attempts < Long.MAX_VALUE) e.history.attempts++;
                e.history.add(Metric.SUCCESS, w);
                if (redirect != null) e.url = redirect;
            }
            case FAILED, REJECTED -> {
                if (e.history.attempts < Long.MAX_VALUE) e.history.attempts++;
                e.history.add(Metric.FAILURE, w);
                if (startCooldown) cool(key, e, now, outcome, draw, outage);
                e.url = "";
            }
            case SURVIVED -> {
                e.history.add(Metric.SURVIVED, w);
                if (Time.add(observationAge, observation.duration.toNanos()) <= e.cooling.anchor.age(nano)) {
                    resetCooldown(key, e, now);
                }
            }
            case SHORT_DROP, LATE_DROP -> {
                e.history.add(outcome == Outcome.SHORT_DROP ? Metric.SHORT : Metric.LATE, w);
                if (startCooldown) cool(key, e, now, outcome, draw, outage);
            }
            case LIFETIME -> {
                double decayRate = Math.log(2) / seconds(config.halfLife());
                e.history.add(Metric.LIFETIME, w * -Math.expm1(-decayRate * seconds(observation.duration)) / decayRate);
            }
            case PERFORMANCE -> {
                Anchor sample = new Anchor(at, nano, observationAge);
                if (observation.rtt != null && sample.newerThan(e.rtt.anchor)) e.rtt = new Performance(sample, seconds(observation.rtt), Time.nanos(observation.validFor), observation.source);
                if (observation.rate > 0 && sample.newerThan(e.rate.anchor)) e.rate = new Performance(sample, observation.rate, Time.nanos(observation.validFor), observation.source);
            }
            case RECOVERED -> {
                if (observation.duration.compareTo(config.healthReset()) >= 0
                        && (e.cooling.anchor.at.equals(UNSET)
                        || Time.add(observationAge, Time.nanos(observation.duration)) <= e.cooling.anchor.age(nano))) {
                    resetCooldown(key, e, now);
                }
            }
        }
    }

    synchronized void memberHealth(Key key, Object member, Long since) {
        // An unhealthy observation of an absent key creates nothing.
        Entry entry = since == null ? entries.get(key) : entry(key);
        if (entry == null) return;
        if (since == null) removeHealthy(key, entry, member);
        else addHealthy(key, entry, member, since);
        use(key, entry);
        armHealth(key, entry);
        evict(key);
    }

    private void armHealth(Key key, Entry entry) {
        long next = Time.NEVER;
        var cooling = entry.cooling;
        if (cooling.nominal != 0 || cooling.level != 0) {
            long fault = Time.sub(cooling.anchor.nano, cooling.anchor.initialAge);
            for (var health : entry.healthy.values()) {
                long start = health.time();
                next = Math.min(next, Time.add(Math.max(fault, start), config.healthReset().toNanos()));
            }
        }
        if (entry.healthDeadline == next) return;
        if (entry.cancelHealth != null) entry.cancelHealth.run();
        entry.healthDeadline = next;
        long deadline = next;
        entry.cancelHealth = next == Time.NEVER ? null : domain.schedule(next, () -> {
            synchronized (CarrierCache.this) {
                if (entry.healthDeadline != deadline || clock.getAsLong() < deadline) return;
                resetCooldown(key, entry, new Anchor(now(), clock.getAsLong(), 0));
            }
            signalChange();
        });
    }

    /**
     * Clears the key's ordinary cooldown (level, backoff, retry time and short-drop marks) and its recovery cadence
     * at once. Scoring history, the peer retry deadline and an in-flight attempt are kept.
     * Hosts call it when the network changes.
     *
     * @return whether any state was cleared
     */
    public boolean resetCooldown(String key, CarrierKind kind, String variant) {
        boolean cleared;
        synchronized (this) {
            Key id = key(key, kind, variant);
            Entry entry = entries.get(id);
            cleared = entry != null && clearCooldown(id, entry);
        }
        if (cleared) signalChange();
        return cleared;
    }

    /** Applies {@link #resetCooldown} to every key and returns how many had state to clear. */
    public int resetCooldowns() {
        int cleared = 0;
        synchronized (this) {
            for (var row : entries.entrySet()) if (clearCooldown(row.getKey(), row.getValue())) cleared++;
        }
        if (cleared != 0) signalChange();
        return cleared;
    }

    private boolean clearCooldown(Key key, Entry entry) {
        var now = new Anchor(now(), clock.getAsLong(), 0);
        boolean cleared = resetCooldown(key, entry, now);
        if (!entry.cooling.shortDrops.isEmpty()) {
            entry.cooling.shortDrops.clear();
            entry.cooling.anchor = now;
            cleared = true;
        }
        if (entry.recoveryNominal != 0 || entry.recoveryAt != 0) {
            entry.resetRecovery();
            cleared = true;
        }
        return cleared;
    }

    private boolean resetCooldown(Key key, Entry entry, Anchor now) {
        var previous = entry.cooling;
        if (previous.level == 0 && previous.nominal == 0) return false;
        entry.cooling = new Cooling();
        entry.cooling.anchor = now;
        entry.cooling.shortDrops.addAll(previous.shortDrops);
        long since = since(previous);
        entry.cooling.faultAt = since == Long.MIN_VALUE ? Time.NEVER : since;
        armHealth(key, entry);
        publish(new CooldownReset(key, previous.episode, now.nano));
        return true;
    }

    private void journal(Undo u, Outcome outcome, double weight, long nano) {
        if (u.anchor != Time.NEVER) {
            double factor = decay(Math.max(0, nano - u.anchor));
            u.failure *= factor;
            u.shortDrop *= factor;
            u.lateDrop *= factor;
        }
        u.anchor = nano;
        switch (outcome) {
            case FAILED, REJECTED -> {
                u.failure += weight;
                u.attempts = increment(u.attempts);
            }
            case SHORT_DROP -> u.shortDrop += weight;
            case LATE_DROP -> u.lateDrop += weight;
            default -> { }
        }
    }

    private void cool(Key key, Entry entry, Anchor now, Outcome outcome, Double draw, Outage outage) {
        if (outage != null) outage = outage.live();
        Undo undo = outage == null ? null : outage.undo(key, entry);
        if (undo != null && outage.active) {
            undo.defer(outcome);
            return;
        }
        if (undo != null) {
            // A reset or another commit supersedes the earlier provisional rounds.
            if (undo.cooling == null || undo.episode != entry.cooling.episode) {
                undo.cooling = entry.cooling.copy();
                undo.rounds.clear();
            }
            undo.rounds.add(outcome);
        }
        var c = entry.cooling;
        Backoff backoff = config.backoff();
        long max = backoff.max().toNanos();
        long nominal = Math.max(backoff.min().toNanos(), RetryTiming.advance(c.nominal, max));
        if (outcome == Outcome.SHORT_DROP && config.shortDropResilient()) {
            c.shortDrops.removeIf(at -> at.age(now.nano) >= SHORT_WINDOW.toNanos());
            if (c.shortDrops.size() == 3) Seq.removeFirst(c.shortDrops);
            c.shortDrops.add(now);
            if (c.shortDrops.size() == 3) nominal = Math.max(nominal, SHORT_WINDOW.toNanos());
        }
        if (outcome == Outcome.REJECTED) nominal = max;
        lastEpisode = Math.incrementExact(lastEpisode);
        c.anchor = now;
        c.faultAt = now.nano;
        c.refused = outcome == Outcome.REJECTED;
        c.nominal = nominal;
        c.level = increment(c.level);
        c.episode = lastEpisode;
        if (undo != null) undo.episode = lastEpisode;
        c.until = Time.NEVER;
        entry.faults = increment(entry.faults);
        var reason = switch (outcome) {
            case SHORT_DROP -> CooldownReason.SHORT_DROP;
            case LATE_DROP -> CooldownReason.LATE_DROP;
            case REJECTED -> CooldownReason.REJECTED;
            default -> CooldownReason.ATTEMPT;
        };
        long base = nominal;
        long episode = c.episode;
        long level = c.level;
        if (draw != null || (backoff.jitter() == 0 && backoff.upwardJitter() == 0)) {
            completeCooldown(key, entry, c, now, reason, base, episode, level,
                    RetryTiming.sample(base, backoff.jitter(), backoff.upwardJitter(), draw == null ? 1.0 : draw));
        } else {
            sampler.execute(() -> {
                long sampled = sample(base, backoff.jitter(), backoff.upwardJitter());
                synchronized (this) { completeCooldown(key, entry, c, now, reason, base, episode, level, sampled); }
                signalChange();
            });
        }
    }

    private void completeCooldown(Key key, Entry entry, Cooling cooling, Anchor at, CooldownReason reason,
                                  long nominal, long episode, long level, long sampled) {
        long retry = Time.add(at.nano, sampled);
        if (entry.cooling == cooling && cooling.episode == episode) {
            cooling.until = retry;
            armHealth(key, entry);
        }
        publish(new CooldownStarted(key, episode, level, reason, at.nano, Duration.ofNanos(nominal),
                Duration.ofNanos(sampled), retry));
    }

    /** Encodes a snapshot for interchange. Process-local redirects are not persisted. */
    public synchronized byte[] export() {
        var out = new StringBuilder("{\"exported_at\":");
        time(out, now());
        out.append(",\"entries\":[");
        long nano = clock.getAsLong();
        var ordered = entries.entrySet().stream().filter(item -> {
            var e = item.getValue();
            if (!keep(item.getKey(), e, nano)) return false;
            return !e.history.anchor.at.equals(UNSET) || !e.cooling.anchor.at.equals(UNSET)
                    || !e.rtt.anchor.at.equals(UNSET) || !e.rate.anchor.at.equals(UNSET);
        }).sorted(Map.Entry.comparingByKey(KEY_ORDER)).collect(Lists.toList());
        for (var item : ordered) {
            if (out.charAt(out.length() - 1) != '[') out.append(',');
            Key key = item.getKey();
            Entry e = item.getValue();
            out.append("{\"key\":"); SnapshotJson.writeString(out, key.key);
            out.append(",\"kind\":"); SnapshotJson.writeString(out, key.kind.toString());
            out.append(",\"variant\":"); SnapshotJson.writeString(out, key.variant);
            out.append(",\"history\":{"); anchor(out, e.history.anchor, nano);
            out.append(",\"attempts\":").append(e.history.attempts);
            for (Metric metric : METRICS) out.append(",\"").append(metric.wire).append("\":").append(e.history.get(metric));
            out.append("},\"cooling\":{"); anchor(out, e.cooling.anchor, nano);
            out.append(",\"level\":").append(e.cooling.level)
                    .append(",\"nominal_ms\":").append(e.cooling.nominal / Time.MILLISECOND)
                    .append(",\"remaining_ms\":").append(exportedWait(e.cooling, nano) / Time.MILLISECOND);
            if (!e.cooling.shortDrops.isEmpty()) {
                out.append(",\"short\":[");
                for (Anchor t : e.cooling.shortDrops) {
                    if (out.charAt(out.length() - 1) != '[') out.append(',');
                    out.append('{');
                    anchor(out, t, nano);
                    out.append('}');
                }
                out.append(']');
            }
            out.append("},\"rtt_seconds\":"); performance(out, e.rtt, nano);
            out.append(",\"rate_bytes_per_second\":"); performance(out, e.rate, nano);
            out.append('}');
        }
        return out.append("]}").toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The exported wait. While the jitter draw of a new round is still pending its wait is unknown; the snapshot
     * then carries the longest wait the round can draw, never an unbounded one that the import rejects.
     */
    private long exportedWait(Cooling cooling, long nano) {
        long until = cooling.until;
        if (until == Time.NEVER) {
            var backoff = config.backoff();
            until = Time.add(cooling.anchor.nano(), RetryTiming.sample(cooling.nominal, backoff.jitter(), backoff.upwardJitter(), 1.0));
        }
        return Math.max(0, Time.sub(until, nano));
    }

    /** UTF-8 byte order (code point order) of key, kind and variant. */
    private static final Comparator<Key> KEY_ORDER = Comparator.comparing(Key::key, CarrierCache::compareUtf8)
            .thenComparing(k -> k.kind().toString(), CarrierCache::compareUtf8)
            .thenComparing(Key::variant, CarrierCache::compareUtf8);

    private static int compareUtf8(String a, String b) {
        int i = 0, j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i), y = b.codePointAt(j);
            if (x != y) return Integer.compare(x, y);
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }

    private static void time(StringBuilder out, Instant time) { out.append('"').append(SnapshotJson.formatTime(time)).append('"'); }

    private static void anchor(StringBuilder out, Anchor anchor, long now) {
        out.append("\"at\":"); time(out, anchor.at);
        out.append(",\"age_ns\":").append(anchor.age(now));
    }

    private static void performance(StringBuilder out, Performance p, long now) {
        out.append('{');
        anchor(out, p.anchor, now);
        out.append(",\"value\":").append(p.value);
        if (p.validity > 0) out.append(",\"valid_for_ns\":").append(p.validity);
        out.append('}');
    }

    /** Validates the entire interchange document before updating the cache. */
    public void importSnapshot(byte[] bytes) {
        if (bytes.length > config.maxImportBytes()) throw invalid(SnapshotError.LIMIT, "snapshot exceeds byte bound");
        SnapshotJson.Obj root;
        try {
            root = object(SnapshotJson.parse(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString()));
        } catch (java.nio.charset.CharacterCodingException | IllegalArgumentException e) {
            throw invalid(SnapshotError.FORMAT, "invalid snapshot JSON");
        }
        var exportTime = root.get("exported_at");
        if (exportTime == null) throw invalid(SnapshotError.FORMAT, "missing export time");
        Instant exported = instant(exportTime);
        if (exported.equals(UNSET)) throw invalid(SnapshotError.VALUE, "absent export time");
        var input = root.get("entries") == null ? List.<SnapshotJson.Value>of() : array(root.get("entries"));
        if (input.size() > config.maxImportEntries()) throw invalid(SnapshotError.LIMIT, "snapshot exceeds entry bound");
        var decoded = new HashMap<Key, Entry>();
        for (var item : input) {
            var doc = object(item);
            String kindText = stringField(doc, "kind");
            CarrierKind kind = java.util.Arrays.stream(CarrierKind.values()).filter(k -> k.toString().equals(kindText))
                    .findFirst().orElseThrow(() -> invalid(SnapshotError.VALUE, "unknown kind"));
            var key = key(stringField(doc, "key"), kind, stringField(doc, "variant"));
            if (decoded.putIfAbsent(key, decode(doc, exported)) != null) throw invalid(SnapshotError.VALUE, "duplicate key");
        }
        merge(decoded, exported);
        signalChange();
    }

    private Entry decode(SnapshotJson.Obj doc, Instant exported) {
        var e = new Entry();
        var h = snapshotField(doc, "history");
        e.history.anchor = decodeAnchor(h, exported);
        e.history.attempts = count(h.get("attempts"));
        for (Metric metric : METRICS) e.history.add(metric, measure(h.get(metric.wire)));
        var c = snapshotField(doc, "cooling");
        e.cooling.anchor = decodeAnchor(c, exported);
        long nominal = count(c.get("nominal_ms")), wait = count(c.get("remaining_ms"));
        long max = config.backoff().max().toMillis();
        long waitMax = ACCESS.maximumWait(config.backoff()) / Time.MILLISECOND;
        if (nominal > max || wait > waitMax) throw invalid(SnapshotError.VALUE, "invalid cooling bounds");
        e.cooling.level = count(c.get("level"));
        if (e.cooling.level != 0 && e.cooling.anchor.at.equals(UNSET))
            throw invalid(SnapshotError.VALUE, "cooldown level without timestamp");
        e.cooling.nominal = nominal * Time.MILLISECOND;
        e.cooling.until = wait * Time.MILLISECOND;
        if (c.get("short") != null) {
            var shortDrops = array(c.get("short"));
            if (shortDrops.size() > 3) throw invalid(SnapshotError.VALUE, "too many short drops");
            for (var drop : shortDrops) e.cooling.shortDrops.add(decodeAnchor(object(drop), exported));
        }
        e.rtt = decodePerformance(snapshotField(doc, "rtt_seconds"), exported);
        e.rate = decodePerformance(snapshotField(doc, "rate_bytes_per_second"), exported);
        return e;
    }

    private synchronized void merge(Map<Key, Entry> incoming, Instant exported) {
        long elapsed = wallAge(exported, now());
        long nano = clock.getAsLong();
        // New keys go to the cold end, oldest evidence first; rows the bound would evict at once are skipped.
        var fresh = incoming.entrySet().stream().filter(item -> !entries.containsKey(item.getKey()))
                .sorted(Comparator.comparing((Map.Entry<Key, Entry> item) -> newest(item.getValue()))
                        .thenComparing(Map.Entry.comparingByKey(KEY_ORDER)))
                .map(Map.Entry::getKey).collect(Lists.toList());
        long room = Math.max(0, (long) config.maxEntries() - entries.size());
        int skip = (int) Math.max(0, fresh.size() - room);
        importTruncated = Time.add(importTruncated, skip);
        if (skip < fresh.size()) {
            var order = new java.util.LinkedHashSet<>(fresh.subList(skip, fresh.size()));
            order.addAll(evictable);
            evictable.clear();
            evictable.addAll(order);
        }
        for (int i = skip; i < fresh.size(); i++) entries.put(fresh.get(i), new Entry());
        for (var item : incoming.entrySet()) {
            Entry s = item.getValue(), e = entries.get(item.getKey());
            if (e == null) continue;
            if (s.history.anchor.newerThan(e.history.anchor)) {
                s.history.anchor = s.history.anchor.reanchor(nano, elapsed);
                e.history = s.history;
            }
            if (s.cooling.anchor.newerThan(e.cooling.anchor)) {
                s.cooling.anchor = s.cooling.anchor.reanchor(nano, elapsed);
                s.cooling.shortDrops.replaceAll(drop -> drop.reanchor(nano, elapsed));
                s.cooling.until = Time.add(nano, Math.max(0, s.cooling.until - elapsed));
                e.cooling = s.cooling;
                armHealth(item.getKey(), e);
            }
            if (s.rtt.anchor.newerThan(e.rtt.anchor)) e.rtt = s.rtt.reanchor(nano, elapsed);
            if (s.rate.anchor.newerThan(e.rate.anchor)) e.rate = s.rate.reanchor(nano, elapsed);
        }
        prune(nano);
    }

    private static Instant newest(Entry e) {
        Instant at = e.history.anchor.at;
        for (Instant t : List.of(e.cooling.anchor.at, e.rtt.anchor.at, e.rate.anchor.at)) if (t.isAfter(at)) at = t;
        return at;
    }

    private static Anchor decodeAnchor(SnapshotJson.Obj doc, Instant exported) {
        Instant at = instant(doc.get("at"));
        SnapshotJson.Value ageField = doc.get("age_ns");
        if (ageField == null) return wallAnchor(at, exported);
        long age = count(ageField);
        if (at.equals(UNSET) && age != 0) throw invalid(SnapshotError.VALUE, "age without timestamp");
        return new Anchor(at, 0, age);
    }

    private static Anchor wallAnchor(Instant at, Instant exported) {
        if (at.isAfter(exported)) throw invalid(SnapshotError.VALUE, "future timestamp without age");
        return new Anchor(at, 0, wallAge(at, exported));
    }

    private static Performance decodePerformance(SnapshotJson.Obj p, Instant exported) {
        return new Performance(decodeAnchor(p, exported), measure(p.get("value")), count(p.get("valid_for_ns")), null);
    }

    private static SnapshotJson.Obj snapshotField(SnapshotJson.Obj doc, String field) {
        var v = doc.get(field);
        return v == null ? new SnapshotJson.Obj(List.of()) : object(v);
    }

    private static SnapshotJson.Obj object(SnapshotJson.Value v) {
        if (v instanceof SnapshotJson.Obj o) return o;
        throw invalid(SnapshotError.FORMAT, "expected object");
    }

    private static List<SnapshotJson.Value> array(SnapshotJson.Value v) {
        if (v instanceof SnapshotJson.Arr(var values)) return values;
        throw invalid(SnapshotError.FORMAT, "expected array");
    }

    private static long integer(SnapshotJson.Value v) {
        return switch (v) {
            case SnapshotJson.Int integer -> integer.value();
            default -> throw invalid(SnapshotError.FORMAT, "expected integer");
        };
    }

    private static String string(SnapshotJson.Value v) {
        if (v instanceof SnapshotJson.Str(String s)) return s;
        throw invalid(SnapshotError.FORMAT, "expected string");
    }

    private static String stringField(SnapshotJson.Obj doc, String field) {
        var v = doc.get(field);
        return v == null ? "" : string(v);
    }

    private static Instant instant(SnapshotJson.Value v) {
        if (v == null) return UNSET;
        Instant time = SnapshotJson.parseTime(string(v));
        if (time == null) throw invalid(SnapshotError.FORMAT, "invalid timestamp");
        return time;
    }

    private static long count(SnapshotJson.Value v) {
        long n = v == null ? 0 : integer(v);
        if (n < 0) throw invalid(SnapshotError.VALUE, "negative snapshot value");
        return n;
    }

    private static double measure(SnapshotJson.Value v) {
        double n = switch (v) {
            case SnapshotJson.Int value -> value.value();
            case SnapshotJson.Num value -> value.value();
            case null -> 0;
            default -> throw invalid(SnapshotError.FORMAT, "expected number");
        };
        if (!Double.isFinite(n) || n < 0) throw invalid(SnapshotError.VALUE, "invalid snapshot measurement");
        return n;
    }

    private static InvalidSnapshotException invalid(SnapshotError reason, String message) {
        return new InvalidSnapshotException(reason, message);
    }
}
