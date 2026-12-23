package io.zmux.control;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.Attempt;
import io.zmux.CandidateOutcome;
import io.zmux.CandidateResult;
import io.zmux.CapacityChangeException;
import io.zmux.CapacitySnapshot;
import io.zmux.CarrierChoiceException;
import io.zmux.ClockDomain;
import io.zmux.Directions;
import io.zmux.NoEligibleCandidateException;
import io.zmux.NotNegotiatedException;
import io.zmux.PipeGoneException;
import io.zmux.PipeId;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxException;
import io.zmux.ZmuxSession;

import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.SessionCapacity;
import io.zmux.internal.core.Time;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Lists;
import io.zmux.internal.util.Seq;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Optional opener and target reconciler shared by the sessions in one host isolation domain.
 *
 * <p>Register candidates with stable IDs, cache keys and their exact join layouts. An opener
 * receives the layout, credential and cancellation signal. It hands opened carriers to the
 * controller, and the session owns confirmed attachments. To include a listener's
 * already-confirmed bootstrap, or pipes the host added itself, in a controller quota, name them
 * in a {@link MemberClaim}. Closing the controller releases its work while the session keeps
 * the attached members.
 * The controller and its cache use the same clock domain as each managed session.
 */
public final class SessionController implements AutoCloseable {
    /** The rank used within each tier and standby level. */
    public enum Choice { STATIC, D160 }

    /**
     * Bounds shared by the controller domain. A zero count or a zero attempt timeout selects the corresponding
     * default; an attempt timeout above the maximum join deadline ({@link ZmuxConfig#MAX_JOIN_TIMEOUT}) is a
     * configuration error.
     */
    public record Limits(int maximumPendingOwners, int maximumOpeners, int maximumCleanupAttachments,
                         Duration attemptTimeout) {
        /** The default domain and attempt limits. */
        private static final int DEFAULT_PENDING_OWNERS = 64;
        private static final int DEFAULT_OPENERS = 4;
        private static final int DEFAULT_CLEANUP_ATTACHMENTS = 8;
        private static final Duration DEFAULT_ATTEMPT_TIMEOUT = Duration.ofSeconds(10);
        public static final Limits DEFAULT = new Limits(DEFAULT_PENDING_OWNERS, DEFAULT_OPENERS,
                DEFAULT_CLEANUP_ATTACHMENTS, DEFAULT_ATTEMPT_TIMEOUT);

        public Limits {
            if (maximumPendingOwners < 0 || maximumOpeners < 0 || maximumCleanupAttachments < 0
                    || Objects.requireNonNull(attemptTimeout).isNegative()) {
                throw new IllegalArgumentException("invalid controller limits");
            }
            if (attemptTimeout.compareTo(ZmuxConfig.MAX_JOIN_TIMEOUT) > 0) {
                throw new IllegalArgumentException("attemptTimeout " + attemptTimeout + " above the maximum join deadline "
                        + ZmuxConfig.MAX_JOIN_TIMEOUT);
            }
            if (attemptTimeout.isZero()) attemptTimeout = DEFAULT_ATTEMPT_TIMEOUT;
            if (maximumPendingOwners == 0) maximumPendingOwners = DEFAULT_PENDING_OWNERS;
            if (maximumOpeners == 0) maximumOpeners = DEFAULT_OPENERS;
            if (maximumCleanupAttachments == 0) maximumCleanupAttachments = DEFAULT_CLEANUP_ATTACHMENTS;
        }

        /** Copies these limits with a different opener concurrency bound. */
        public Limits withMaximumOpeners(int count) {
            return new Limits(maximumPendingOwners, count, maximumCleanupAttachments, attemptTimeout);
        }

        /** Copies these limits with a different attempt deadline. */
        public Limits withAttemptTimeout(Duration timeout) {
            return new Limits(maximumPendingOwners, maximumOpeners, maximumCleanupAttachments, timeout);
        }
    }

    /** The automatic upgrade ratio when none is set. */
    public static final double DEFAULT_UPGRADE_RATIO = 1.25;

    /**
     * Fixed registrations, execution limits and cache for one isolation domain. A null cache or clock domain and
     * zero upgrade ratio select the defaults; start from {@link #builder} and edit with {@link #toBuilder}.
     */
    public static final class Options {
        private final String domain;
        private final List<Candidate> candidates;
        private final Choice choice;
        private final Limits limits;
        private final CarrierCache cache;
        private final ClockDomain clockDomain;
        private final Map<String, Long> dialAfter;
        private final double upgradeRatio;

        private Options(Builder builder) {
            domain = Objects.requireNonNull(builder.domain);
            if (domain.isEmpty()) throw new IllegalArgumentException("empty controller domain");
            candidates = builder.candidates;
            choice = Objects.requireNonNull(builder.choice);
            limits = Objects.requireNonNull(builder.limits);
            cache = builder.cache;
            clockDomain = builder.clockDomain == null ? ClockDomain.system() : builder.clockDomain;
            dialAfter = builder.dialAfter;
            upgradeRatio = builder.upgradeRatio == 0 ? DEFAULT_UPGRADE_RATIO : builder.upgradeRatio;
            if (!Double.isFinite(upgradeRatio) || upgradeRatio <= 1) throw new IllegalArgumentException("invalid upgrade ratio");
        }

        public String domain() { return domain; }
        public List<Candidate> candidates() { return candidates; }
        public Choice choice() { return choice; }
        public Limits limits() { return limits; }
        public CarrierCache cache() { return cache; }
        public ClockDomain clockDomain() { return clockDomain; }
        public Map<String, Long> dialAfter() { return dialAfter; }
        public double upgradeRatio() { return upgradeRatio; }

        @Override public boolean equals(Object other) {
            return other instanceof Options that && domain.equals(that.domain) && candidates.equals(that.candidates)
                    && choice == that.choice && limits.equals(that.limits) && Objects.equals(cache, that.cache)
                    && clockDomain.equals(that.clockDomain) && dialAfter.equals(that.dialAfter)
                    && Double.compare(upgradeRatio, that.upgradeRatio) == 0;
        }

        @Override public int hashCode() {
            return Objects.hash(domain, candidates, choice, limits, cache, clockDomain, dialAfter, upgradeRatio);
        }

        public static Builder builder(String domain, List<Candidate> candidates) {
            return new Builder(domain, candidates);
        }

        public Builder toBuilder() {
            return builder(domain, candidates).choice(choice).limits(limits).cache(cache)
                    .clockDomain(clockDomain).dialAfter(dialAfter).upgradeRatio(upgradeRatio);
        }

        /** Builds immutable {@link Options} values. */
        public static final class Builder {
            private final String domain;
            private final List<Candidate> candidates;
            private Choice choice = Choice.STATIC;
            private Limits limits = Limits.DEFAULT;
            private CarrierCache cache;
            private ClockDomain clockDomain;
            private Map<String, Long> dialAfter = Map.of();
            private double upgradeRatio;

            private Builder(String domain, List<Candidate> candidates) {
                this.domain = domain;
                this.candidates = List.copyOf(candidates);
            }

            public Builder choice(Choice value) { choice = value; return this; }
            public Builder limits(Limits value) { limits = value; return this; }
            public Builder cache(CarrierCache value) { cache = value; return this; }
            public Builder clockDomain(ClockDomain value) { clockDomain = value; return this; }
            public Builder dialAfter(Map<String, Long> value) { dialAfter = value == null ? Map.of() : Map.copyOf(value); return this; }
            public Builder upgradeRatio(double value) { upgradeRatio = value; return this; }

            public Options build() { return new Options(this); }
        }
    }

    /** A started session and its control binding, when multipath was negotiated. */
    public record Opened(ZmuxSession session, java.util.Optional<SessionControl> control) {
        /** Whether the result carries a bound control to the caller. */
        boolean controlled() { return control.isPresent(); }
    }

    private static final Map<String, SessionController> DOMAINS = new ConcurrentHashMap<>();
    private final Options options;
    final CarrierCache cache;
    private final Runnable removeCacheListener;
    /**
     * The current candidate table: immutable, replaced whole by {@link #rekeyCandidates}. A decision reads it once
     * and keeps the {@link Candidate} it chose, so the key it checked, admitted and reports to is one.
     */
    private volatile Map<String, Candidate> candidates;
    private final Map<String, Integer> order = new HashMap<>();
    private final java.util.EnumMap<AffinityCause, Long> switches = new java.util.EnumMap<>(AffinityCause.class);
    private final Object budget = new Object();
    private final LinkedHashMap<Owner, Demand> pending = new LinkedHashMap<>();
    private int openers;
    private int cleanup;
    private final Map<ZmuxSession, SessionControl> controls = new ConcurrentHashMap<>();
    private final java.util.Set<BootstrapRace> bootstraps = ConcurrentHashMap.newKeySet();
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private final AtomicBoolean closing = new AtomicBoolean();
    /** The domain's change signal: permits, the queue, the cache and the schedule. */
    private final ChangeSignal changes = new ChangeSignal();

    public SessionController(Options options) {
        this.options = Objects.requireNonNull(options);
        cache = options.cache() == null ? new CarrierCache(CarrierCache.Config.DEFAULT, clock()) : options.cache();
        if (cache.domain() != clock()) throw new IllegalArgumentException("cache clock domain differs from controller");
        var registered = new LinkedHashMap<String, Candidate>();
        for (Candidate candidate : options.candidates()) {
            if (candidate.attachments().size() > options.limits().maximumCleanupAttachments()) {
                throw new IllegalArgumentException("candidate layout exceeds domain cleanup capacity");
            }
            if (registered.putIfAbsent(candidate.id(), candidate) != null) {
                throw new IllegalArgumentException("duplicate candidate ID");
            }
            order.put(candidate.id(), order.size());
        }
        candidates = java.util.Collections.unmodifiableMap(registered);
        if (!candidates.keySet().containsAll(options.dialAfter().keySet())) throw new IllegalArgumentException("unknown DialAfter candidate");
        removeCacheListener = cache.observeChanges(changes::signal);
        if (DOMAINS.putIfAbsent(options.domain(), this) != null) {
            removeCacheListener.run();
            throw new IllegalStateException("controller already exists for domain");
        }
    }

    /** Starts a session using an eligible registered candidate. */
    public Opened open(ZmuxConfig config, SessionTarget target) throws IOException {
        if (io.zmux.internal.loop.SessionHost.onHostThread()) throw new IllegalStateException("bootstrap on a zmux event-loop thread");
        var role = ACCESS.client(config, clock());
        BootstrapRace race;
        Owner owner = new Owner();
        synchronized (this) {
            validate(target);
            owner.enqueue();
            race = new BootstrapRace(this, owner, config, target, ranked(candidates.keySet()).stream()
                    .filter(c -> includes(config.multipath().topology().getOrDefault(c.id(), Directions.BOTH), Directions.BOTH))
                    .collect(Lists.toList()));
            bootstraps.add(race);
        }
        boolean transferred = false;
        try (race) {
            race.start();
            // The returned session is handed to the caller after bootstrap publishes it.
            var opened = bootstrap(config, target, race, role);
            transferred = opened.controlled();
            return opened;
        } finally {
            if (!transferred) owner.withdraw();
            bootstraps.remove(race);
            finishClose();
        }
    }

    volatile Runnable afterEstablished = () -> {};

    private Opened bootstrap(ZmuxConfig config, SessionTarget target, BootstrapRace race,
                             io.zmux.internal.core.CoreConfig.Role role) throws IOException {
        var tries = new ArrayList<CandidateResult>();
        for (BootstrapRace.Prepared prepared; (prepared = race.take()) != null;) {
            var opening = prepared.opening();
            var candidate = opening.candidate;
            ZmuxSession session = null;
            PipeIo handedOff = null;
            boolean published = false;
            try {
                var resources = prepared.resources();
                if (resources.failure() != null) throw ACCESS.failure(resources.failure());
                // No clock reading here: the opener already returned, so its deadline was judged only by its timer,
                // whose verdict would have been taken instead. Whether the session counts is decided by when it
                // established (established_at before the deadline), on the session owner.
                if (resources.carriers().size() != 1
                        || Seq.first(resources.carriers()).reader() == null || Seq.first(resources.carriers()).writer() == null) {
                    throw new IllegalArgumentException("bootstrap needs one duplex carrier");
                }
                handedOff = Seq.first(resources.carriers()).withCarrier(candidate.kind()).withVariant(candidate.variant());
                session = ACCESS.start(handedOff, config, role, clock());
                var starting = session;
                // Setup ended by the deadline keeps a session established before it, however late this thread
                // resumes; one cancelled otherwise is aborted.
                opening.setup.within(() -> {
                    if (opening.deadlineEnded) ACCESS.abortLate(starting, opening.deadline);
                    else starting.abort(0, "");
                }, registered -> {
                    starting.awaitEstablished();
                    afterEstablished.run();
                    return null;
                });
                ACCESS.binding(session).bindBootstrapAttempt(opening.id);
                var opened = publish(session, race, opening, tries,
                        bind(session, target, List.of(new MemberClaim(candidate.id(), List.of(PipeId.BOOTSTRAP))), candidate, race.owner, null));
                published = true;
                return opened;
            } catch (IOException | RuntimeException error) {
                if (error instanceof NotNegotiatedException notNegotiated) throw notNegotiated;
                if (error instanceof QueueFullException full) throw full;
                if (closing.get() || Thread.currentThread().isInterrupted()) throw error;
                CandidateOutcome outcome = ACCESS.outcome(error);
                tries.add(new CandidateResult(candidate.kind(), outcome, false, error, candidate.variant()));
                var retry = ACCESS.retry(error);
                if (retry != null) retryAfter(candidate, retry.retryAfter());
                if (opening.lease.started() && !(error instanceof IllegalArgumentException)) report(candidate, CarrierCache.Outcome.FAILED);
                race.releaseStagger();
            } finally {
                race.finished(opening);
                opening.lease.finished();
                opening.endSetup(!published);
                if (handedOff == null) ZmuxThreads.execute("zmux-bootstrap-discard", prepared::discard);
                else if (!published) {
                    if (session == null) {
                        AdapterPorts.released(handedOff).whenComplete((value, error) -> opening.lease.cleanup.close());
                    }
                    else {
                        ACCESS.pipe(session, 0).closed().whenComplete((value, error) -> opening.lease.cleanup.close());
                        session.abort(0, "");
                    }
                }
            }
        }
        if (tries.isEmpty()) {
            var blocked = race.dialAfter();
            if (blocked != null) throw blocked;
            throw new IOException("no eligible bootstrap candidate completed");
        }
        throw new CarrierChoiceException(tries);
    }

    /**
     * Publishes an established bootstrap session. The session owns {@code control}, null when none was bound, which
     * the opened result also carries to the caller.
     */
    private Opened publish(ZmuxSession session, BootstrapRace race, BootstrapRace.Opening opening,
                           List<CandidateResult> tries, SessionControl control) throws IOException {
        var candidate = opening.candidate;
        race.close();
        if (control != null) control.start();
        if (closing.get()) throw new java.io.InterruptedIOException("controller closed during bootstrap");
        session.closed().whenComplete((value, error) -> opening.lifetime.close());
        report(candidate, CarrierCache.Outcome.USABLE);
        opening.lease.terminal(true, false);
        tries.add(new CandidateResult(candidate.kind(), CandidateOutcome.USABLE, false, null, candidate.variant()));
        ACCESS.report(session, tries, candidate.kind(), candidate.variant());
        opening.lease.cleanup.close();
        return new Opened(session, java.util.Optional.ofNullable(control));
    }

    /** Calls {@code manage} with {@code ManageOptions.DEFAULT}. */
    public SessionControl manage(ZmuxSession session, SessionTarget target) throws IOException {
        return manage(session, target, ManageOptions.DEFAULT);
    }

    /**
     * Binds an established multipath session to a reconciler. The claims of {@code options} attribute existing pipes
     * to its candidates before the target is reconciled. Pipes that nobody claims stay the host's own: they fill no
     * quota and are not drained. The member view shows each member's candidate and whether it is kept; both outlive the
     * binding. A failure leaves the session alive and unbound, with none of the claims applied.
     *
     * @throws NoEligibleCandidateException if a claimed candidate is unregistered
     * @throws PipeGoneException if a claimed pipe is unknown or gone
     * @throws CapacityChangeException if an unfinished capacity change holds a claimed member
     * @throws IllegalArgumentException if a claim is refused for another reason of {@link SessionControl#claim}
     */
    public SessionControl manage(ZmuxSession session, SessionTarget target, ManageOptions options) throws IOException {
        return bind(session, target, options.claims(), null, new Owner(), null);
    }

    /** Calls {@code takeOver} with {@code ManageOptions.DEFAULT}. */
    public SessionControl takeOver(SessionControl previous, SessionTarget target) throws IOException {
        return takeOver(previous, target, ManageOptions.DEFAULT);
    }

    /**
     * Replaces the binding {@code previous} and applies the claims of {@code options} in the same commit, as
     * {@link #manage(ZmuxSession, SessionTarget, ManageOptions)} does. Drains that {@code previous} had not finished end
     * with it and do not refuse a claim; members its unfinished changes added are rolled back and do. A failure leaves
     * {@code previous} in place.
     */
    public SessionControl takeOver(SessionControl previous, SessionTarget target, ManageOptions options) throws IOException {
        return previous.replaceWith(this, target, options.claims());
    }

    /** The handle used for a release or takeover is no longer current. */
    public static final class StaleDecisionException extends IllegalStateException {
        StaleDecisionException() { super("stale decision"); }
    }

    /** An eligibility update of an older generation, or with a repeated or older sequence in the current one. */
    public static final class EligibilityOrderException extends IllegalStateException {
        EligibilityOrderException() { super("stale eligibility generation or sequence"); }
    }

    /** The binding no longer owns the session. */
    public static final class StaleBindingException extends IllegalStateException {
        StaleBindingException() { super("stale control binding"); }
    }

    private void checkIdentity(io.zmux.internal.core.Session core) {
        for (var candidate : candidates.values()) {
            core.checkCandidateIdentity(candidate.id(), ACCESS.identity(key(candidate), candidate.registeredLayout()));
        }
    }

    void checkEnvelope(SessionTarget target, CapacitySnapshot capacity) {
        var table = candidates;
        long slots = 0;
        for (var group : target.groups()) for (var quota : group.quotas()) {
            int size = quota.candidates().stream().map(table::get).mapToInt(c -> c.attachments().size()).min().orElse(0);
            slots += (long) quota.count() * size;
            if (slots > capacity.envelope()) throw new IllegalArgumentException("target exceeds protocol envelope");
        }
    }

    /**
     * Checks all claims on the session owner and changes nothing. {@code admitted} replaces the registration of the
     * candidate this controller opened the session with; {@code withdrawn} are drains that end before the claims apply,
     * {@code own} those of the binding that claims.
     */
    SessionCapacity.Attributions check(ZmuxSession session, List<MemberClaim> claims, Candidate admitted,
                                       List<SessionCapacity.DrainClaim> withdrawn, List<SessionCapacity.DrainClaim> own)
            throws ZmuxException {
        var table = candidates;
        var attributions = new ArrayList<SessionCapacity.Attribution>(claims.size());
        for (var claim : claims) {
            var candidate = admitted != null ? admitted : table.get(claim.candidate());
            if (candidate == null) throw new NoEligibleCandidateException(claim.candidate());
            attributions.add(new SessionCapacity.Attribution(candidate.id(),
                    ACCESS.identity(key(candidate), candidate.registeredLayout()), claim.pipes(), claim.keep()));
        }
        var checked = ACCESS.driver(session).core().checkAttributions(attributions, withdrawn, own);
        refuse(checked.conflict());
        return checked;
    }

    static void refuse(SessionCapacity.Conflict conflict) throws CapacityChangeException {
        if (conflict == SessionCapacity.Conflict.REGISTRATION) throw new StaleDecisionException();
        if (conflict == SessionCapacity.Conflict.CHANGE) {
            throw new CapacityChangeException(CapacityChangeException.Reason.BLOCKED_CAPACITY);
        }
    }

    /**
     * {@code admitted}: the candidate this controller opened the session with, as its attempt was admitted; the
     * bootstrap member belongs to that key. Null for a session of the host.
     */
    SessionControl bind(ZmuxSession session, SessionTarget target, List<MemberClaim> claims, Candidate admitted, Owner owner, SessionControl previous) throws IOException {
        boolean opened = admitted != null;
        ACCESS.driver(session).checkBlocking();
        if (ACCESS.driver(session).clockDomain() != clock()) throw new IllegalArgumentException("session clock domain differs from controller");
        synchronized (this) {
            validate(target);
            boolean singlePathAllowed = opened && target.groups().stream().flatMap(group -> group.quotas().stream())
                    .noneMatch(quota -> quota.count() != 0);
            if (!opened) owner.enqueue();
            boolean bound = false;
            try {
                // The owner serializes the claims with competing bindings, retirement and close.
                var control = (SessionControl) ACCESS.run(session, op -> {
                    var core = ACCESS.driver(session).core();
                    if (core.error() != null) return CoreException.session(core.error());
                    boolean multipath = core.features().multipath();
                    if (!multipath && !singlePathAllowed) return new NotNegotiatedException("multipath");
                    if (ACCESS.binding(session).control.get() != previous) return previous == null
                            ? new IllegalStateException("session already has a controller") : new StaleBindingException();
                    var capacity = ACCESS.capacity(session);
                    if (previous != null && previous.controller() == this) {
                        return new IllegalArgumentException("cannot take over own binding");
                    }
                    try { checkIdentity(core); }
                    catch (IllegalArgumentException incompatible) { return incompatible; }
                    try { checkEnvelope(target, capacity); }
                    catch (IllegalArgumentException invalid) { return invalid; }
                    for (var intent : target.replace()) for (var input : intent.evidence()) {
                        if (previous == null || input.binding() != previous.generation()
                                || input.targetRevision() != previous.revision() || !ACCESS.valid(session, input))
                            return new StaleDecisionException();
                    }
                    if (ACCESS.binding(session).controlGeneration == Long.MAX_VALUE) return new IllegalStateException("binding generation exhausted");
                    long generation = ACCESS.binding(session).controlGeneration + 1;

                    SessionCapacity.Attributions checked;
                    try { checked = check(session, claims, admitted, previous == null ? List.of() : previous.drains(), List.of()); }
                    catch (IllegalArgumentException | StaleDecisionException | ZmuxException refused) { return refused; }
                    if (previous != null) previous.withdrawChanges();
                    core.attributeMembers(checked);
                    if (!multipath) return null;
                    var binding = new SessionControl(this, owner, session, target, ACCESS.capacity(session), generation,
                            previous == null ? null : previous.generation());
                    ACCESS.binding(session).controlGeneration = generation;
                    core.attend(1);
                    binding.install(previous);
                    ACCESS.binding(session).control.set(binding);
                    core.targetChanged(generation, target.revision(), true, previous == null ? null : previous.generation());
                    return binding;
                });
                if (control != null) {
                    controls.put(session, control);
                    if (!opened) control.start();
                    bound = true;
                }
                return control;
            } finally {
                if (!bound) owner.withdraw();
            }
        }
    }

    void unbind(ZmuxSession session, SessionControl control) {
        controls.remove(session, control);
        ACCESS.driver(session).post(() -> {
            if (ACCESS.binding(session).control.get() == control) {
                control.detach();
                ACCESS.binding(session).control.set(null);
            }
            ACCESS.driver(session).core().attend(-1);
        });
        finishClose();
    }

    void validate(SessionTarget target) {
        if (closing.get()) throw new IllegalStateException("controller closed");
        for (var intent : target.replace()) for (var avoidance : intent.avoid()) {
            if (!candidates.containsKey(avoidance.candidate())) {
                throw new IllegalArgumentException("unknown avoided candidate " + avoidance.candidate());
            }
        }
        var groups = new java.util.HashSet<String>();
        var quotas = new java.util.HashSet<String>();
        for (var group : target.groups()) {
            if (!groups.add(group.id())) throw new IllegalArgumentException("duplicate group ID");
            quotas.clear();
            for (var quota : group.quotas()) {
                if (!quotas.add(quota.id())) throw new IllegalArgumentException("duplicate quota ID");
                for (String id : quota.candidates()) {
                    var candidate = candidates.get(id);
                    if (candidate == null || candidate.attachments().isEmpty()
                            || !includes(candidate.member().directions(), quota.directions())) {
                        throw new IllegalArgumentException("candidate does not satisfy quota " + quota.id());
                    }
                }
            }
        }
    }

    List<Candidate> upgrades(Candidate current, SessionTarget.Quota quota, CapacitySnapshot capacity,
                             java.util.Set<String> degraded) {
        if (options.choice() != Choice.D160) return List.of();
        long now = clock().now();
        return ranked(quota.candidates(), false, now, java.util.Set.of(), degraded).stream().filter(candidate -> {
            if (candidate == current || candidate.opener().isEmpty() || candidate.standby() || candidate.tier() > current.tier()
                    || !includes(capacity.topology().getOrDefault(candidate.id(), Directions.BOTH), candidate.member().directions())) return false;
            return retryDelay(candidate) == 0 && upgradeGate(candidate, current, now);
        }).collect(Lists.toList());
    }

    /**
     * The automatic upgrade gate: at least three settled handshakes and a reliability of at least the current
     * candidate's times the upgrade ratio. Under {@link Choice#STATIC} every candidate passes.
     */
    boolean upgradeGate(Candidate candidate, Candidate current, long now) {
        return upgradeGate(options.choice(), options.upgradeRatio(), cache.scoreAt(key(candidate), now), cache.scoreAt(key(current), now));
    }

    /** The automatic upgrade gate over the two candidates' scores. It does not read a pending retry. */
    static boolean upgradeGate(Choice choice, double ratio, CarrierCache.Score candidate, CarrierCache.Score current) {
        return choice != Choice.D160 || (candidate.attempts() >= 3 && candidate.reliability() >= current.reliability() * ratio);
    }

    /**
     * Process-local count of quota anchor switches across the domain's bindings: failover, return and removed.
     * Initial and adopted anchors publish their event without counting.
     */
    public Map<AffinityCause, Long> affinitySwitches() {
        synchronized (switches) { return Map.copyOf(switches); }
    }

    void countSwitch(AffinityCause cause) {
        if (cause == AffinityCause.INITIAL || cause == AffinityCause.ADOPTED) return;
        synchronized (switches) { switches.merge(cause, 1L, Long::sum); }
    }

    static CarrierCache.Key key(Candidate candidate) {
        return new CarrierCache.Key(candidate.cacheKey(), candidate.kind(), candidate.variant());
    }

    java.util.Collection<Candidate> candidates() { return candidates.values(); }

    /**
     * Moves registered candidates to new cache keys. A key names the experience namespace (score, cooldown,
     * retry cadence, history) used for the future decisions of every session this controller serves; it is
     * not the candidate's identity. Members and attempts keep the key they were started or bound with, and
     * their feedback is charged to it. The update is atomic: nothing changes when it throws.
     *
     * @throws NoEligibleCandidateException a candidate is not registered
     * @throws IllegalArgumentException a key is empty
     * @throws IllegalStateException the controller is closed
     */
    public void rekeyCandidates(Map<String, String> keys) throws NoEligibleCandidateException {
        Objects.requireNonNull(keys);
        synchronized (this) {
            if (closing.get()) throw new IllegalStateException("controller closed");
            var next = new LinkedHashMap<>(candidates);
            boolean changed = false;
            for (var entry : keys.entrySet()) {
                var candidate = next.get(entry.getKey());
                if (candidate == null) throw new NoEligibleCandidateException(entry.getKey());
                if (Objects.requireNonNull(entry.getValue()).isEmpty()) throw new IllegalArgumentException("empty cache key for candidate " + entry.getKey());
                if (!candidate.cacheKey().equals(entry.getValue())) {
                    next.put(candidate.id(), candidate.withCacheKey(entry.getValue()));
                    changed = true;
                }
            }
            if (!changed) return;
            candidates = java.util.Collections.unmodifiableMap(next);
        }
        for (var control : controls.values()) control.rekeyed();
        changes.signal();
    }

    Candidate candidate(String id) { return candidates.get(id); }

    int registration(String id) { return order.get(id); }

    Choice choice() { return options.choice(); }

    static boolean includes(Directions actual, Directions needed) {
        return (!needed.sends() || actual.sends()) && (!needed.receives() || actual.receives());
    }

    List<Candidate> ranked(java.util.Collection<String> ids) {
        return ranked(ids, false, clock().now());
    }

    List<Candidate> ranked(java.util.Collection<String> ids, boolean recovery, long now) {
        return ranked(ids, recovery, now, java.util.Set.of());
    }

    List<Candidate> ranked(java.util.Collection<String> ids, boolean recovery, long now, java.util.Set<String> anchors) {
        return ranked(ids, recovery, now, anchors, java.util.Set.of());
    }

    /**
     * Within one stage and tier a candidate with a needed direction {@code degraded} ranks after the others, then
     * {@code anchors} before score comparison.
     */
    List<Candidate> ranked(java.util.Collection<String> ids, boolean recovery, long now, java.util.Set<String> anchors,
                           java.util.Set<String> degraded) {
        return ranked(ids, recovery, anchors, degraded, candidate -> cache.scoreAt(key(candidate), now));
    }

    /** {@link #ranked(java.util.Collection, boolean, long, java.util.Set, java.util.Set)} over the given scores. */
    List<Candidate> ranked(java.util.Collection<String> ids, boolean recovery, java.util.Set<String> anchors,
                           java.util.Set<String> degraded, java.util.function.Function<Candidate, CarrierCache.Score> scores) {
        record Rank(Candidate candidate, int stage, long waitNanos, double scoreBucket) {}
        var table = candidates;
        return ids.stream().map(table::get).filter(Objects::nonNull).map(candidate -> {
            var sample = scores.apply(candidate);
            long wait = recovery ? sample.cooling().map(Duration::toNanos).orElse(0L) : 0;
            int stage = candidate.standby() ? 2 : wait > 0 ? 1 : 0;
            double score = recovery || options.choice() == Choice.D160 ? sample.score() : 0;
            double rounded = score < 0x1.0p23 ? Math.rint(score * 1e9) / 1e9 + 0.0 : score;
            return new Rank(candidate, stage, stage == 1 ? wait : 0, rounded);
        }).sorted(java.util.Comparator.comparingInt(Rank::stage)
                .thenComparingLong(rank -> rank.candidate().tier())
                .thenComparing(rank -> degraded.contains(rank.candidate().id()))
                .thenComparingLong(Rank::waitNanos)
                .thenComparing(rank -> !anchors.contains(rank.candidate().id()))
                // Higher score first; a NaN score (no usable score) after every number, as Go ranks it.
                .thenComparing(rank -> Double.isNaN(rank.scoreBucket()))
                .thenComparing(Rank::scoreBucket, java.util.Comparator.reverseOrder())
                .thenComparingInt(rank -> order.get(rank.candidate().id())))
                .map(Rank::candidate).collect(Lists.toList());
    }

    long retryDelay(Candidate c) { return cache.retryDelay(c.cacheKey(), c.kind(), c.variant()); }

    void report(Candidate c, CarrierCache.Outcome outcome) { cache.report(c.cacheKey(), c.kind(), c.variant(), outcome); }

    Duration timeout() { return options.limits().attemptTimeout(); }

    ClockDomain clock() { return options.clockDomain(); }

    Map<String, Long> initialDialAfter() { return options.dialAfter(); }

    /**
     * The candidate's timed start gates and in-flight token in their fixed order (CarrierCache.Gate):
     * {@code dialAfter} is the host's time for it, 0 for none.
     */
    CarrierCache.Gate gate(Candidate c, boolean recovery, long cutoff, long dialAfter) {
        return gate(c, recovery, cutoff, dialAfter, 0);
    }

    /** With the session's direction degradation of the candidate ending at {@code degradedUntil} (0: none). */
    CarrierCache.Gate gate(Candidate c, boolean recovery, long cutoff, long dialAfter, long degradedUntil) {
        return gate(c, recovery, cutoff, dialAfter, degradedUntil, 0, true);
    }

    CarrierCache.Gate gate(Candidate c, boolean recovery, long cutoff, long dialAfter, long degradedUntil, long refusalUntil,
                          boolean token) {
        return cache.gate(c.cacheKey(), c.kind(), c.variant(), recovery, cutoff, dialAfter, degradedUntil, refusalUntil, token);
    }

    /** The same gates before a start is planned: the key's in-flight token is the reservation's to report. */
    CarrierCache.Gate planGate(Candidate c, boolean recovery, long cutoff, long dialAfter) {
        return planGate(c, recovery, cutoff, dialAfter, 0);
    }

    CarrierCache.Gate planGate(Candidate c, boolean recovery, long cutoff, long dialAfter, long degradedUntil) {
        return gate(c, recovery, cutoff, dialAfter, degradedUntil, 0, false);
    }

    long recoveryDelay(Candidate c, long cutoff) { return cache.recoveryDelay(c.cacheKey(), c.kind(), c.variant(), cutoff); }

    void reportFault(Candidate c, CarrierCache.Outcome outcome, long at, io.zmux.carrier.CarrierFaultException.Episode episode,
                     CarrierCache.Outage outage) {
        cache.reportFault(c.cacheKey(), c.kind(), c.variant(), outcome, ACCESS.wallTime(clock(), at), episode, outage);
    }

    void retryAfter(Candidate c, Duration retry) {
        cache.retryAfter(c.cacheKey(), c.kind(), c.variant(), retry);
    }

    void report(Candidate c, CarrierCache.Outcome outcome, long at, long duration) {
        cache.report(c.cacheKey(), c.kind(), c.variant(), outcome,
                CarrierCache.Observation.NOW.withAt(ACCESS.wallTime(clock(), at)).withDuration(Duration.ofNanos(duration)));
    }

    /** The owners with an entry in the domain queue: ready, blocked or still being published. */
    int pendingOwners() {
        synchronized (budget) { return pending.size(); }
    }

    /** Synchronous rejection of a new pending owner in a saturated domain. */
    public static final class QueueFullException extends IllegalStateException {
        QueueFullException() { super("controller pending owner queue full"); }
    }

    /** Execution and cleanup currently charged to the binding and to its controller domain. */
    public record Occupancy(int bindingOpeners, int bindingCleanup, int domainOpeners, int domainCleanup) {}

    private record Demand(boolean opener, int cleanup) {}
    record Admission(Lease lease, SessionControl.Blocking blocked) {
        Admission { Objects.requireNonNull(blocked); }

        /** Whether no lease was admitted; {@code blocked} says why. */
        boolean refused() { return lease == null; }

        /** The admitted lease's cleanup reservation. */
        Cleanup cleanup() { return lease.cleanup; }
    }
    record BlockedStart(Candidate candidate, CarrierCache.Suppression reason, Long retry) {}

    /** A demand owner's start opportunities, as a binding commit hands them on. */
    private record Opportunities(Object identity, long epoch, java.util.Map<CarrierCache.Key, Long> started) {}

    final class Owner {
        // The demand owner's start opportunities: it names them, the key owner's counter
        // (CarrierCache.suppressStart) counts each once. An opportunity ends when the target revision changes, when
        // the demand ends, or on its key when the key's start happened; rescans and wakes recheck it without opening
        // a new one.
        private Object starts = new Object(); // the identity in the key owner's counter; a takeover keeps it
        private long epoch;
        private long plan = -1; // the target revision planned; a new one opens new opportunities
        private final java.util.Map<CarrierCache.Key, Long> started = new java.util.HashMap<>();
        private int heldOpeners, heldCleanup;

        Occupancy occupancy() {
            synchronized (budget) { return new Occupancy(heldOpeners, heldCleanup, openers, cleanup); }
        }

        /**
         * A binding commit hands the demand's opportunities to its successor, now planning {@code to}: no new
         * opportunity opens at the cut, for an ordinary demand as for a recovery one, provided the successor keeps the
         * predecessor's groups and replace policy. A successor that changes either starts new
         * opportunities.
         */
        void inheritOpportunities(Owner previous, SessionTarget from, SessionTarget to) {
            if (previous.cache() != cache || !from.groups().equals(to.groups()) || !from.replace().equals(to.replace())) return;
            long revision = to.revision();
            var handed = previous.opportunities();
            synchronized (budget) {
                starts = handed.identity();
                epoch = handed.epoch();
                plan = revision;
                started.clear();
                started.putAll(handed.started());
            }
        }

        private Opportunities opportunities() {
            synchronized (budget) { return new Opportunities(starts, epoch, java.util.Map.copyOf(started)); }
        }

        /**
         * The target revision of the next choice: a new one opens new opportunities. A change of the missing
         * directions alone does not: a start blocked before it is still the same outstanding start (a probe window
         * that widens the need from SEND to BOTH counts no blocked start again).
         */
        void prepare(long revision) {
            synchronized (budget) {
                if (revision == plan) return;
                plan = revision;
                epoch++;
                started.clear();
            }
        }

        /** The key's start happened: its next blocked start is a new opportunity. */
        void started(CarrierCache.Key key) {
            synchronized (budget) { started.merge(key, 1L, Long::sum); }
        }

        private CarrierCache cache() { return SessionController.this.cache; }

        private final java.util.Set<CarrierCache.Key> recovery = new java.util.HashSet<>();
        private long stagger; // the race stagger the recovery transaction applies to its next start; 0 for none

        /** The recovery transaction's race stagger: its starts are not due before it. */
        void recoveryStagger(long due) {
            synchronized (budget) { stagger = due; }
        }

        /** The demand is met: its opportunities end. */
        void endOpportunities() {
            synchronized (budget) {
                epoch++;
                started.clear();
            }
        }

        void recoveryDemand(java.util.Set<Candidate> next) {
            synchronized (budget) {
                var wanted = new java.util.HashSet<CarrierCache.Key>();
                for (var candidate : next) wanted.add(key(candidate));
                for (var key : wanted) if (recovery.add(key)) cache.recoveryDemand(key, this, true);
                recovery.removeIf(key -> {
                    if (wanted.contains(key)) return false;
                    started.merge(key, 1L, Long::sum); // the recovery demand ended: a later one is new
                    cache.recoveryDemand(key, this, false);
                    return true;
                });
            }
        }

        /** Reports a blocked start to the key owner's counter, which counts it once per opportunity. */
        void suppressDue(BlockedStart start) {
            suppressDue(start, 0);
        }

        /** Reports the {@code n} starts of the current opportunity that wait behind the key's attempt: one slot each. */
        void suppressWaiting(Candidate candidate, int n) {
            for (int slot = 1; slot <= n; slot++) {
                suppressDue(new BlockedStart(candidate, CarrierCache.Suppression.ALREADY_IN_FLIGHT, null), slot);
            }
        }

        private void suppressDue(BlockedStart start, long slot) {
            suppressDue(start.candidate(), SessionControl.Blocking.of(start.reason()), slot);
        }

        /**
         * Counts a start of candidate blocked for reason: the snapshot's own reason, never merged with another
         * (a gate's suppression through {@link SessionControl.Blocking#of}).
         */
        void suppressDue(Candidate candidate, SessionControl.Blocking reason, long slot) {
            suppressDue(candidate, reason, slot, Time.NEVER);
        }

        void suppressDue(Candidate candidate, SessionControl.Blocking reason, long slot, long cutoff) {
            synchronized (budget) {
                var key = key(candidate);
                var opportunity = new CarrierCache.StartOpportunity(starts, epoch, started.getOrDefault(key, 0L), slot);
                boolean recovering = recovery.contains(key);
                cache.suppressStart(key, opportunity, reason, recovering ? this : null, cutoff, recovering ? stagger : 0);
            }
        }

        private Admission deny(Candidate candidate, SessionControl.Blocking block) {
            if (candidate != null) suppressDue(candidate, block, 0);
            return new Admission(null, block);
        }

        private Admission retry(Candidate candidate, long cutoff, CarrierCache.Suppression reason) {
            blocked();
            suppressDue(candidate, SessionControl.Blocking.of(reason), 0, cutoff);
            return new Admission(null, SessionControl.Blocking.of(reason));
        }

        void enqueue() {
            synchronized (budget) {
                if (closing.get()) throw new IllegalStateException("controller closed");
                if (pending.containsKey(this)) return;
                if (pending.size() == options.limits().maximumPendingOwners()) throw new QueueFullException();
                pending.put(this, null);
            }
        }

        /**
         * Work blocked by its own capacity, authorization, retry or deadline gives up its place in the domain
         * queue; it queues again at the tail when it is ready.
         *
         * @return false when the controller no longer accepts work
         */
        boolean blocked() {
            boolean released;
            synchronized (budget) {
                // It stays queued without a demand, still counting toward the pending bound, and moves to the tail.
                if (!pending.containsKey(this)) return !closing.get();
                released = pending.remove(this) != null;
                pending.put(this, null);
            }
            // Only a demand given up can let another owner proceed.
            if (released) changes.signal();
            return !closing.get();
        }

        void withdraw() {
            synchronized (budget) {
                if (!pending.containsKey(this)) return;
                pending.remove(this);
            }
            changes.signal();
        }

        /** {@code cutoff} is the session's latest useful recovery start, or {@link Time#NEVER}. */
        Admission acquire(Candidate candidate, boolean recovery, int attachments, boolean keepPending,
                          CarrierCache.HostGates host, long cutoff) {
            synchronized (budget) {
                if (closing.get()) return new Admission(null, SessionControl.Blocking.OWNER_CLOSED);
                if (attachments > options.limits().maximumCleanupAttachments()) {
                    return deny(candidate, SessionControl.Blocking.BLOCKED_CLEANUP);
                }
                try { enqueue(); }
                catch (QueueFullException full) { return deny(candidate, SessionControl.Blocking.QUEUE_FULL); }
                var demand = new Demand(candidate != null, attachments);
                if (demand.opener()) {
                    var reason = gate(candidate, recovery, cutoff, host.dialAfter(), host.degradedUntil(), host.refusalUntil(), true).reason();
                    if (reason != null) return retry(candidate, cutoff, reason);
                }
                var previous = pending.put(this, demand);
                if (!demand.equals(previous)) changes.signal();
                int freeOpeners = options.limits().maximumOpeners() - openers;
                int freeCleanup = options.limits().maximumCleanupAttachments() - cleanup;
                if (demand.opener() && freeOpeners == 0) return deny(candidate, SessionControl.Blocking.BLOCKED_EXECUTION);
                if (attachments > freeCleanup) return deny(candidate, SessionControl.Blocking.BLOCKED_CLEANUP);
                boolean openerPriority = false, cleanupPriority = false;
                for (var entry : pending.entrySet()) {
                    if (entry.getKey() == this) break;
                    var earlier = entry.getValue();
                    if (earlier == null || (earlier.opener() && openerPriority) || (earlier.cleanup() != 0 && cleanupPriority))
                        continue;
                    openerPriority |= earlier.opener();
                    cleanupPriority |= earlier.cleanup() != 0;
                }
                if (attachments != 0 && cleanupPriority) return deny(candidate, SessionControl.Blocking.BLOCKED_CLEANUP);
                if (demand.opener() && openerPriority) return deny(candidate, SessionControl.Blocking.BLOCKED_EXECUTION);
                CarrierCache.Attempt token = null;
                if (demand.opener()) {
                    var reserved = cache.acquire(candidate.cacheKey(), candidate.kind(), candidate.variant(), recovery, host, cutoff);
                    if (reserved.blocked() != null) return retry(candidate, cutoff, reserved.blocked());
                    token = reserved.attempt();
                }
                pending.remove(this);
                if (keepPending) pending.put(this, null);
                if (demand.opener()) {
                    openers++;
                    heldOpeners++;
                }
                cleanup += attachments;
                heldCleanup += attachments;
                changes.signal();
                return new Admission(new Lease(this, token, candidate, attachments), SessionControl.Blocking.NONE);
            }
        }
    }

    final class Cleanup implements AutoCloseable {
        private final Owner owner;
        private int remaining;

        Cleanup(Owner owner, int remaining) { this.owner = owner; this.remaining = remaining; }

        void releaseOne() { release(false); }

        @Override public void close() { release(true); }

        private void release(boolean all) {
            synchronized (budget) {
                if (remaining == 0) return;
                int count = all ? remaining : 1;
                remaining -= count;
                cleanup -= count;
                owner.heldCleanup -= count;
            }
            changes.signal();
            finishClose();
        }
    }

    final class Lease implements AutoCloseable {
        private final Owner owner;
        private final Candidate candidate;
        private final CarrierCache.Attempt token;
        final Cleanup cleanup;
        private final AtomicBoolean returned = new AtomicBoolean();
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicBoolean handshake = new AtomicBoolean();

        Lease(Owner owner, CarrierCache.Attempt token, Candidate candidate, int attachments) {
            this.owner = owner;
            this.candidate = candidate;
            this.token = token;
            cleanup = new Cleanup(owner, attachments);
        }

        boolean start() { return start(false, false) == null; }

        /**
         * Opener entry: the key's gates in their fixed order, the session's Join refusal backoff ({@code refusal})
         * after the peer retry, and the attempt's deadline ({@code expired}) after them all. Null when started,
         * otherwise the first failing gate, recorded unless it is the recovery wait.
         */
        CarrierCache.Suppression start(boolean refusal, boolean expired) {
            if (closing.get()) {
                owner.suppressDue(candidate, SessionControl.Blocking.OWNER_CLOSED, 0, token.recoveryCutoff());
                return CarrierCache.Suppression.STALE;
            }
            var blocked = token.startReason(refusal, expired);
            if (blocked != null) {
                if (blocked != CarrierCache.Suppression.RECOVERY_WAIT) suppress(blocked);
                return blocked;
            }
            owner.started(key());
            return null;
        }

        long blockedUntil() { return token.blockedUntil(); }

        CarrierCache.Key key() { return SessionController.key(candidate); }

        void suppress(CarrierCache.Suppression reason) {
            owner.suppressDue(candidate, SessionControl.Blocking.of(reason), 0, token.recoveryCutoff());
        }

        boolean started() { return token.started(); }

        void openerStarted() { changes.signal(); }

        void report(CarrierCache.Outcome outcome, long at) {
            report(outcome, at, true, null);
        }

        private void report(CarrierCache.Outcome outcome, long at, boolean cooldown, CarrierCache.Outage outage) {
            if (handshake.compareAndSet(false, true)) token.report(outcome, at, cooldown, outage);
        }

        void terminal(boolean confirmed, boolean candidateFailure) { token.terminal(confirmed, candidateFailure, clock().now()); }

        /** {@code outage} is the session's journal when it has no usable pipe, so failures stay retractable. */
        void settle(Attempt.Result result, boolean replied, boolean faultReported, long at, CarrierCache.Outage outage) {
            if (!started()) {
                close();
                return;
            }
            var found = ACCESS.retry(result.error());
            var retry = found == null ? null : found.retryAfter();
            boolean confirmed = result.disposition() == Attempt.Disposition.CONFIRMED;
            boolean failed = SessionControl.candidateFailed(result);
            // The failure's charge and the peer retry it carried are one cache commit: no observer sees the retry
            // gate without the failure behind it.
            boolean retryCommitted = false;
            if (failed && replied && !faultReported) {
                token.cooldownOnly(at, outage, retry);
                retryCommitted = true;
            } else if (failed && !replied && handshake.compareAndSet(false, true)) {
                token.report(CarrierCache.Outcome.FAILED, at, !faultReported, outage, retry);
                retryCommitted = true;
            }
            if (retry != null && !retryCommitted) retryAfter(candidate, retry);
            // Pacing advances on every failure; attribution decides only the charge.
            var settled = token.terminal(confirmed, SessionControl.recoveryFailed(result.disposition()), at, outage, owner);
            settled.whenComplete((ignored, error) -> finished());
        }

        void hostReturned() {
            if (token == null || !returned.compareAndSet(false, true)) return;
            synchronized (budget) { openers--; owner.heldOpeners--; }
            if (finished.get()) token.close();
            changes.signal();
            finishClose();
        }

        void finished() {
            if (token == null || !finished.compareAndSet(false, true)) return;
            if (returned.get()) token.close();
        }

        @Override public void close() {
            finished();
            hostReturned();
            cleanup.close();
        }
    }

    void scheduleChanged() { changes.signal(); }

    ChangeSignal changes() { return changes; }

    /** Observes the lifetime of the controller. */
    public CompletableFuture<Void> done() { return Futures.copy(done); }

    @Override public void close() {
        synchronized (this) {
            if (!closing.compareAndSet(false, true)) return;
            removeCacheListener.run();
            synchronized (budget) { pending.clear(); }
        }
        changes.signal();
        controls.values().forEach(SessionControl::close);
        bootstraps.forEach(BootstrapRace::close);
        finishClose();
    }

    private void finishClose() {
        if (!closing.get()) return;
        synchronized (budget) {
            if (openers != 0 || cleanup != 0) return;
        }
        if (controls.isEmpty() && bootstraps.isEmpty()) {
            DOMAINS.remove(options.domain(), this);
            done.complete(null);
        }
    }
}
