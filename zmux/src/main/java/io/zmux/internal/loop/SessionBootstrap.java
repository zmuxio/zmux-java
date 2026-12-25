package io.zmux.internal.loop;

import io.zmux.Admission;
import io.zmux.LogSink;
import io.zmux.OfferRequest;
import io.zmux.RecordMode;
import io.zmux.SessionRequest;
import io.zmux.internal.core.Action;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.OfferReceipt;
import io.zmux.internal.core.OfferWriter;
import io.zmux.internal.core.ReceiveGrant;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.SessionError;
import io.zmux.internal.join.Mode;
import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.wire.TransportParams;
import java.util.Optional;

/**
 * The setup of one admitted carrier toward a new session: who the carrier is, the parameters offered on it, the one
 * selection of its session's configuration and the one outcome that ends it. On the carrier's loop, whose
 * stop precedes the one loss that may still end it; what the host's threads take part in is the
 * {@link SessionCandidate}'s.
 */
public final class SessionBootstrap {
    private final ListenerHub hub;
    final CarrierSetup setup;
    final SetupClock clock;
    final Admission.CarrierInfo info;
    private final String applicationProtocol;
    final SessionCandidate candidate;
    private String variant;

    /** The base of the session's configuration: the offer's selection, once it was asked for. */
    private SessionPlan base;
    private boolean offerAsked, existing;
    private SessionOffer offer;
    private OfferReceipt handedOver = OfferReceipt.NONE;
    /** The settings of a session refused before any parameters went out. */
    private CoreConfig selected;
    /** The session that has the carrier, and so closes it. */
    private SessionRuntime session;
    private SessionRegistry.Ticket ticket;
    private Runnable unwatch = () -> {};
    private boolean finished, closing;

    SessionBootstrap(ListenerHub hub, CarrierSetup setup, Admission.CarrierInfo info, String applicationProtocol, Object entry, String variant) {
        this.hub = hub;
        this.setup = setup;
        this.info = info;
        this.applicationProtocol = applicationProtocol;
        candidate = new SessionCandidate(hub.owner(), info, entry);
        this.variant = variant;
        clock = setup.clock();
        base = hub.owner().plan();
    }

    String variant() { return variant; }

    void variant(String label) { variant = label; }

    /** The carrier passes to an existing session: it gets no parameters and starts none. */
    void passThrough() { existing = true; }

    boolean existing() { return existing; }

    // ---- the offer ----

    /** Asks the host once for the configuration offered on this carrier. */
    private void selectOffer(Object layer) {
        if (offerAsked) throw new IllegalStateException("parameters offered twice");
        offerAsked = true;
        try {
            base = hub.owner().offer(new OfferRequest(candidate.identity(), Optional.ofNullable(layer)));
        } catch (SessionPlan.Invalid | RuntimeException failed) {
            hub.owner().log(LogSink.Level.WARNING, "the listener's offerConfig failed; the carrier is refused", failed);
            throw new IllegalStateException("offerConfig failed", failed);
        }
    }

    /**
     * Offers the parameters on c while its first record is still to come. False when the host's selection failed,
     * which ended the carrier.
     */
    boolean offer(Transport c) {
        // A request's success head, and the parameters behind it, wait for a first record that shows a session.
        boolean request = info.request() != io.zmux.RequestHead.NONE && !info.upgrade();
        if (existing || offerAsked || request || c.directions() != Action.DIR_BIDI) return true;
        candidate.peer(c.carrierPeer());
        try {
            selectOffer(null);
        } catch (IllegalStateException failed) {
            finish(SetupOutcome.silent(ListenerHub.Outcome.REJECTED, failed), c);
            return false;
        }
        var cfg = hub.bind(base.settings());
        // The session may still select a secret source of its own: without one nothing is offered.
        if (Bootstrap.exporterError(cfg, c) != null) return true;
        cfg = onCarrier(cfg, c);
        if (!plan(cfg, null)) return true;
        if (cfg.local().has(TransportParams.CARRIER_DATAGRAMS)) {
            try {
                c.holdDatagrams(hub.budget(), cfg.datagramReceiveQueue(), cfg.datagramReceiveBytes());
            } catch (RuntimeException failed) {
                finish(SetupOutcome.silent(ListenerHub.Outcome.REJECTED, failed), c);
                return false;
            }
        }
        offer.write(c, carrierInfo(c), clock);
        return true;
    }

    /**
     * The record that a secure handshake of mode carries, at most room bytes; empty for none. A transform's carrier has
     * no datagram channel to advertise.
     */
    byte[] offer(RecordMode mode, boolean messageFramed, Object layer, int room) {
        if (existing) return new byte[0];
        selectOffer(layer);
        var cfg = Bootstrap.withSecureFirstPipe(hub.bind(base.settings()), Mode.of(mode), () -> null);
        cfg.local().carrierDatagrams(false);
        if (!plan(cfg, mode)) return new byte[0];
        byte[] record = offer.record(messageFramed);
        if (record.length <= room) return record;
        withdraw();
        return new byte[0];
    }

    private boolean plan(CoreConfig cfg, RecordMode mode) {
        try {
            offer = new SessionOffer(hub.registry(), cfg, mode);
            return true;
        } catch (SharedMemory.Unavailable unfunded) {
            return false; // the memory may be there once the carrier shows a session
        }
    }

    /** The handshake message with the offered record went out. */
    void delivered() { if (offer != null) offer.delivered(); }

    /** Whether the peer has parameters of this listener. */
    boolean parametersSent() { return offer != null && offer.sent(); }

    /** The writer of the offer on the carrier; null without one. */
    OfferDriver driver() { return offer == null ? null : offer.driver(); }

    /** What the carrier of a join bears of the offer it did not need. */
    OfferReceipt handedOver() { return handedOver; }

    private void withdraw() {
        if (offer == null) return;
        offer.release();
        offer = null;
    }

    private io.zmux.internal.core.CarrierInfo carrierInfo(Transport c) {
        var carrier = c.info().carrier();
        return variant.isEmpty() ? carrier : carrier.withVariant(variant);
    }

    // Pairing can settle policy before authentication or first-record classification.
    private ListenerHub.Drain decision;
    private boolean recognized;

    void paired(ListenerHub.Drain policy) { decision = policy; }

    /** Called at secure commit or first-record classification, before waiting for a pending write. */
    void recognize() {
        if (recognized) return;
        recognized = true;
        var current = hub.starting(setup);
        if (decision == null) decision = current;
    }

    String refusalReason() { return decision.reason() != null ? decision.reason() : hub.shutdownReason(); }

    // ---- the session ----

    /** c turned out to start a new session. */
    void identified(Transport c) {
        candidate.identified(c.carrierPeer());
        if (offer != null) offer.identified();
    }

    /**
     * Starts the new session that c turned out to be, and returns its attachment; null when the setup ended instead.
     * firstPending: a secure handshake showed it, and the first record is still to come.
     */
    CarrierSet.Attached open(Transport c, boolean firstPending) {
        identified(c);
        // A record that did not go out with its handshake binds nothing.
        if (offer != null && offer.mode != null && !offer.sent()) withdraw();
        clock.session(firstPending);
        if (hub.isClosed() || setup.interrupted()) return end(SetupOutcome.cancelled(), c);
        recognize();
        String reason = refusalReason();
        if (reason != null) return end(SetupOutcome.refused(reason), c);
        SessionPlan plan;
        try {
            plan = select(c);
        } catch (Exception | Error failed) {
            hub.owner().log(LogSink.Level.WARNING, "the listener's session configuration was refused; the carrier is closed", failed);
            return failSelection(failed, c);
        }
        var late = clock.expired(clock.now());
        if (late != SetupClock.Bound.NONE) return end(SetupOutcome.lapsed(late), c);
        String shutdown = hub.shutdownReason();
        if (shutdown != null) return end(SetupOutcome.refused(shutdown), c);
        if (!CarrierCapacity.reserve(c, hub.budget(), false)) return end(SetupOutcome.refused(new io.zmux.internal.memory.SharedMemory.Unavailable()), c);
        ReceiveGrant grant = null;
        try {
            grant = offer == null ? ReceiveGrant.reserve(selected) : offer.adopt(selected);
            if (grant == null) throw new SessionPlan.Invalid("the session configuration contradicts the offered transport parameters", null);
            grant.complete(plan::funded);
            return start(c, plan, grant, firstPending);
        } catch (Exception | Error failed) {
            if (grant != null) grant.close();
            return failSelection(failed, c);
        }
    }

    private CarrierSet.Attached failSelection(Throwable cause, Transport c) {
        String shutdown = hub.shutdownReason();
        if (shutdown != null) return end(SetupOutcome.refused(shutdown), c);
        return end(hub.isClosed() || setup.interrupted() ? SetupOutcome.cancelled() : SetupOutcome.failed(cause), c);
    }

    private SessionPlan select(Transport c) throws Exception {
        var offered = offer == null ? Optional.<io.zmux.ZmuxConfig>empty() : Optional.of(base.config());
        var plan = hub.owner().session(new SessionRequest(candidate.identity(), offered), base);
        var cfg = hub.bind(plan.settings());
        String unusable = Bootstrap.exporterError(cfg, c);
        if (unusable != null) throw new SessionPlan.Invalid(unusable, null);
        selected = onCarrier(cfg, c);
        return plan;
    }

    private static CoreConfig onCarrier(CoreConfig cfg, Transport c) {
        cfg.local().carrierDatagrams(c.channel() != null);
        return Bootstrap.withExporter(cfg, c);
    }

    /**
     * Makes the session and gives it the carrier. Until it has it, the carrier is this setup's: every refusal and
     * failure before closes it behind the parameters, and one during the transfer closes whatever holds it then.
     */
    private CarrierSet.Attached start(Transport c, SessionPlan plan, ReceiveGrant grant, boolean firstPending) throws Exception {
        var core = new Session(grant, clock.now());
        core.handshakeEndsAt(clock.handshakeDeadline());
        var d = new SessionRuntime(c.loop(), core, plan.hooks());
        // What a secure handshake authenticated is the session's host value, in place of the admission's.
        d.admitted(candidate.entry(), candidate.peer());
        d.bootstrapVariant(variant);
        ticket = offer != null ? offer.ticket : hub.registry().present(SessionOffer.locator(core.config()));
        Runnable unregister = null;
        SessionRuntime.BootAdmission admission = null;
        boolean transferring = false;
        CarrierSet.Attached attached;
        try {
            admission = d.admitBootstrap(c, offer == null ? OfferReceipt.NONE : offer.receipt());
            unregister = hub.register(d, ticket);
            if (unregister == null) throw new io.zmux.ListenerClosedException();
            hub.owner().started(d, applicationProtocol, this);
            transferring = true;
            if (offer != null) offer.handOver();
            attached = d.attachBootstrap(admission);
        } catch (Exception | Error failed) {
            if (admission != null && !transferring) admission.cancel();
            d.failInternalNow(failed);
            if (unregister != null) unregister.run();
            else hub.registry().drop(ticket, SessionOffer.locator(core.config()));
            if (transferring) return end(SetupOutcome.silent(ListenerHub.Outcome.REJECTED, failed), c);
            throw failed;
        }
        session = d;
        unwatch = d.watchClosed(this::sessionEnded);
        if (firstPending) clock.watch(d.loop(), this::firstRecordDue);
        setup.phase(d.loop(), () -> finish(SetupOutcome.cancelled(), c));
        return finished ? null : attached;
    }

    /** The first record of a secure session is due; its exchange has the session's own deadline. */
    private void firstRecordDue(SetupClock.Bound bound) {
        if (bound != SetupClock.Bound.FIRST_RECORD || session.core().peerParams() != null) clock.unwatch();
        else finish(SetupOutcome.lapsed(bound), null);
    }

    private void sessionEnded(SessionError error) {
        Throwable cause = session.hooks().joinPolicy().publicError(CoreException.session(error));
        var count = error.kind() == SessionError.Kind.HANDSHAKE_TIMEOUT ? ListenerHub.Outcome.TIMED_OUT
                : hub.isClosed() || setup.interrupted() ? ListenerHub.Outcome.REFUSED : ListenerHub.Outcome.REJECTED;
        finish(SetupOutcome.silent(count, cause), null);
    }

    /**
     * The session is established. When reserve takes a place in the accept queue the session is published: it is counted
     * and its slots are free before queue makes it acceptable. Every other end refuses it.
     */
    public void established(java.util.function.BooleanSupplier reserve, Runnable queue) {
        if (finished) return;
        try (var publication = setup.claim()) {
            if (publication != null && reserve.getAsBoolean()) {
                publication.releasePending();
                finish(SetupOutcome.PUBLISHED, null);
                queue.run();
                publication.commit();
                return;
            }
        }
        String shutdown = hub.shutdownReason();
        if (shutdown != null) finish(SetupOutcome.refused(shutdown), null);
        else if (hub.isClosed() || setup.interrupted() || !hub.owner().admitsSession()) finish(SetupOutcome.cancelled(), null);
        else finish(SetupOutcome.refused("backlog"), null);
    }

    // ---- the outcome ----

    private CarrierSet.Attached end(SetupOutcome o, Transport c) {
        finish(o, c);
        return null;
    }

    /** {@link #finish(SetupOutcome, Transport, Runnable)}, the carrier closing at once when nothing is told. */
    void finish(SetupOutcome o, Transport c) {
        var writing = driver();
        finish(o, c, () -> setup.close(writing != null && writing.busy()
                ? new java.io.InterruptedIOException("carrier closed with its parameters unwritten") : null));
    }

    /**
     * Ends the setup with o; only the first call acts. It is the one place that counts the carrier, gives back what the
     * setup holds for a session, tells the host of a session that Accept never returns and chooses who closes: the
     * session that has the carrier, the writer of its parameters on c, or silent.
     */
    void finish(SetupOutcome o, Transport c, Runnable silent) {
        if (finished) return;
        finished = true;
        clock.unwatch();
        var taken = session;
        session = null;
        unwatch.run();
        switch (o.kind()) {
            case PUBLISHED -> {
                hub.counts().session();
                hub.registry().publish(ticket);
                offer = null;
            }
            case HANDED_OFF -> {
                if (offer != null) {
                    handedOver = offer.receipt();
                    offer.handOver();
                }
                withdraw();
            }
            case SILENT, REFUSED, CLOSED -> {
                hub.counts().count(o.count());
                var last = offer;
                withdraw();
                if (taken != null) {
                    taken.endSetup(o.close());
                    setup.refused(o.cause());
                } else {
                    boolean behind = last != null && last.planned();
                    closing = c != null && (behind ? close(o, c, last) : refuse(o, c));
                    if (!closing) {
                        if (last != null && last.driver() != null) last.driver().abandon();
                        silent.run();
                    }
                }
                candidate.failed(o.cause());
            }
        }
    }

    /** Whether the carrier stays open for a close that finish started: what still arrives on it is discarded. */
    boolean closing() { return closing; }

    /** Closes behind the offered parameters. */
    private boolean close(SetupOutcome o, Transport c, SessionOffer offered) {
        if (o.kind() == SetupOutcome.Kind.SILENT || c.isClosed() || c.loop().stopping()) return false;
        // Planned parameters still go out before a refusal only.
        if (!offered.sent() && o.kind() != SetupOutcome.Kind.REFUSED) return false;
        offered.closer(c, carrierInfo(c), clock).close(o.close(), clock.closeBound(), inputEnded);
        return true;
    }

    /** Writes the parameters a refused new session is owed, promising nothing, and closes behind them. */
    private boolean refuse(SetupOutcome o, Transport c) {
        // An application close is the host's own answer to a client it knows, also before its commit.
        if (o.kind() != SetupOutcome.Kind.REFUSED || !(recognized || o.close().application())) return false;
        if (c.directions() != Action.DIR_BIDI || c.isClosed() || c.loop().stopping()) return false;
        var owed = selected;
        if (owed == null) {
            owed = hub.bind(base.settings());
            // A refusal never needs to derive session secrets.
            if (Bootstrap.exporterError(owed, c) == null) owed = onCarrier(owed, c);
        }
        new OfferDriver(new OfferWriter(owed, carrierInfo(c), c.handshakeCost(), OfferReceipt.NONE, clock.now(), System.nanoTime()), c, clock.domain)
                .close(o.close(), clock.closeBound(), inputEnded);
        return true;
    }

    private boolean inputEnded;

    /** The peer sent its last byte: a close need not wait for more. */
    void inputEnded() { inputEnded = true; }

    void shutdown(SessionRuntime driver, String reason) {
        var refusal = SetupOutcome.refused(reason);
        if (finished) driver.endSetup(refusal.close());
        else finish(refusal, null);
    }

    /** Tells the host, once, that the published session never reaches it. Any thread. */
    public void abandon(Throwable cause) { candidate.abandon(cause); }
}
