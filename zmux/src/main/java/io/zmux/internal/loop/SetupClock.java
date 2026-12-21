package io.zmux.internal.loop;

import io.zmux.ClockDomain;
import io.zmux.internal.core.Session;
import io.zmux.internal.core.Time;
import io.zmux.internal.loop.SessionHost.DomainTimer;
import java.util.function.Consumer;

/**
 * The one source of an inbound carrier's setup deadlines. The listener's durations are taken on arrival, so every
 * deadline is known as soon as its origin is. Each phase has one origin: a handshake phase (the outer handshake, a
 * secure carrier's) is bounded from the arrival, and its end restarts the first record and the parameter exchange, as
 * pairing does. Whoever waits asks for the deadline in force and keeps no copy of it.
 *
 * <p>Any thread; the watch runs on the carrier's host.
 */
final class SetupClock {
    /** The step of the setup that the deadline in force bounds. */
    enum Phase {
        /** The outer handshake: the carrier bound, and an earlier pending admission's. */
        ARRIVAL,
        /** The outer handshake is complete, the admission decides. */
        ADMISSION,
        /** The first record: an ordinary transform and the classification. */
        FIRST_RECORD,
        /** A transform's own handshake. */
        HANDSHAKE,
        /** The host commits an authenticated client: nothing cuts it short. */
        COMMITTING,
        /** A split half waits for its partner. */
        PAIRING,
        /** A new session exchanges parameters. */
        SESSION,
        /** The same on a secure carrier whose first record has not come yet. */
        SECURE_SESSION,
        /** A join, until it is confirmed or refused. */
        JOIN
    }

    /** The limit that sets a deadline, and so what its expiry means. */
    enum Bound { NONE, CARRIER, PEEK, FIRST_RECORD, PAIRING, HANDSHAKE, JOIN }

    /** A deadline and the limit that sets it. */
    record Limit(long deadline, Bound bound) {}

    final ClockDomain domain;
    private final long handshake, first, pendingJoin;
    private Phase phase = Phase.ARRIVAL;
    private long carrier, exchange, firstAt, join, peek = Time.NEVER;
    private boolean deciding;
    private SessionHost host;
    private Consumer<Bound> expiry;
    private final DomainTimer timer = new DomainTimer() {
        @Override public void fire(long now) { fired(now); }
    };

    /** The clock of a carrier that arrived at now. */
    SetupClock(ClockDomain domain, long handshake, long first, long pendingJoin, long now) {
        this.domain = domain;
        this.handshake = handshake;
        this.first = first;
        this.pendingJoin = pendingJoin;
        carrier = Time.add(now, handshake);
        exchange = firstAt = now;
    }

    long now() { return domain.now(); }

    synchronized Phase phase() { return phase; }

    /** The earliest bound of the phase in force; of two at once, the one that names the phase. */
    synchronized Limit limit() {
        return switch (phase) {
            case ARRIVAL -> deciding && peek <= carrier ? new Limit(peek, Bound.PEEK) : new Limit(carrier, Bound.CARRIER);
            case ADMISSION -> new Limit(peek, Bound.PEEK);
            case FIRST_RECORD -> new Limit(Time.add(firstAt, first), Bound.FIRST_RECORD);
            case HANDSHAKE -> new Limit(carrier, Bound.CARRIER);
            case COMMITTING -> new Limit(Time.NEVER, Bound.NONE);
            case PAIRING -> new Limit(handshakeDeadline(), Bound.PAIRING);
            case SESSION -> new Limit(handshakeDeadline(), Bound.HANDSHAKE);
            case SECURE_SESSION -> {
                long record = Time.add(firstAt, first);
                yield record < handshakeDeadline() ? new Limit(record, Bound.FIRST_RECORD) : new Limit(handshakeDeadline(), Bound.HANDSHAKE);
            }
            case JOIN -> new Limit(join, Bound.JOIN);
        };
    }

    long deadline() { return limit().deadline(); }

    /** The limit in force that passed at now; {@link Bound#NONE} while the phase is in time. */
    Bound expired(long now) {
        var in = limit();
        return in.deadline() != Time.NEVER && now >= in.deadline() ? in.bound() : Bound.NONE;
    }

    /** The count of a setup that failed now: a failure after the deadline in force is its expiry, whichever of the two was seen first. */
    ListenerHub.Outcome failure(ListenerHub.Outcome count) { return expired(now()) == Bound.NONE ? count : ListenerHub.Outcome.TIMED_OUT; }

    /** When a new session's parameters must be exchanged. */
    synchronized long handshakeDeadline() { return Time.add(exchange, handshake); }

    /** The arrival plus the handshake timeout, which also caps the stall of a refused carrier. */
    synchronized long carrierDeadline() { return carrier; }

    /** The bound of the close of a carrier that has no session. */
    long closeBound() { return Math.min(handshake, Session.closeLimit); }

    /** The outer handshake completed at now; false when that was too late. */
    boolean outerComplete(long now) {
        synchronized (this) {
            if (phase != Phase.ARRIVAL) return true;
            if (now >= limit().deadline()) return false;
            exchange = now;
            if (deciding) phase = Phase.ADMISSION;
            else restartFirst(now);
        }
        rearm();
        return true;
    }

    /** An admission decides from now, for at most timeout; the outer handshake may still run. One that decides already keeps its deadline. */
    void decide(long now, long timeout) {
        synchronized (this) {
            if (phase.compareTo(Phase.FIRST_RECORD) > 0) throw new IllegalStateException("admission after " + phase);
            if (!deciding) peek = Time.add(now, timeout);
            deciding = true;
            if (phase == Phase.FIRST_RECORD) phase = Phase.ADMISSION;
        }
        rearm();
    }

    /** The carrier was admitted at now: its first record is due, unless it was due from an earlier time already. */
    void admitted(long now) {
        synchronized (this) {
            if (phase.compareTo(Phase.FIRST_RECORD) >= 0) return;
            if (phase == Phase.ARRIVAL) exchange = now;
            deciding = false;
            restartFirst(now);
        }
        rearm();
    }

    /** A transform recognised its own handshake; an expired phase stays expired. */
    void beginHandshake(long now) {
        synchronized (this) {
            if (phase == Phase.FIRST_RECORD && now < limit().deadline()) phase = Phase.HANDSHAKE;
        }
        rearm();
    }

    /** The host's commit starts; false when the handshake's deadline passed before it. */
    boolean commit(long now) {
        synchronized (this) {
            if (now >= limit().deadline()) return false;
            phase = Phase.COMMITTING;
        }
        rearm();
        return true;
    }

    /** The transform's handshake ended, accepted or refused: the first record and the exchange start at now. */
    void endHandshake(long now) {
        synchronized (this) {
            if (phase != Phase.HANDSHAKE && phase != Phase.COMMITTING) return;
            exchange = now;
            restartFirst(now);
        }
        rearm();
    }

    void awaitPartner(long now) {
        synchronized (this) {
            phase = Phase.PAIRING;
            exchange = now;
        }
        rearm();
    }

    /** The halves met at now: the pair goes on under this clock, with the earlier arrival. */
    void pair(SetupClock partner, long now) {
        long other = partner.carrierDeadline();
        synchronized (this) {
            carrier = Math.min(carrier, other);
            exchange = now;
            restartFirst(now);
        }
        rearm();
    }

    /** The carrier is a new session; firstPending: its first record has not come yet. */
    void session(boolean firstPending) {
        synchronized (this) { phase = firstPending ? Phase.SECURE_SESSION : Phase.SESSION; }
        rearm();
    }

    /** The carrier is a join, due at deadline. */
    void join(long deadline) {
        synchronized (this) {
            phase = Phase.JOIN;
            join = deadline;
        }
        rearm();
    }

    /** The deadline of a join, classified at now, that names a session not published yet. */
    long pendingJoinDeadline(long now) { return Time.add(now, pendingJoin); }

    private void restartFirst(long now) {
        phase = Phase.FIRST_RECORD;
        firstAt = now;
    }

    /** Runs onExpiry on loop once the deadline in force passes; replaces the watch before. On the loop. */
    void watch(SessionHost loop, Consumer<Bound> onExpiry) {
        synchronized (this) {
            host = loop;
            expiry = onExpiry;
        }
        arm();
    }

    /** Ends the watch; on its loop. */
    void unwatch() {
        synchronized (this) {
            host = null;
            expiry = null;
        }
        timer.cancelTimer();
    }

    private void rearm() {
        SessionHost at;
        synchronized (this) { at = host; }
        if (at == null) return;
        if (at.inLoop()) arm();
        else at.tryExecute(this::arm);
    }

    private void arm() {
        SessionHost at;
        long due;
        synchronized (this) {
            at = host;
            due = limit().deadline();
        }
        if (at == null) return;
        timer.arm(at, domain, due);
    }

    private void fired(long now) {
        Consumer<Bound> action;
        Bound passed;
        synchronized (this) {
            passed = expired(now);
            action = expiry;
        }
        if (action == null) return;
        if (passed == Bound.NONE) arm(); // a phase change raced the timer
        else action.accept(passed);
    }
}
