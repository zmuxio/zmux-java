package io.zmux.internal.loop;

import io.zmux.Admission;
import io.zmux.CarrierIdentity;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Who the client of one admitted carrier is to the host, and whether the host is told that its session never came. The
 * host commits an authenticated client on a thread of its own while the setup ends on the carrier's loop: the host is
 * told once both the client is known to be a new session and its setup failed, by whichever comes second. Any thread.
 */
final class SessionCandidate {
    private final ListenerHub.Owner owner;
    private final Admission.CarrierInfo info;
    private final Object entry;
    private volatile Object peer;
    private volatile boolean identified;
    private volatile Throwable failure;
    private final AtomicBoolean abandoned = new AtomicBoolean();

    SessionCandidate(ListenerHub.Owner owner, Admission.CarrierInfo info, Object entry) {
        this.owner = owner;
        this.info = info;
        this.entry = entry;
    }

    Object entry() { return entry; }

    Object peer() { return peer; }

    /** The client as the carrier names it, before the carrier is known to be a new session. */
    void peer(Object carried) { peer = carried; }

    CarrierIdentity identity() {
        Object known = peer;
        return new CarrierIdentity(info, Optional.ofNullable(entry), Optional.ofNullable(known != null ? known : entry));
    }

    /** The carrier is a new session of the client it names, unless the host already committed one. */
    void identified(Object carried) {
        if (identified) return;
        peer = carried;
        identified = true;
    }

    /**
     * The host committed the authenticated client as its value, null without one of its own: the carrier is a new
     * session, also when its setup ended meanwhile.
     */
    void committed(Object value) {
        if (value != null) peer = value;
        identified = true;
        var failed = failure;
        if (failed != null) abandon(failed);
    }

    /** The setup failed. */
    void failed(Throwable cause) {
        failure = cause;
        if (identified) abandon(cause);
    }

    /** Tells the host, once, that the new session never reaches it. */
    void abandon(Throwable cause) {
        if (abandoned.compareAndSet(false, true)) owner.abandoned(identity(), cause);
    }
}
