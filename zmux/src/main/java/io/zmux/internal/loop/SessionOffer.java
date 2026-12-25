package io.zmux.internal.loop;

import io.zmux.RecordMode;
import io.zmux.internal.core.CarrierInfo;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.OfferReceipt;
import io.zmux.internal.core.OfferWriter;
import io.zmux.internal.core.ReceiveGrant;
import io.zmux.internal.wire.TransportParams;

/**
 * The parameters offered on a carrier before it is known to start a session: the candidate configuration with its
 * random parameters, the receive capacity they promise and the place of their locator. It is no session and draws no
 * shaping budget. On the carrier's loop.
 */
final class SessionOffer {
    /** The candidate's settings with the parameters as they go out. */
    final CoreConfig cfg;
    final SessionRegistry.Ticket ticket;
    /** The record mode of the handshake that carries the record; null for one the listener writes itself. */
    final RecordMode mode;
    private final SessionRegistry registry;
    private final ReceiveGrant grant;
    /** The length of the carried record without its Size. */
    private final int size;
    private boolean delivered;
    private OfferDriver driver;

    /**
     * Reserves what cfg's parameters promise, within the share of the memory that offers may hold.
     *
     * @throws io.zmux.internal.memory.SharedMemory.Unavailable without the memory for it
     */
    SessionOffer(SessionRegistry registry, CoreConfig cfg, RecordMode mode) {
        this.registry = registry;
        this.mode = mode;
        grant = ReceiveGrant.offer(cfg);
        this.cfg = grant.config();
        size = mode == null ? 0 : OfferWriter.encode(this.cfg.local(), true).length;
        try {
            ticket = registry.present(locator(this.cfg));
        } catch (RuntimeException duplicate) {
            grant.close();
            throw duplicate;
        }
    }

    static byte[] locator(CoreConfig cfg) {
        return cfg.local().has(TransportParams.MULTIPATH) ? cfg.local().locator : new byte[0];
    }

    /** The whole record, as a handshake message carries it. */
    byte[] record(boolean messageFramed) { return OfferWriter.encode(cfg.local(), messageFramed); }

    /** The handshake message with the record was written. */
    void delivered() { delivered = true; }

    /** Starts writing the record on carrier. */
    void write(Transport carrier, CarrierInfo info, SetupClock clock) {
        driver = driver(carrier, info, clock, OfferReceipt.NONE);
        driver.pump();
    }

    private OfferDriver driver(Transport carrier, CarrierInfo info, SetupClock clock, OfferReceipt carried) {
        return new OfferDriver(new OfferWriter(cfg, info, carrier.handshakeCost(), carried, clock.now(), System.nanoTime()), carrier, clock.domain);
    }

    /** The writer on the carrier, for the outcome of its writes; null without one. */
    OfferDriver driver() { return driver; }

    /** The peer has the parameters, or a write of them started. */
    boolean sent() { return delivered || (driver != null && driver.submitted()); }

    /** Whether the parameters are at the peer or planned on the carrier: a refusal then follows them. */
    boolean planned() { return sent() || driver != null; }

    /** The writer of a close on carrier behind the parameters. */
    OfferDriver closer(Transport carrier, CarrierInfo info, SetupClock clock) {
        return driver != null ? driver : driver(carrier, info, clock, OfferReceipt.carried(size));
    }

    /** The carrier starts a session: its capacity is no longer an offer. */
    void identified() { grant.identified(); }

    /** The offered capacity under the session's final settings; null when they contradict the offered parameters. */
    ReceiveGrant adopt(CoreConfig chosen) { return grant.adopt(chosen); }

    /** What the carrier bears of the parameters. */
    OfferReceipt receipt() {
        if (delivered) return OfferReceipt.carried(size);
        return driver == null ? OfferReceipt.NONE : driver.receipt();
    }

    /** Ends the writer for the one that follows. */
    void handOver() { if (driver != null) driver.abandon(); }

    /** Gives back what no session took; the locator names nothing from now unless a session registered it. */
    void release() {
        grant.close();
        registry.drop(ticket, locator(cfg));
    }
}
