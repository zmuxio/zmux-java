package io.zmux.adapter;

import io.zmux.Admission;
import io.zmux.AdmissionVerdict;
import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.ListenerStats;
import io.zmux.ZmuxListener;
import io.zmux.carrier.PipeIo;
import io.zmux.internal.loop.ListenerHub;
import io.zmux.internal.spi.AdapterPorts;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Objects;

/**
 * The operations of a {@link ZmuxListener} that only a carrier adapter, or a host running its own
 * accept loop, needs: arrival slots, handing carriers over, join lookups, setup-failure counting,
 * and the listener's own bounds. Reached through {@link ZmuxListener#adapter()}; thread-safe.
 *
 * <p>An HTTP host commits the acceptance head for a takeover before handing off its body.
 * The host's response step reports head completion and release separately; after
 * withdrawal the source slot remains held until the write is released.
 * For an upgrade, the listener can defer from the request head to the first binary
 * message after the upgrade, within the original admission deadline.
 * Report an unsuccessful outer handshake through the reserved slot; the listener
 * classifies it using its clock. Use {@link io.zmux.JoinHint#withSource} for a client
 * address resolved by the host, and supply the real carrier's TLS metadata through
 * its capabilities.
 */
public final class ListenerAdapter {
    static {
        AdapterPorts.install(new AdapterPorts.Views() {
            @Override public io.zmux.internal.spi.CarrierBudget carrierBudget(ListenerAdapter listener) { return listener.port.carrierBudget(); }
            @Override public ListenerAdapter listener(AdapterPorts.Listener port) { return new ListenerAdapter(port); }
            @Override public io.zmux.internal.loop.CarrierSetup setup(Handled handled) { return handled.setup(); }
            @Override public AdapterPorts.Reservation reservation(Slot slot) { return slot.reservation(); }
            @Override public SessionAdapter session(AdapterPorts.Session port) { return new SessionAdapter(port); }
        });
    }

    private final AdapterPorts.Listener port;

    private ListenerAdapter(AdapterPorts.Listener port) {
        this.port = port;
    }

    /**
     * The duration of a {@link AdmissionVerdict#STALL} for a carrier from source: within the
     * admission's bounds and the same for every carrier of one client (its source prefix,
     * {@link io.zmux.ListenerLimits#sourcePrefixV4()} and {@link io.zmux.ListenerLimits#sourcePrefixV6()},
     * the port ignored) while its prefix stays; 0 without an admission.
     */
    public Duration stallDuration(InetSocketAddress source) {
        return Duration.ofNanos(port.stallNanos(source));
    }

    /**
     * For use in an {@link Admission.Decider}: whether prefix begins a Join Hello whose Locator
     * names a current session of this listener. A prefix that is not a Join or is malformed gives
     * (false, 0). A prefix that ends before the Hello's head (through the nonce) gives
     * (false, need): need is the total length to return as {@link Admission.Decision#more}, which
     * {@link Admission#maxPeek()} must allow (at most 291 for the suites defined). The answer is
     * advisory: the join still authenticates, and one whose session ended meanwhile is an unknown
     * Locator for the reject policy.
     */
    public JoinLookup knownJoin(ByteBuffer prefix) {
        return port.knownJoin(prefix);
    }

    /**
     * Takes a slot of source (null: peer) and one of the listener ({@link
     * io.zmux.ListenerLimits#maxPending()}) for a carrier an entry just accepted, before its outer
     * handshake; null when the source has its share of pending carriers or the listener takes
     * no carrier any more (counted in {@link ListenerStats#refused()}), or when every slot of the
     * listener is taken and none is stalled (counted in {@link ListenerStats#refused()}): the
     * entry then closes the connection at once, without a handshake, a read or a decision.
     */
    public Slot reserve(InetSocketAddress peer, InetSocketAddress source) {
        InetSocketAddress s = source == null ? peer : source;
        var setup = port.reserve(s);
        return setup == null ? null : new Slot(port, peer, s, setup);
    }

    /**
     * Hands a carrier to the listener, the entry for carriers its own sockets do not accept (QUIC streams, a
     * host's own pipe inputs, any byte stream or message-framed carrier decided on its start): it takes a slot of
     * hint's source, then the listener's {@link ListenerConfig#admission() admission}, when configured, decides on
     * it at {@link Admission.Stage#CARRIER} with hint's addresses and the TLS metadata and framing of io; an
     * accepted carrier is classified by hint's join or pairing or by its in-band first record. A carrier the
     * admission gives back goes to {@link ListenerConfig#fallback()} as a {@link io.zmux.Takeover}. A carrier
     * refused at its slot is closed.
     */
    public Handled handle(PipeIo io, JoinHint hint) {
        return hand(io, hint, ListenerHub.Entry.Stream.CARRIER);
    }

    /**
     * {@link #handle} for an HTTP request that is itself the carrier (its body, or nothing after its head): it is
     * decided on its head ({@link Admission.Stage#HEAD}, no prefix; a credential travels in a header field) when
     * onHead, otherwise on the start of its body. FALLBACK hands the request and its replayed body to the
     * supplied HTTP fallback. TAKEOVER waits for takeoverHead to commit the acceptance response
     * before handing the carrier to the listener's configured fallback.
     */
    public Handled handleRequest(PipeIo io, JoinHint hint, boolean onHead, Admission.Fallback fallback, Upgrade takeoverHead) {
        return hand(io, hint, new ListenerHub.Entry.Request(onHead, fallback, takeoverHead));
    }

    /**
     * Hands over the carrier of an HTTP upgrade (WebSocket) before the upgrade is answered, the entry of upgrade
     * adapters. The admission decides on the request head ({@link Admission.Stage#HEAD}, {@link
     * Admission.CarrierInfo#upgrade()} set). On {@link io.zmux.AdmissionVerdict#ACCEPT} the listener runs upgrade
     * and takes the carrier at once, as {@link #handle} does after an accept. On {@link
     * io.zmux.AdmissionVerdict#DEFER} the listener runs upgrade and waits, within what is left of the peek timeout
     * and while it takes carriers, for the upgrade and the carrier's first message, then decides again on that
     * message ({@link Admission.Stage#CARRIER}): a carrier that does not come in time counts in {@link
     * io.zmux.AdmissionStats#peekTimedOut()} (in {@code closed} when the listener stopped), a failed upgrade in
     * {@code handshakeFailed}; the carrier it gives back goes to {@link ListenerConfig#fallback()}. A head given
     * back ({@link io.zmux.AdmissionVerdict#FALLBACK} on the head, before anything was answered) goes to
     * headFallback (null: a fallback stalls) as a request. {@link Handled#verdict()} reports the final verdict.
     */
    public Handled admitFirst(PipeIo io, JoinHint hint, Upgrade upgrade, Admission.Fallback headFallback) {
        return hand(io, hint, new ListenerHub.Entry.Upgrade(upgrade, headFallback));
    }

    static void requireHint(AdapterPorts.Listener port, PipeIo io, JoinHint hint) {
        requireEntry(port, io, hint, ListenerHub.Entry.Stream.CARRIER, null);
    }

    static void requireEntry(AdapterPorts.Listener port, PipeIo io, JoinHint hint, ListenerHub.Entry entry,
                             io.zmux.internal.loop.CarrierSetup reservation) {
        Objects.requireNonNull(io);
        try {
            Objects.requireNonNull(hint, "hint");
            switch (entry) {
                case ListenerHub.Entry.Request request -> Objects.requireNonNull(request.writeHead(), "writeHead");
                case ListenerHub.Entry.Upgrade upgrade -> Objects.requireNonNull(upgrade.upgrade(), "upgrade");
                case ListenerHub.Entry.Stream ignored -> { }
            }
        } catch (RuntimeException invalid) {
            if (reservation != null) reservation.refused();
            port.refused(io);
            throw invalid;
        }
    }

    private Handled hand(PipeIo io, JoinHint hint, ListenerHub.Entry entry) {
        requireEntry(port, io, hint, entry, null);
        var setup = port.reserve(hint.source());
        if (setup == null) return new Handled(port, port.refused(io));
        return new Handled(port, port.transfer(setup, io, hint, false, null, entry));
    }

    /**
     * Counts a connection that an adapter running its own accept loop could not make a pipe input
     * of, and for which it holds no slot (a failed HTTP or WebSocket upgrade, say), in
     * {@link ListenerStats#setupFailures()}; any thread. With a slot, {@link Slot#handshakeFailed()}
     * also tells a timeout from a failure.
     */
    public void countSetupFailure() {
        port.countSetupFailure();
    }

    /**
     * How long a new carrier may take to send its first record ({@link
     * io.zmux.ListenerLimits#firstRecordTimeout()}); adapters that read a header of their own before the
     * listener sees the carrier (an exchange request's authentication header) bound it with this.
     */
    public Duration firstRecordTimeout() {
        return port.firstRecordTimeout();
    }

    /** The bytes the listener's sessions hold against its memory budget. */
    public long memoryUsed() {
        return port.memoryUsed();
    }
}
