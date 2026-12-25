package io.zmux.internal.core;

import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.wire.TransportParams;
import java.util.Arrays;

/**
 * The transport parameters of one session with the receive capacity they promise reserved, before any of them is
 * encoded. A session takes the reservation over; a grant no session took gives it back on {@link #close}. Confined to
 * one thread at a time.
 */
public final class ReceiveGrant implements AutoCloseable {
    private CoreConfig cfg;
    /** The stream limits the configuration asks for: later raises go up to them. */
    final long desiredBidi, desiredUni;
    /** Null without a memory budget and once a session took it. */
    private SharedMemory.Receive reservation;

    private ReceiveGrant(CoreConfig cfg, long desiredBidi, long desiredUni, SharedMemory.Receive reservation) {
        this.cfg = cfg;
        this.desiredBidi = desiredBidi;
        this.desiredUni = desiredUni;
        this.reservation = reservation;
    }

    /**
     * Reserves what cfg's parameters promise, lowering its initial limits to what the budget funds.
     *
     * @throws SharedMemory.Unavailable when the budget does not fund the least of it
     */
    public static ReceiveGrant reserve(CoreConfig cfg) { return reserve(cfg, false); }

    /** {@link #reserve} for parameters sent before the peer is known to start a session, until {@link #identified}. */
    public static ReceiveGrant offer(CoreConfig cfg) { return reserve(cfg, true); }

    private static ReceiveGrant reserve(CoreConfig cfg, boolean offer) {
        var asked = cfg.local();
        var budget = cfg.budget();
        long bidi = asked.maxStreamsBidi, uni = asked.maxStreamsUni;
        // Protocol replay without a budget pins the trace's explicit transport parameters.
        if (budget == null) return new ReceiveGrant(limited(cfg, asked.initialMaxData, bidi, uni), bidi, uni, null);
        var receive = ConnFlow.reserveInitial(budget, asked.initialMaxData,
                StreamTable.batch(bidi, asked.maxStreamDataBidiRemote, true), StreamTable.batch(uni, asked.maxStreamDataUni, false),
                asked.has(TransportParams.MULTIPATH), recordSize(asked), offer);
        try {
            return new ReceiveGrant(limited(cfg, receive.window(), receive.initial().bidi(), receive.initial().uni()), bidi, uni, receive);
        } catch (RuntimeException | Error failure) {
            receive.close();
            throw failure;
        }
    }

    private static long recordSize(TransportParams p) {
        return p.maxRecordSize == 0 ? TransportParams.DEFAULT_MAX_RECORD_SIZE : p.maxRecordSize;
    }

    private static CoreConfig limited(CoreConfig cfg, long credit, long bidi, long uni) {
        var granted = cfg.local().withReceiveLimits(credit, bidi, uni);
        if (granted.maxRecordSize == 0) {
            granted = granted.copy();
            granted.maxRecordSize = recordSize(granted);
        }
        return granted == cfg.local() ? cfg : cfg.toBuilder().local(granted).build();
    }

    /** The carrier starts a session: the capacity no longer counts as an offer. */
    public void identified() { if (reservation != null) reservation.identified(); }

    /** The configuration with the granted parameters. */
    public CoreConfig config() { return cfg; }

    /**
     * This grant under the settings finally chosen for the session whose parameters already went out. The parameters
     * and their reservation stay as they were sent; chosen decides everything else, and may only raise the initial
     * limits. Null when chosen contradicts a parameter: this grant is unchanged then, and holds nothing otherwise.
     */
    public ReceiveGrant adopt(CoreConfig chosen) {
        var sent = cfg.local();
        var asked = chosen.local();
        var bound = asked.boundTo(sent);
        if (bound.maxRecordSize == 0) bound.maxRecordSize = recordSize(bound);
        if (!Arrays.equals(bound.toBytes(), sent.toBytes())) return null;
        var adopted = new ReceiveGrant(chosen.toBuilder().local(sent).budget(cfg.budget()).build(),
                asked.maxStreamsBidi, asked.maxStreamsUni, reservation);
        reservation = null;
        return adopted;
    }

    /** Completes the configuration beside its parameters, once the session is certain to start. */
    public void complete(java.util.function.UnaryOperator<CoreConfig> rest) {
        var full = rest.apply(cfg);
        if (full.local() != cfg.local()) throw new IllegalArgumentException("the granted parameters are fixed");
        cfg = full;
    }

    /** The reservation, for the session that takes it over. */
    SharedMemory.Receive take() {
        var taken = reservation;
        reservation = null;
        return taken;
    }

    @Override public void close() {
        var left = reservation;
        reservation = null;
        if (left != null) left.close();
    }

}
