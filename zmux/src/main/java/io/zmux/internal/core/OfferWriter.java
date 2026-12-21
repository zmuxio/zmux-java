package io.zmux.internal.core;

import io.zmux.carrier.HandshakeCost;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameType;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.shaping.ShapingBudget;
import java.nio.ByteBuffer;

/**
 * Writes what a listener sends on a carrier that no session owns yet: the parameters it offers and, when the carrier
 * starts no session after them, CONNECTION_CLOSE. It is the record machine and the shaping of a session, and nothing
 * else of one: it reserves no receive capacity, pays under the implicit budget and has no handshake or idle clock.
 *
 * <p>One batch is in flight at a time. On one thread.
 */
public final class OfferWriter {
    private final Session machine;
    private long dispatchedAt = Time.NEVER, records, positions, wire, delay;
    private final long heldBefore;
    private ShapingReceipt payment;
    private final OfferReceipt carried;
    private boolean submitted, writing, closing;

    /**
     * A writer for the offered parameters of cfg on a carrier of info, or one that follows them when a handshake
     * message carried them ({@link OfferReceipt#carried}; {@link OfferReceipt#NONE} otherwise). Its shaper starts from
     * the handshakes that ran on the carrier, before, when the implicit budget takes them.
     */
    public OfferWriter(CoreConfig cfg, CarrierInfo info, HandshakeCost before, OfferReceipt carried, long now, long observedNanoTime) {
        machine = new Session(ReceiveGrant.reserve(cfg.toBuilder().local(cfg.local().copy()).budget(null)
                .shapingBudget(ShapingBudget.LIGHTWEIGHT).keepAlive(CoreConfig.OFF).handshakeTimeout(Time.NEVER).build()), now);
        this.carried = carried;
        submitted = carried != OfferReceipt.NONE;
        var admitted = machine.admitHandshake(before, carried, observedNanoTime);
        machine.attachBootstrap(info, info, admitted != null ? admitted : new HandshakeAdmission(carried));
        heldBefore = held();
        // Nothing but the parameters and a close after them.
        machine.pipes().holdActive(0, HoldState.PRESENTING);
    }

    /** What shaping held back so far, in nanoseconds: the waits it planned, not how late a write followed them. */
    private long held() {
        var stats = machine.shapingStats();
        return stats == null ? 0 : stats.stallSpent().toNanos();
    }

    /** The record of params alone, as a handshake message carries it: without its Size when messageFramed. */
    public static byte[] encode(TransportParams params, boolean messageFramed) {
        byte[] block = params.toBytes();
        int n = VarInt.length(FrameType.TRANSPORT_PARAMETERS) + VarInt.length(block.length) + block.length;
        ByteBuffer b = ByteBuffer.allocate((messageFramed ? 0 : VarInt.length(n)) + n);
        if (!messageFramed) VarInt.put(b, n);
        FrameEncoder.transportParameters(b, block);
        return b.array();
    }

    /** Builds the next write into b; false when nothing is due now ({@link #nextTimeout}). */
    public boolean poll(Batch b, long now) {
        if (writing) return false;
        machine.handleTimeout(now);
        if (!machine.pollTransmit(0, 0, b, Session.DEFAULT_BATCH, now)) {
            machine.refreshDeadlines();
            return false;
        }
        if (!submitted) {
            submitted = true;
            dispatchedAt = now;
            delay = held() - heldBefore;
            payment = b.shapingReceipt();
        }
        writing = true;
        if (!closing) {
            var lane = java.util.Objects.requireNonNull(machine.pipes().get(0).out().lane(0), "offer lane");
            var info = lane.st.info();
            for (int i = 0; i < b.messageCount(); i++) {
                records++;
                positions += Batch.positionBytes(b.recordSize(i));
                wire += info.overhead(i == 0);
            }
            wire += b.bytes();
        }
        return true;
    }

    /** The write of b ended: confirmed of its bytes reached the carrier. */
    public void written(Batch b, int confirmed, Throwable cause, long now) {
        writing = false;
        machine.writeDone(b, confirmed, cause, now);
    }

    /** When {@link #poll} may have something again; {@link Time#NEVER} for never. */
    public long nextTimeout() { return machine.nextTimeout(); }

    /** Parameters reached the carrier, or are in a write to it: they bind the session that adopts the carrier. */
    public boolean submitted() { return submitted; }

    /** The parameters went out whole and nothing is in flight: another writer may follow. */
    public boolean idle() { return !writing && submitted && machine.parametersWritten(); }

    /** What the carrier bears, once {@link #idle}. */
    public OfferReceipt receipt() {
        if (!idle()) throw new IllegalStateException("the parameters are still being written");
        if (carried != OfferReceipt.NONE) return carried;
        int extra = payment == null ? 0 : Math.toIntExact(payment.paid());
        var stats = machine.shapingStats();
        return new OfferReceipt(positions, records, machine.earned(), wire - extra, extra, stats == null ? 0 : stats.clippedBytes(), payment,
                dispatchedAt, delay);
    }

    /** Queues CONNECTION_CLOSE behind the parameters. */
    public void close(boolean application, long code, String reason) {
        closing = true;
        machine.closeSetup(application, code, reason);
    }

    /** The close was written, or never can be. */
    public boolean closed() { return closing && machine.closeWritten(); }

    /** How long the peer gets to read what was written. */
    public long lingerTimeout() { return machine.lingerTimeout(); }

    /** Ends the writer and returns what it holds; nothing more goes out. */
    public void discard() { machine.abandonUnowned(); }
}
